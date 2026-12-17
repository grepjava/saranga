//! AMQP messages as the broker keeps them: in their AMQP encoding, as
//! `AMQPStandardMessage` and `AMQPMessage` do.
//!
//! The decoded header, message annotations and properties are the
//! broker's working copy; the encoding changes only when the broker calls
//! [`reencode`](AmqpMessage::reencode), as in Artemis. Application
//! properties are decoded on demand. Maps iterate as the Java maps Artemis
//! keeps them in, so a re-encoded message matches Artemis byte for byte.

use std::borrow::Cow;
use std::sync::OnceLock;

use saranga_buffer::{PropertyValue, SimpleString, TypedProperties};
use saranga_buffer::{Reader, Writer};
use saranga_storage::ids::persister;
use saranga_storage::message::{AmqpLargeMessageRecord, AmqpMessageRecord, PersistedMessage};

use crate::codec::{self, Decoder, Result};
use crate::composite::{Composite, Timestamp};
use crate::javamap::{JavaMap, Kind};
use crate::messaging::{Header, Properties, section};
use crate::types::{Descriptor, Symbol, Value};

/// `AMQPMessage.ADDRESS_PROPERTY`: where `setAddress` keeps the address.
pub const ADDRESS_PROPERTY: &str = "_AMQ_AD";
/// [`ADDRESS_PROPERTY`] as a key, made once.
static ADDRESS_KEY: std::sync::LazyLock<SimpleString> =
    std::sync::LazyLock::new(|| SimpleString::from(ADDRESS_PROPERTY));
/// `AMQPMessage.DEFAULT_MESSAGE_PRIORITY`.
pub const DEFAULT_PRIORITY: u8 = 4;
/// `AMQPMessage.MAX_MESSAGE_PRIORITY`.
pub const MAX_PRIORITY: u8 = 9;
/// `AMQPMessage.BASE_MEMORY_OVERHEAD`: minimum memory footprint in bytes for
/// any AMQP message instance.
pub const BASE_MEMORY_OVERHEAD: i64 = 1300;

/// Message annotations Artemis reads (`AMQPMessageSupport`).
pub mod annotation {
    pub const JMS_MSG_TYPE: &str = "x-opt-jms-msg-type";
    pub const JMS_DEST: &str = "x-opt-jms-dest";
    pub const JMS_REPLY_TO: &str = "x-opt-jms-reply-to";
    pub const DELIVERY_TIME: &str = "x-opt-delivery-time";
    pub const DELIVERY_DELAY: &str = "x-opt-delivery-delay";
    pub const ROUTING_TYPE: &str = "x-opt-routing-type";
    pub const INGRESS_TIME: &str = "x-opt-ingress-time";
    pub const X_OPT_PREFIX: &str = "x-opt-";
}

/// `x-opt-jms-dest` and `x-opt-jms-reply-to` values.
pub mod dest_type {
    pub const QUEUE: i8 = 0;
    pub const TOPIC: i8 = 1;
    pub const TEMP_QUEUE: i8 = 2;
    pub const TEMP_TOPIC: i8 = 3;
}

/// `AMQPMessageSupport.toAnnotationName`: `_AMQ_ORIG_ADDRESS` becomes
/// `x-opt-ORIG-ADDRESS`.
pub fn to_annotation_name(key: &str) -> String {
    if key.starts_with(annotation::X_OPT_PREFIX) {
        return key.to_owned();
    }
    match key.strip_prefix("_AMQ_") {
        Some(rest) => format!("{}{}", annotation::X_OPT_PREFIX, rest.replace('_', "-")),
        None => key.to_owned(),
    }
}

/// Message annotations: a `LinkedHashMap` once decoded, a `HashMap` when
/// the broker makes them.
pub type Annotations = JavaMap<Symbol, Value>;

/// Extra properties: a `TypedProperties`, whose map is a `HashMap`.
pub type ExtraProperties = JavaMap<SimpleString, PropertyValue>;

/// Where a section starts in the data, if it is there: four bytes rather
/// than an `Option<usize>`'s sixteen, as every queued message holds six.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Pos(u32);

impl Pos {
    const NONE: Pos = Pos(u32::MAX);

    fn at(p: usize) -> Self {
        Pos(u32::try_from(p)
            .ok()
            .filter(|&p| p != u32::MAX)
            .expect("a section within 4 GiB"))
    }

    fn get(self) -> Option<usize> {
        (self != Self::NONE).then_some(self.0 as usize)
    }
}

impl From<Option<usize>> for Pos {
    fn from(p: Option<usize>) -> Self {
        p.map_or(Self::NONE, Self::at)
    }
}

/// What the broker reads from the message annotations of every message,
/// found when they are scanned so that they need not be kept decoded.
#[derive(Debug, Clone, Copy, Default)]
struct Scanned {
    /// `getRoutingType`.
    routing_type: Option<i8>,
    /// `x-opt-delivery-time` and `x-opt-delivery-delay`.
    delivery_time: Option<i64>,
    delivery_delay: Option<i64>,
}

impl Scanned {
    fn of(ma: &Annotations) -> Self {
        let get = |name: &str| ma.find(|k| k.as_str() == name);
        let routing_type = match get(annotation::ROUTING_TYPE) {
            Some(v) => v.as_i64().map(|t| t as i8),
            None => match get(annotation::JMS_DEST)
                .and_then(Value::as_i64)
                .map(|t| t as i8)
            {
                Some(dest_type::QUEUE | dest_type::TEMP_QUEUE) => Some(1),
                Some(dest_type::TOPIC | dest_type::TEMP_TOPIC) => Some(0),
                _ => None,
            },
        };
        Self {
            routing_type,
            delivery_time: get(annotation::DELIVERY_TIME).and_then(Value::as_i64),
            delivery_delay: get(annotation::DELIVERY_DELAY).and_then(Value::as_i64),
        }
    }
}

/// An AMQP message (`AMQPStandardMessage`).
#[derive(Debug, Clone)]
pub struct AmqpMessage {
    /// The transfer's `message-format`.
    pub message_format: i64,
    message_id: i64,
    address: Option<SimpleString>,
    /// The encoded sections.
    data: ::bytes::Bytes,
    /// Properties the broker carries with the message, kept only in its
    /// storage (`extraProperties`).
    extra: Option<Box<ExtraProperties>>,
    expiration: i64,
    /// The expiration came from the journal record, not the sections.
    expiration_reload: bool,
    /// Read back from storage and not yet looked at: durable unless its
    /// header says otherwise (`RELOAD_PERSISTENCE`, V1/V2/V3 records).
    reloaded: bool,
    /// Explicitly set or reloaded durability (V4 / Large records, or `set_durable`).
    durable: Option<bool>,
    priority: u8,
    /// Cached immutable memory estimate (`AMQPMessage.memoryEstimate`).
    memory_estimate: OnceLock<i64>,

    // Where the sections are, from the last scan (`scanMessageData`).
    header: Option<Header>,
    encoded_header_size: usize,
    delivery_annotations: Option<Box<Value>>,
    encoded_delivery_annotations_size: usize,
    /// The message annotations once changed, or read from a record;
    /// otherwise they are decoded from the data when read, and what the
    /// broker reads of them for every message is in `scanned`.
    message_annotations: Option<Box<Annotations>>,
    scanned: Scanned,
    /// The properties once changed, or read from a record; otherwise they
    /// are decoded from the data when read, so that a queued message holds
    /// them once.
    properties: Option<Box<Properties>>,
    application_properties_position: Pos,
    /// Number of entries in the `application-properties` map, parsed during scan.
    application_properties_count: usize,
    /// Encoded byte length of the `application-properties` section.
    application_properties_size: usize,
    /// Decoded application properties, once something read or changed
    /// them.
    application_properties: Option<Vec<(String, Value)>>,
    remaining_body_position: Pos,
    // From the properties at the last scan, which the broker reads for
    // every message: the creation time and the group.
    creation_time: i64,
    group_id: Option<Box<str>>,
    group_sequence: Option<u32>,
    /// Where the properties' `to` is in the data, from the last scan.
    to: Option<(u32, u32)>,
    /// `connectionID`: the sending connection's container ID, which no-local
    /// filters read. Not stored.
    connection_id: Option<std::sync::Arc<str>>,

    // Where the other sections start, for a large message's record.
    header_position: Pos,
    delivery_annotations_position: Pos,
    message_annotations_position: Pos,
    properties_position: Pos,

    /// An `AMQPLargeMessage`: the encoding is its file's, which the broker
    /// never rewrites; changes to the sections are kept in its record.
    large: bool,
    /// `isReencoded`: a large message's sections changed.
    reencoded: bool,
}

impl AmqpMessage {
    /// A message received from a client: its encoded sections.
    pub fn new(message_format: i64, data: Vec<u8>, now: i64) -> Result<Self> {
        let mut m = Self::empty(message_format, data.into());
        m.scan(now)?;
        Ok(m)
    }

    fn empty(message_format: i64, data: ::bytes::Bytes) -> Self {
        Self {
            message_format,
            message_id: 0,
            address: None,
            data,
            extra: None,
            expiration: 0,
            expiration_reload: false,
            reloaded: false,
            durable: None,
            priority: DEFAULT_PRIORITY,
            memory_estimate: OnceLock::new(),
            header: None,
            encoded_header_size: 0,
            delivery_annotations: None,
            encoded_delivery_annotations_size: 0,
            message_annotations: None,
            scanned: Scanned::default(),
            properties: None,
            application_properties_position: Pos::NONE,
            application_properties_count: 0,
            application_properties_size: 0,
            application_properties: None,
            remaining_body_position: Pos::NONE,
            creation_time: 0,
            group_id: None,
            group_sequence: None,
            to: None,
            connection_id: None,
            header_position: Pos::NONE,
            delivery_annotations_position: Pos::NONE,
            message_annotations_position: Pos::NONE,
            properties_position: Pos::NONE,
            large: false,
            reencoded: false,
        }
    }

    /// Makes this a large message (`AMQPLargeMessage`): its application
    /// properties are decoded now, as Artemis parses them.
    pub fn make_large(&mut self) {
        self.large = true;
        self.memory_estimate = OnceLock::new();
        if self.application_properties.is_none()
            && self.application_properties_position.get().is_some()
        {
            self.application_properties = Some(self.application_properties());
        }
        // A spilled message keeps only its headers in memory; parsing those
        // headers alone finds no body section, so the body offset is unset.
        // The body begins in the file where the headers end, so record that:
        // without it a re-encoded large message's changed sections are not
        // rebuilt over the file body at delivery (`large_send_buffer_with`),
        // and its original sections go out unchanged.
        if self.remaining_body_position.get().is_none() {
            self.remaining_body_position = Pos::at(self.data.len());
        }
    }

    pub fn is_large(&self) -> bool {
        self.large
    }

    /// How much of a large message's file (of `size` bytes)
    /// [`Self::file_starts_as_recorded`] reads: its sections up to the
    /// body, and enough of the body's first section to know it.
    pub fn large_file_prefix(&self, size: u64) -> usize {
        let wanted = match self.remaining_body_position.get() {
            Some(body) => body as u64 + 64,
            None => size,
        };
        wanted.min(size) as usize
    }

    /// Whether a large message's file, `prefix` being its first
    /// [`Self::large_file_prefix`] bytes, begins as the message's record
    /// says it does: the sections before the body at the positions the
    /// record holds, and a body section where the body begins. A file whose
    /// first part is missing (a replay whose oldest retained journal file
    /// was removed) begins in the middle of the body instead.
    pub fn file_starts_as_recorded(&self, prefix: &[u8], size: u64) -> bool {
        let body = self.remaining_body_position.get();
        let end = body.unwrap_or(prefix.len());
        if size == 0 || prefix.len() < end {
            return false;
        }
        let mut expected: Vec<usize> = [
            self.header_position,
            self.delivery_annotations_position,
            self.message_annotations_position,
            self.properties_position,
            self.application_properties_position,
        ]
        .iter()
        .filter_map(|p| p.get())
        .collect();
        expected.sort_unstable();
        let mut d = Decoder::new(&prefix[..end]);
        let mut found = Vec::with_capacity(expected.len());
        while d.has_remaining() {
            found.push(d.position());
            if !matches!(d.read_described_head(), Ok(Some(_))) || d.skip().is_err() {
                return false;
            }
        }
        if found != expected {
            return false;
        }
        let Some(body) = body else {
            return true;
        };
        let mut d = Decoder::new(&prefix[body..]);
        matches!(
            d.read_described_head()
                .ok()
                .flatten()
                .as_ref()
                .and_then(section_code),
            Some(section::DATA | section::AMQP_SEQUENCE | section::AMQP_VALUE | section::FOOTER)
        )
    }

    /// `AMQPLargeMessage.toCore`'s first step: a standard message of the
    /// file's encoding with this message's annotations, ID, expiration and
    /// priority (which `setPriority` puts in its header).
    pub fn standard_copy(&self, now: i64) -> Result<Self> {
        let mut m = Self::new(self.message_format, self.data.to_vec(), now)?;
        m.extra = self
            .extra
            .as_deref()
            .map(|e| Box::new(JavaMap::hash_copy(e)));
        if self.expiration > 0 {
            m.expiration = self.expiration;
            m.expiration_reload = true;
        }
        m.message_annotations = self.message_annotations.clone();
        m.message_id = self.message_id;
        // A slim large message holds no body, and often no bytes at all, in
        // `data`; its durability, header, properties and application
        // properties live in its decoded sections, which a conversion to Core
        // reads. Carry them over so the Core message is not reported as
        // non-durable with no properties. (For a reconstituted message these
        // match what `data` already decoded to.)
        m.reloaded = self.reloaded;
        m.durable = self.durable;
        if self.header.is_some() {
            m.header = self.header.clone();
        }
        if self.properties.is_some() {
            m.properties = self.properties.clone();
        }
        if self.application_properties.is_some() {
            m.application_properties = self.application_properties.clone();
        }
        m.set_priority(self.priority);
        Ok(m)
    }

    /// A large message read back from its record and its file
    /// (`AMQPLargeMessagePersister.decode`, `readSavedEncoding`).
    pub fn from_large_record(
        record: &AmqpLargeMessageRecord,
        data: Vec<u8>,
        now: i64,
    ) -> Result<Self> {
        let mut m = Self::empty(record.message_format, data.into());
        m.message_id = record.message_id;
        m.large = true;
        m.extra = record
            .extra_properties
            .as_ref()
            .map(|p| Box::new(JavaMap::decoded(p.entries().to_vec())));
        if let Some(a) = &record.address {
            m.set_address(a.clone());
        }
        let bad = |e: saranga_buffer::DecodeError| codec::CodecError::Invalid(e.to_string());
        let mut r = Reader::new(&record.saved_encoding);
        let pos = |r: &mut Reader<'_>| -> Result<Option<usize>> {
            let p = r.i32().map_err(bad)?;
            Ok(usize::try_from(p).ok())
        };
        let value = |r: &mut Reader<'_>| -> Result<Value> {
            let mut d = Decoder::new(r.rest());
            let v = d.read()?;
            r.bytes(d.position()).map_err(bad)?;
            Ok(v)
        };
        m.header_position = Pos::from(pos(&mut r)?);
        m.encoded_header_size = r.i32().map_err(bad)?.max(0) as usize;
        if let v @ Value::Described(..) = value(&mut r)? {
            let h = <Header as Composite>::from_value(v)?;
            if let Some(p) = h.priority {
                m.priority = p.min(MAX_PRIORITY);
            }
            m.header = Some(h);
        }
        m.delivery_annotations_position = Pos::from(pos(&mut r)?);
        m.encoded_delivery_annotations_size = r.i32().map_err(bad)?.max(0) as usize;
        m.message_annotations_position = Pos::from(pos(&mut r)?);
        if let Value::Described(_, body) = value(&mut r)? {
            m.message_annotations = Some(Box::new(JavaMap::linked(symbol_map(*body)?)));
        }
        m.properties_position = Pos::from(pos(&mut r)?);
        if let v @ Value::Described(..) = value(&mut r)? {
            m.properties = Some(Box::new(<Properties as Composite>::from_value(v)?));
        }
        m.application_properties_position = Pos::from(pos(&mut r)?);
        m.remaining_body_position = Pos::from(pos(&mut r)?);
        let ap_before = r.remaining();
        if let Value::Described(_, body) = value(&mut r)? {
            let ap = string_map(*body)?;
            m.application_properties_size = ap_before - r.remaining();
            m.application_properties_count = ap.len();
            m.application_properties = Some(ap);
        }
        if let Some(Timestamp(t)) = m.properties.as_ref().and_then(|p| p.absolute_expiry_time)
            && t > 0
        {
            m.expiration = t;
        } else if let Some(ttl) = m.header.as_ref().and_then(|h| h.ttl) {
            m.expiration = now + i64::from(ttl);
        }
        if r.remaining() >= 8 {
            m.expiration = r.i64().map_err(bad)?;
            m.expiration_reload = true;
        }
        if !r.is_empty() {
            m.reencoded = r.bool().map_err(bad)?;
        }
        // V2 persisted metadata map fields override saved_encoding defaults.
        if let Some(exp) = record.expiration {
            m.expiration = exp;
            m.expiration_reload = true;
        }
        if let Some(reencoded) = record.reencoded {
            m.reencoded = reencoded;
        }
        if let Some(priority) = record.priority {
            m.priority = (priority as u8).min(MAX_PRIORITY);
        }
        if let Some(est) = record.memory_estimate
            && est > 0
        {
            let _ = m.memory_estimate.set(i64::from(est));
        }
        m.durable = Some(record.durable);
        m.reloaded = record.durable;
        Ok(m)
    }

    /// `AMQPLargeMessage.saveEncoding`: the positions and the decoded sections
    /// (without the V1 trailing expiration and re-encoded flag).
    fn saved_encoding(&self) -> Vec<u8> {
        let mut w = Writer::new();
        self.write_saved_encoding(&mut w);
        w.into_vec()
    }

    /// `AMQPLargeMessagePersister` (V1): `saveEncoding`, followed by the
    /// expiration and the re-encoded flag.
    fn saved_encoding_v1(&self) -> Vec<u8> {
        let mut w = Writer::new();
        self.write_saved_encoding(&mut w);
        w.i64(self.expiration);
        w.byte_buf_bool(self.reencoded);
        w.into_vec()
    }

    fn write_saved_encoding(&self, w: &mut Writer) {
        let pos = |w: &mut Writer, p: Option<usize>| {
            w.i32(p.map_or(-1, |p| p as i32));
        };
        let value = |w: &mut Writer, v: Option<Vec<u8>>| {
            w.bytes(&v.unwrap_or_else(|| vec![codec::code::NULL]));
        };
        pos(w, self.header_position.get());
        w.i32(self.encoded_header_size as i32);
        value(w, self.header.as_ref().map(Composite::to_bytes));
        pos(w, self.delivery_annotations_position.get());
        w.i32(self.encoded_delivery_annotations_size as i32);
        pos(w, self.message_annotations_position.get());
        value(
            w,
            self.message_annotations().map(|ma| {
                let mut out = Vec::new();
                encode_annotations(section::MESSAGE_ANNOTATIONS, &ma, &mut out);
                out
            }),
        );
        pos(w, self.properties_position.get());
        value(w, self.properties().as_deref().map(Composite::to_bytes));
        pos(w, self.application_properties_position.get());
        pos(w, self.remaining_body_position.get());
        value(
            w,
            self.application_properties.as_ref().map(|ap| {
                let mut out = Vec::new();
                encode_section(
                    section::APPLICATION_PROPERTIES,
                    Value::Map(
                        ap.iter()
                            .map(|(k, v)| (Value::String(k.clone()), v.clone()))
                            .collect(),
                    ),
                    &mut out,
                );
                out
            }),
        );
    }

    /// `setConnectionID`.
    pub fn set_connection_id(&mut self, id: Option<std::sync::Arc<str>>) {
        self.connection_id = id;
    }

    /// `getConnectionID`.
    pub fn connection_id(&self) -> Option<&str> {
        self.connection_id.as_deref()
    }

    /// A message read back from the journal or a page
    /// (`AMQPMessagePersister*.decode`).
    pub fn from_record(record: &AmqpMessageRecord, now: i64) -> Result<Self> {
        let mut m = Self::empty(record.message_format, record.data.clone().into());
        m.message_id = record.message_id;
        m.extra = record
            .extra_properties
            .as_ref()
            .map(|p| Box::new(JavaMap::decoded(p.entries().to_vec())));
        if let Some(e) = record.expiration {
            m.expiration = e;
            m.expiration_reload = true;
        }
        m.reloaded = true;
        m.scan(now)?;
        // reloadAddress: the persisted address, without touching the extra
        // properties.
        m.address = record.address.clone();
        // V4 persisted metadata: durable, priority, memory_estimate.
        if let Some(d) = record.durable {
            m.durable = Some(d);
        }
        if let Some(p) = record.priority {
            m.priority = (p as u8).min(MAX_PRIORITY);
        }
        if let Some(est) = record.memory_estimate
            && est > 0
        {
            let _ = m.memory_estimate.set(i64::from(est));
        }
        Ok(m)
    }

    /// `scanMessageData`: finds the sections and decodes the header, the
    /// annotations and the properties.
    fn scan(&mut self, now: i64) -> Result<()> {
        self.header = None;
        self.message_annotations = None;
        self.scanned = Scanned::default();
        self.properties = None;
        self.application_properties = None;
        if !self.expiration_reload {
            self.expiration = 0;
        }
        self.durable = None;
        self.priority = DEFAULT_PRIORITY;
        self.memory_estimate = OnceLock::new();
        self.encoded_header_size = 0;
        self.delivery_annotations = None;
        self.encoded_delivery_annotations_size = 0;
        self.application_properties_position = Pos::NONE;
        self.application_properties_count = 0;
        self.application_properties_size = 0;
        self.remaining_body_position = Pos::NONE;
        self.creation_time = 0;
        self.group_id = None;
        self.group_sequence = None;
        self.header_position = Pos::NONE;
        self.delivery_annotations_position = Pos::NONE;
        self.message_annotations_position = Pos::NONE;
        self.properties_position = Pos::NONE;
        self.to = None;
        // Taken out while the sections are read, rather than shared.
        let data = std::mem::take(&mut self.data);
        let scanned = self.scan_sections(&data, now);
        self.data = data;
        scanned
    }

    fn scan_sections(&mut self, data: &::bytes::Bytes, now: i64) -> Result<()> {
        let mut d = Decoder::new(data);
        // As scanMessageData: the sections before the application
        // properties are decoded, those and the body are only found.
        while d.has_remaining() {
            let start = d.position();
            let Some(desc) = d.read_described_head()? else {
                self.remaining_body_position = Pos::at(start);
                break;
            };
            match section_code(&desc) {
                Some(section::HEADER) => {
                    let body = d.read()?;
                    self.header_position = Pos::at(start);
                    let header = Header::from_described(&desc, body)?;
                    if let Some(ttl) = header.ttl
                        && !self.expiration_reload
                    {
                        self.expiration = now + i64::from(ttl);
                    }
                    if let Some(p) = header.priority {
                        self.priority = p.min(MAX_PRIORITY);
                    }
                    self.header = Some(header);
                    self.encoded_header_size = d.position() - start;
                }
                Some(section::DELIVERY_ANNOTATIONS) => {
                    let body = d.read()?;
                    self.delivery_annotations_position = Pos::at(start);
                    self.delivery_annotations = Some(Box::new(body));
                    self.encoded_delivery_annotations_size = d.position() - start;
                }
                Some(section::MESSAGE_ANNOTATIONS) => {
                    let body = d.read()?;
                    self.message_annotations_position = Pos::at(start);
                    self.scanned = Scanned::of(&JavaMap::linked(symbol_map(body)?));
                }
                Some(section::PROPERTIES) => {
                    self.properties_position = Pos::at(start);
                    self.scan_properties(data, &mut d)?;
                }
                Some(section::APPLICATION_PROPERTIES) => {
                    let after_desc = d.position();
                    match parse_ap_count_and_skip(&mut d, self.message_id) {
                        Some(count) => self.application_properties_count = count,
                        None => {
                            self.application_properties_count = 0;
                            d.set_position(after_desc);
                            d.skip()?;
                        }
                    }
                    self.application_properties_position = Pos::at(start);
                    self.application_properties_size = d.position() - start;
                    if d.has_remaining() {
                        self.remaining_body_position = Pos::at(d.position());
                    }
                    break;
                }
                _ => {
                    // The body or the footer: kept as they are.
                    self.remaining_body_position = Pos::at(start);
                    break;
                }
            }
        }
        Ok(())
    }

    /// The fields of the properties the broker reads for every message,
    /// without decoding the others (the IDs, the reply address, ...): where
    /// `to` is, the absolute expiry, the creation time and the group.
    fn scan_properties(&mut self, data: &[u8], d: &mut Decoder<'_>) -> Result<()> {
        const TO: usize = 2;
        const ABSOLUTE_EXPIRY_TIME: usize = 8;
        const CREATION_TIME: usize = 9;
        const GROUP_ID: usize = 10;
        const GROUP_SEQUENCE: usize = 11;
        let mut fields = [None; GROUP_SEQUENCE + 1];
        d.list_fields(&mut fields)?;
        let value = |i: usize| -> Result<Value> {
            match fields[i] {
                Some(bytes) => codec::from_slice(bytes),
                None => Ok(Value::Null),
            }
        };
        let field = |what: &str| codec::CodecError::Invalid(format!("properties: bad {what}"));
        if let Some(bytes) = fields[TO]
            && bytes != [codec::code::NULL]
        {
            // Where its encoding is in the data.
            let offset = bytes.as_ptr() as usize - data.as_ptr() as usize;
            self.to = Some((offset as u32, bytes.len() as u32));
        }
        let timestamp = |v: Value, what: &str| match v {
            Value::Null => Ok(None),
            Value::Timestamp(t) => Ok(Some(t)),
            _ => Err(field(what)),
        };
        if let Some(t) = timestamp(value(ABSOLUTE_EXPIRY_TIME)?, "absolute-expiry-time")?
            && t > 0
            && !self.expiration_reload
        {
            self.expiration = t;
        }
        self.creation_time = timestamp(value(CREATION_TIME)?, "creation-time")?.unwrap_or(0);
        self.group_id = match value(GROUP_ID)? {
            Value::Null => None,
            Value::String(s) => Some(s.into_boxed_str()),
            _ => return Err(field("group-id")),
        };
        self.group_sequence = match value(GROUP_SEQUENCE)? {
            Value::Null => None,
            Value::Uint(s) => Some(s),
            _ => return Err(field("group-sequence")),
        };
        Ok(())
    }

    // ------------------------------------------------------------ reading

    pub fn data(&self) -> &[u8] {
        &self.data
    }

    /// Where the body begins in the encoding (`remaining_body_position`), past
    /// the header and the annotation, property and application-property
    /// sections. `None` for a message with no body section.
    pub fn body_position(&self) -> Option<usize> {
        self.remaining_body_position.get()
    }

    pub fn message_id(&self) -> i64 {
        self.message_id
    }

    pub fn header(&self) -> Option<&Header> {
        self.header.as_ref()
    }

    /// The properties: the changed copy, or decoded from the data.
    pub fn properties(&self) -> Option<Cow<'_, Properties>> {
        if let Some(p) = &self.properties {
            return Some(Cow::Borrowed(p));
        }
        let mut d = Decoder::new(&self.data[self.properties_position.get()?..]);
        match d.read() {
            Ok(Value::Described(desc, body)) => Properties::from_described(&desc, *body)
                .ok()
                .map(Cow::Owned),
            _ => None,
        }
    }

    /// The properties to change, decoded from the data the first time.
    fn properties_mut(&mut self) -> &mut Properties {
        if self.properties.is_none() {
            let p = self.properties().map(Cow::into_owned).unwrap_or_default();
            self.properties = Some(Box::new(p));
        }
        self.properties.as_mut().expect("just set")
    }

    /// The message annotations: the changed copy, or decoded from the data.
    pub fn message_annotations(&self) -> Option<Cow<'_, Annotations>> {
        if let Some(ma) = &self.message_annotations {
            return Some(Cow::Borrowed(ma));
        }
        let mut d = Decoder::new(&self.data[self.message_annotations_position.get()?..]);
        match d.read() {
            Ok(Value::Described(_, body)) => symbol_map(*body)
                .ok()
                .map(|m| Cow::Owned(JavaMap::linked(m))),
            _ => None,
        }
    }

    pub fn extra_properties(&self) -> Option<&ExtraProperties> {
        self.extra.as_deref()
    }

    pub fn delivery_annotations(&self) -> Option<&Value> {
        self.delivery_annotations.as_deref()
    }

    /// `getAddressSimpleString`: the address set, else the one kept in the
    /// extra properties, else the `to` field.
    pub fn address(&self) -> Option<SimpleString> {
        if let Some(a) = &self.address {
            return Some(a.clone());
        }
        if let Some(PropertyValue::String(a)) =
            self.extra.as_deref().and_then(|e| e.get(&ADDRESS_KEY))
        {
            return Some(a.clone());
        }
        if let Some(p) = &self.properties {
            return p.to.as_deref().map(SimpleString::from);
        }
        let (at, len) = self.to?;
        match codec::from_slice(self.data.get(at as usize..(at + len) as usize)?) {
            Ok(Value::String(s)) => Some(SimpleString::from(s.as_str())),
            _ => None,
        }
    }

    /// `isDurable`.
    pub fn is_durable(&self) -> bool {
        if let Some(d) = self.durable {
            return d;
        }
        match self.header.as_ref().and_then(|h| h.durable) {
            Some(d) => d,
            None => self.reloaded,
        }
    }

    pub fn priority(&self) -> u8 {
        self.priority
    }

    pub fn expiration(&self) -> i64 {
        self.expiration
    }

    /// `getTimestamp`: the creation time.
    pub fn timestamp(&self) -> i64 {
        match &self.properties {
            Some(p) => p.creation_time.map_or(0, |t| t.0),
            None => self.creation_time,
        }
    }

    /// The group ID and sequence.
    pub fn group(&self) -> (Option<&str>, Option<u32>) {
        match &self.properties {
            Some(p) => (p.group_id.as_deref(), p.group_sequence),
            None => (self.group_id.as_deref(), self.group_sequence),
        }
    }

    /// A message annotation by name.
    pub fn annotation(&self, name: &str) -> Option<Value> {
        self.message_annotations()?
            .find(|k| k.as_str() == name)
            .cloned()
    }

    /// `getMessageAnnotation(String)`: the annotation under the name as
    /// `toAnnotationName` makes it, else under the name itself.
    pub fn annotation_lookup(&self, name: &str) -> Option<Value> {
        self.annotation(&to_annotation_name(name))
            .or_else(|| self.annotation(name))
    }

    /// What the broker reads of the annotations: from the changed copy, or
    /// as the last scan found them.
    fn scanned(&self) -> Scanned {
        match &self.message_annotations {
            Some(ma) => Scanned::of(ma),
            None => self.scanned,
        }
    }

    /// `getRoutingType`: `x-opt-routing-type`, else from `x-opt-jms-dest`.
    pub fn routing_type(&self) -> Option<i8> {
        self.scanned().routing_type
    }

    /// `getScheduledDeliveryTime`: `x-opt-delivery-time`, else now plus
    /// `x-opt-delivery-delay`, else 0.
    pub fn scheduled_delivery_time(&self, now: i64) -> i64 {
        let s = self.scanned();
        if let Some(t) = s.delivery_time {
            return t;
        }
        if let Some(d) = s.delivery_delay {
            return now + d;
        }
        0
    }

    /// The application properties, decoded (`lazyDecodeApplicationProperties`).
    pub fn application_properties(&self) -> Vec<(String, Value)> {
        if let Some(a) = &self.application_properties {
            return a.clone();
        }
        let Some(pos) = self.application_properties_position.get() else {
            return Vec::new();
        };
        let mut d = Decoder::new(&self.data[pos..]);
        match d.read() {
            Ok(Value::Described(_, body)) => string_map(*body).unwrap_or_default(),
            _ => Vec::new(),
        }
    }

    pub fn application_property(&self, key: &str) -> Option<Value> {
        self.application_properties()
            .into_iter()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v)
    }

    /// `getBody`: the first `amqp-sequence`, `amqp-value` or `data`
    /// section after the application properties.
    pub fn body(&self) -> Option<(u64, Value)> {
        self.scan_section(&[section::AMQP_SEQUENCE, section::AMQP_VALUE, section::DATA])
    }

    /// `getFooter`.
    pub fn footer(&self) -> Option<Value> {
        self.scan_section(&[section::FOOTER]).map(|(_, v)| v)
    }

    fn scan_section(&self, codes: &[u64]) -> Option<(u64, Value)> {
        let pos = self.remaining_body_position.get()?;
        let mut d = Decoder::new(&self.data[pos..]);
        while d.has_remaining() {
            let Ok(Value::Described(desc, body)) = d.read() else {
                return None;
            };
            if let Some(c) = section_code(&desc)
                && codes.contains(&c)
            {
                return Some((c, *body));
            }
        }
        None
    }

    /// `getEncodeSize`: the encoding without its delivery annotations. A
    /// large message keeps its body in a file and encodes as 0, as
    /// `AMQPLargeMessage.getEncodeSize` does; its headers in memory may not
    /// cover the delivery-annotation length the record still carries, so
    /// subtracting it here would underflow.
    pub fn encode_size(&self) -> usize {
        if self.large {
            return 0;
        }
        self.data.len() - self.encoded_delivery_annotations_size
    }

    /// `getApplicationPropertiesCount`: number of entries in the
    /// `application-properties` map.
    pub fn application_properties_count(&self) -> usize {
        self.application_properties_count
    }

    /// `getApplicationPropertiesEncodingSize`: encoded byte length of the
    /// `application-properties` section.
    fn application_properties_encoding_size(&self) -> usize {
        if self.large {
            return self.application_properties_size;
        }
        match self.application_properties_position.get() {
            None => 0,
            Some(pos) => self
                .remaining_body_position
                .get()
                .unwrap_or(self.data.len())
                .saturating_sub(pos),
        }
    }

    /// `getMemoryEstimate`: cached, immutable estimate matching Artemis 2.58.0
    /// (`AMQPStandardMessage` / `AMQPLargeMessage`):
    /// - Standard: `BASE_MEMORY_OVERHEAD + data.len() + ap_encoding_size * 2 + ap_count * 4`
    /// - Large: `BASE_MEMORY_OVERHEAD + extra_properties_encode_size + ap_encoding_size * 2 + ap_count * 4`
    pub fn memory_estimate(&self) -> i64 {
        *self.memory_estimate.get_or_init(|| {
            let ap_size = self.application_properties_encoding_size();
            let ap_count = self.application_properties_count;
            if self.large {
                let extra_size = self.extra_properties_typed().map_or(0, |p| p.encode_size());
                BASE_MEMORY_OVERHEAD + (extra_size + ap_size * 2 + ap_count * 4) as i64
            } else {
                BASE_MEMORY_OVERHEAD + (self.data.len() + ap_size * 2 + ap_count * 4) as i64
            }
        })
    }

    // ------------------------------------------------------------ changing

    pub fn set_message_id(&mut self, id: i64) {
        self.message_id = id;
    }

    /// The address `serverSend` gives the message: set (`setAddress`) when
    /// the message names another, else kept as the one it names, as
    /// `getAddressSimpleString` keeps what it finds, so that a message
    /// shares the caller's rather than decoding its own.
    pub fn route_to(&mut self, address: SimpleString) {
        if self.address_is(&address) {
            self.address = Some(address);
        } else {
            self.set_address(address);
        }
    }

    /// Whether [`address`](Self::address) is `a`, found without making it.
    fn address_is(&self, a: &SimpleString) -> bool {
        if let Some(x) = &self.address {
            return x == a;
        }
        if let Some(PropertyValue::String(x)) =
            self.extra.as_deref().and_then(|e| e.get(&ADDRESS_KEY))
        {
            return x == a;
        }
        if let Some(p) = &self.properties {
            return p.to.as_deref().is_some_and(|t| a.eq_str(t));
        }
        let Some((at, len)) = self.to else {
            return false;
        };
        let encoded = self.data.get(at as usize..(at + len) as usize);
        match encoded.and_then(codec::utf8_string) {
            Some(s) => a.eq_str(s),
            None => false,
        }
    }

    /// `setAddress`: also kept in the extra properties.
    pub fn set_address(&mut self, address: SimpleString) {
        self.address = Some(address.clone());
        self.extra_mut()
            .insert(ADDRESS_PROPERTY.into(), PropertyValue::String(address));
    }

    fn extra_mut(&mut self) -> &mut ExtraProperties {
        // createExtraProperties: a new TypedProperties, whose HashMap the
        // first put makes.
        self.extra
            .get_or_insert_with(|| Box::new(JavaMap::new(Kind::Hash(None))))
    }

    /// The annotations to change: the decoded ones (a `LinkedHashMap`), or
    /// with none, a new `HashMap` (`getMessageAnnotationsMap(true)`).
    fn annotations_mut(&mut self) -> &mut Annotations {
        if self.message_annotations.is_none() {
            let ma = self
                .message_annotations()
                .map_or_else(|| JavaMap::new(Kind::Hash(None)), Cow::into_owned);
            self.message_annotations = Some(Box::new(ma));
        }
        self.message_annotations.as_mut().expect("just set")
    }

    /// `setMessageAnnotation`.
    pub fn set_annotation(&mut self, name: &str, value: Value) {
        self.annotations_mut().insert(Symbol::from(name), value);
    }

    /// `removeMessageAnnotation`.
    pub fn remove_annotation(&mut self, name: &str) -> Option<Value> {
        if self.message_annotations.is_none() && self.message_annotations_position.get().is_none() {
            return None;
        }
        self.annotations_mut().remove(&Symbol::from(name))
    }

    /// `setExpiration`: an absolute expiry time replaces any TTL.
    pub fn set_expiration(&mut self, expiration: i64) {
        if self.properties.is_some() || self.properties_position.get().is_some() || expiration > 0 {
            self.properties_mut().absolute_expiry_time =
                (expiration > 0).then_some(Timestamp(expiration));
        }
        if let Some(h) = &mut self.header {
            h.ttl = None;
        }
        self.expiration = expiration.max(0);
    }

    /// `setRoutingType`.
    pub fn set_routing_type(&mut self, routing_type: Option<i8>) {
        match routing_type {
            None => {
                // removeMessageAnnotation on a missing map does nothing.
                self.remove_annotation(annotation::ROUTING_TYPE);
            }
            Some(t) => self.set_annotation(annotation::ROUTING_TYPE, Value::Byte(t)),
        }
    }

    /// `setBrokerProperty`: an `x-opt-` annotation and an extra property.
    pub fn set_broker_property(&mut self, key: &str, value: PropertyValue) {
        self.set_annotation(&to_annotation_name(key), property_to_value(&value));
        self.extra_mut().insert(SimpleString::from(key), value);
    }

    /// `removeBrokerProperty`: mirrors [`Self::set_broker_property`], removing
    /// both the `x-opt-` annotation and the extra property.
    pub fn remove_broker_property(&mut self, key: &str) -> Option<PropertyValue> {
        self.remove_annotation(&to_annotation_name(key));
        self.remove_extra_property(key)
    }

    /// `putExtraBytesProperty`: kept with the message, not in its encoding.
    pub fn set_extra_property(&mut self, key: &str, value: PropertyValue) {
        self.extra_mut().insert(SimpleString::from(key), value);
    }

    /// `removeExtraBytesProperty` and the like.
    pub fn remove_extra_property(&mut self, key: &str) -> Option<PropertyValue> {
        self.extra.as_mut()?.remove(&SimpleString::from(key))
    }

    fn application_properties_mut(&mut self) -> &mut Vec<(String, Value)> {
        if self.application_properties.is_none() {
            self.application_properties = Some(self.application_properties());
        }
        self.application_properties.as_mut().expect("just set")
    }

    /// `putObjectProperty` and the typed puts: an application property.
    pub fn put_property(&mut self, key: &str, value: Value) {
        let props = self.application_properties_mut();
        match props.iter_mut().find(|(k, _)| k == key) {
            Some(e) => e.1 = value,
            None => props.push((key.to_owned(), value)),
        }
    }

    /// The properties section's `user-id`.
    pub fn set_user_id(&mut self, user: Vec<u8>) {
        self.properties_mut().user_id = Some(user);
    }

    /// The message's `user-id`, taken off.
    pub fn clear_user_id(&mut self) {
        if self.properties().is_some_and(|p| p.user_id.is_some()) {
            self.properties_mut().user_id = None;
        }
    }

    /// `removeProperty`.
    pub fn remove_property(&mut self, key: &str) -> Option<Value> {
        let props = self.application_properties_mut();
        let i = props.iter().position(|(k, _)| k == key)?;
        Some(props.remove(i).1)
    }

    /// `setScheduledDeliveryTime`.
    pub fn set_scheduled_delivery_time(&mut self, time: i64) {
        if time > 0 {
            self.set_annotation(annotation::DELIVERY_TIME, Value::Long(time));
            self.remove_annotation(annotation::DELIVERY_DELAY);
        } else {
            self.remove_annotation(annotation::DELIVERY_TIME);
            self.remove_annotation(annotation::DELIVERY_DELAY);
        }
    }

    /// `setDurable`.
    pub fn set_durable(&mut self, durable: bool) {
        self.header.get_or_insert_with(Header::default).durable = Some(durable);
        self.durable = Some(durable);
    }

    /// `setPriority`.
    pub fn set_priority(&mut self, priority: u8) {
        self.priority = priority.min(MAX_PRIORITY);
        self.header.get_or_insert_with(Header::default).priority = Some(priority);
    }

    /// `reencode`: writes the working copy of the sections over the
    /// encoding (`encodeMessage`), then scans it again.
    pub fn reencode(&mut self, now: i64) {
        if let Some(a) = self.address.clone()
            && (self.properties.is_some() || self.properties_position.get().is_some())
        {
            self.properties_mut().to = Some(a.to_string_lossy());
        }
        if self.large {
            // AMQPLargeMessage.reencode: the file stays; the sections go
            // out from the record.
            self.reencoded = true;
            return;
        }
        let mut out = Vec::with_capacity(self.data.len() + 64);
        if let Some(h) = &self.header {
            h.encode(&mut out);
        }
        // Delivery annotations are not kept.
        if let Some(ma) = self.message_annotations() {
            encode_annotations(section::MESSAGE_ANNOTATIONS, &ma, &mut out);
        }
        if let Some(p) = self.properties() {
            p.encode(&mut out);
        }
        if let Some(ap) = &self.application_properties {
            codec::encode(
                &Value::described(
                    Descriptor::Code(section::APPLICATION_PROPERTIES),
                    Value::Map(
                        ap.iter()
                            .map(|(k, v)| (Value::String(k.clone()), v.clone()))
                            .collect(),
                    ),
                ),
                &mut out,
            );
            if let Some(pos) = self.remaining_body_position.get() {
                out.extend(&self.data[pos..]);
            }
        } else if let Some(pos) = self.application_properties_position.get() {
            out.extend(&self.data[pos..]);
        } else if let Some(pos) = self.remaining_body_position.get() {
            out.extend(&self.data[pos..]);
        }
        self.data = out.into();
        // The broker's working copy goes: what is read next comes from the
        // new encoding.
        if self.scan(now).is_err() {
            tracing::warn!(
                "message {}: re-encoded message does not decode",
                self.message_id
            );
        }
    }

    /// `copy(newID)`: the same encoding with a copy of the extra
    /// properties, scanned afresh.
    pub fn copy(&self, new_id: i64, now: i64) -> Self {
        if self.large {
            // A large message keeps its sections decoded in memory and its
            // body in a file, so its `data` is bodyless (often empty);
            // rescanning that would reset its priority, durability and the
            // rest. Keep the decoded sections, give the copy its own ID, and
            // (as Artemis does) start it without extra properties.
            let mut c = self.clone();
            c.message_id = new_id;
            c.extra = None;
            return c;
        }
        let mut c = Self::empty(self.message_format, self.data.clone());
        c.message_id = new_id;
        c.extra = self
            .extra
            .as_deref()
            .map(|e| Box::new(JavaMap::hash_copy(e)));
        if c.scan(now).is_err() {
            // The original scanned; the bytes are the same.
            return self.clone();
        }
        c
    }

    // --------------------------------------------------------- persisting

    fn extra_properties_typed(&self) -> Option<TypedProperties> {
        self.extra.as_ref().map(|e| {
            let mut p = TypedProperties::new();
            for (k, v) in e.iter() {
                p.insert(k.clone(), v.clone());
            }
            if e.is_empty() {
                // An empty map still encodes as NOT_NULL with no entries.
                p = empty_properties();
            }
            p
        })
    }

    /// The record `AMQPMessagePersisterV3` (`wire_version == 1`) or
    /// `AMQPMessagePersisterV4` (`wire_version >= 2`) writes.
    pub fn record_for_wire(&self, wire_version: u8) -> AmqpMessageRecord {
        let extra = self.extra_properties_typed();
        if wire_version == 1 {
            AmqpMessageRecord {
                persister_id: persister::AMQP_MESSAGE_V3,
                message_id: self.message_id,
                message_format: self.message_format,
                address: self.address(),
                data: self.data.to_vec(),
                extra_properties: extra,
                expiration: Some(self.expiration),
                durable: None,
                memory_estimate: None,
                priority: None,
            }
        } else {
            AmqpMessageRecord {
                persister_id: persister::AMQP_MESSAGE_V4,
                message_id: self.message_id,
                message_format: self.message_format,
                address: self.address(),
                data: self.data.to_vec(),
                extra_properties: extra,
                expiration: Some(self.expiration),
                durable: Some(self.is_durable()),
                memory_estimate: Some(self.memory_estimate() as i32),
                priority: Some(self.priority as i8),
            }
        }
    }

    /// The record written with the default embed wire version.
    pub fn record(&self) -> AmqpMessageRecord {
        self.record_for_wire(saranga_server::message::default_amqp_embed_wire_version())
    }

    pub fn persisted_for_wire(&self, wire_version: u8) -> PersistedMessage {
        if self.large {
            return PersistedMessage::AmqpLarge(self.large_record_for_wire(wire_version));
        }
        PersistedMessage::Amqp(self.record_for_wire(wire_version))
    }

    pub fn persisted(&self) -> PersistedMessage {
        self.persisted_for_wire(saranga_server::message::default_amqp_embed_wire_version())
    }

    /// The record `AMQPLargeMessagePersister` (`wire_version == 1`) or
    /// `AMQPLargeMessagePersisterV2` (`wire_version >= 2`) writes.
    pub fn large_record_for_wire(&self, wire_version: u8) -> AmqpLargeMessageRecord {
        let extra = self.extra_properties_typed();
        if wire_version == 1 {
            AmqpLargeMessageRecord {
                persister_id: persister::AMQP_LARGE_MESSAGE,
                message_id: self.message_id,
                durable: self.is_durable(),
                message_format: self.message_format,
                address: self.address(),
                extra_properties: extra,
                saved_encoding: self.saved_encoding_v1(),
                expiration: None,
                memory_estimate: None,
                priority: None,
                reencoded: None,
            }
        } else {
            AmqpLargeMessageRecord {
                persister_id: persister::AMQP_LARGE_MESSAGE_V2,
                message_id: self.message_id,
                durable: self.is_durable(),
                message_format: self.message_format,
                address: self.address(),
                extra_properties: extra,
                saved_encoding: self.saved_encoding(),
                expiration: Some(self.expiration),
                memory_estimate: Some(self.memory_estimate() as i32),
                priority: Some(self.priority as i8),
                reencoded: Some(self.reencoded),
            }
        }
    }

    /// The large-message record written with the default embed wire version.
    pub fn large_record(&self) -> AmqpLargeMessageRecord {
        self.large_record_for_wire(saranga_server::message::default_amqp_embed_wire_version())
    }

    /// `getSendBuffer(deliveryCount)`: the encoding a consumer receives.
    /// A redelivery carries a header with the delivery count, and delivery
    /// annotations are dropped.
    pub fn send_buffer(&self, delivery_count: i32) -> Vec<u8> {
        if self.large {
            return self.large_send_buffer();
        }
        if delivery_count <= 1 && self.delivery_annotations.is_none() {
            return self.data.to_vec();
        }
        // createDeliveryCopy
        let mut out = Vec::with_capacity(self.data.len() + 16);
        let header = match &self.header {
            Some(h) => Some(h.clone()),
            None if delivery_count > 1 => Some(Header::default()),
            None => None,
        };
        if let Some(mut h) = header {
            h.delivery_count = Some((delivery_count - 1).max(0) as u32);
            h.encode(&mut out);
        }
        let skip = self.encoded_header_size + self.encoded_delivery_annotations_size;
        out.extend(&self.data[skip.min(self.data.len())..]);
        out
    }
}

impl AmqpMessage {
    /// Like [`AmqpMessage::send_buffer_with`], borrowing `self.data` when
    /// the stored bytes can go out unchanged.
    pub fn send_buffer_cow(
        &self,
        delivery_count: i32,
        da: Option<&Annotations>,
    ) -> std::borrow::Cow<'_, [u8]> {
        if !self.large && da.is_none() && delivery_count <= 1 && self.delivery_annotations.is_none()
        {
            return std::borrow::Cow::Borrowed(&self.data);
        }
        std::borrow::Cow::Owned(self.send_buffer_with(delivery_count, da))
    }

    /// `getSendBuffer(deliveryCount, reference)` for a reference carrying
    /// delivery annotations (a mirror's): they replace the message's own.
    pub fn send_buffer_with(&self, delivery_count: i32, da: Option<&Annotations>) -> Vec<u8> {
        let Some(da) = da else {
            return self.send_buffer(delivery_count);
        };
        if self.large {
            return self.large_send_buffer_with(Some(da));
        }
        // createDeliveryCopy
        let mut out = Vec::with_capacity(self.data.len() + 64);
        if delivery_count > 1 {
            let mut h = self.header.clone().unwrap_or_default();
            h.delivery_count = Some((delivery_count - 1) as u32);
            h.encode(&mut out);
        } else {
            out.extend(&self.data[..self.encoded_header_size.min(self.data.len())]);
        }
        encode_annotations(section::DELIVERY_ANNOTATIONS, da, &mut out);
        let skip = self.encoded_header_size + self.encoded_delivery_annotations_size;
        out.extend(&self.data[skip.min(self.data.len())..]);
        out
    }

    /// `AMQPLargeMessageWriter`: the header as stored (its delivery count
    /// is not updated), then the file after the header and delivery
    /// annotations; a re-encoded message's annotations, properties and
    /// application properties come from the record.
    fn large_send_buffer(&self) -> Vec<u8> {
        self.large_send_buffer_with(None)
    }

    /// [`AmqpMessage::large_send_buffer`], with the reference's delivery
    /// annotations after the header.
    fn large_send_buffer_with(&self, da: Option<&Annotations>) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.data.len() + 64);
        if let Some(h) = &self.header {
            h.encode(&mut out);
        }
        if let Some(da) = da {
            encode_annotations(section::DELIVERY_ANNOTATIONS, da, &mut out);
        }
        let mut position = self.encoded_header_size + self.encoded_delivery_annotations_size;
        if self.reencoded
            && let Some(body) = self.remaining_body_position.get()
        {
            if let Some(ma) = self.message_annotations() {
                encode_annotations(section::MESSAGE_ANNOTATIONS, &ma, &mut out);
            }
            if let Some(p) = self.properties() {
                p.encode(&mut out);
            }
            if let Some(ap) = &self.application_properties {
                encode_section(
                    section::APPLICATION_PROPERTIES,
                    Value::Map(
                        ap.iter()
                            .map(|(k, v)| (Value::String(k.clone()), v.clone()))
                            .collect(),
                    ),
                    &mut out,
                );
            }
            position = body;
        }
        out.extend(&self.data[position.min(self.data.len())..]);
        out
    }
}

/// `AMQPMessage.parseApCountAndSkip`: reads the entry count of an
/// `application-properties` map without decoding its entries and skips past
/// it. Returns `None` on invalid encoding after logging `AMQ111015`.
fn parse_ap_count_and_skip(d: &mut Decoder<'_>, message_id: i64) -> Option<usize> {
    let pos = d.position();
    let rest = d.rest();
    let &code = rest.first()?;
    let (count, advance) = match code {
        codec::code::MAP8 => {
            if rest.len() < 2 {
                tracing::warn!(
                    "AMQ111015: AMQP message {message_id} has invalid application properties encoding. Invalid size on encoding"
                );
                return None;
            }
            let size = usize::from(rest[1]);
            if size < 1 || 2 + size > rest.len() {
                tracing::warn!(
                    "AMQ111015: AMQP message {message_id} has invalid application properties encoding. Invalid size on encoding"
                );
                return None;
            }
            let count = usize::from(rest[2]);
            (count, 2 + size)
        }
        codec::code::MAP32 => {
            if rest.len() < 5 {
                tracing::warn!(
                    "AMQ111015: AMQP message {message_id} has invalid application properties encoding. Invalid size on encoding"
                );
                return None;
            }
            let size = i32::from_be_bytes([rest[1], rest[2], rest[3], rest[4]]);
            if size < 4 || (size as usize) > rest.len() - 5 {
                tracing::warn!(
                    "AMQ111015: AMQP message {message_id} has invalid application properties encoding. Invalid size on encoding"
                );
                return None;
            }
            let count = i32::from_be_bytes([rest[5], rest[6], rest[7], rest[8]]);
            if count < 0 {
                tracing::warn!(
                    "AMQ111015: AMQP message {message_id} has invalid application properties encoding. invalid properties count"
                );
                return None;
            }
            (count as usize, 5 + size as usize)
        }
        codec::code::NULL => {
            d.set_position(pos + 1);
            return Some(0);
        }
        _ => {
            tracing::warn!(
                "AMQ111015: AMQP message {message_id} has invalid application properties encoding. Invalid encoding type"
            );
            return None;
        }
    };
    if count % 2 != 0 {
        tracing::warn!(
            "AMQ111015: AMQP message {message_id} has invalid application properties encoding. invalid properties count"
        );
        return None;
    }
    d.set_position(pos + advance);
    Some(count / 2)
}

/// An empty `TypedProperties` that is not null.
fn empty_properties() -> TypedProperties {
    let mut p = TypedProperties::new();
    let k = SimpleString::from("x");
    p.insert(k.clone(), PropertyValue::Null);
    p.remove(&k);
    p
}

/// The section descriptor code, from a code or a name.
pub fn section_code(d: &Descriptor) -> Option<u64> {
    match d {
        Descriptor::Code(c) => Some(*c),
        Descriptor::Name(n) => Some(match n.as_str() {
            "amqp:header:list" => section::HEADER,
            "amqp:delivery-annotations:map" => section::DELIVERY_ANNOTATIONS,
            "amqp:message-annotations:map" => section::MESSAGE_ANNOTATIONS,
            "amqp:properties:list" => section::PROPERTIES,
            "amqp:application-properties:map" => section::APPLICATION_PROPERTIES,
            "amqp:data:binary" => section::DATA,
            "amqp:amqp-sequence:list" => section::AMQP_SEQUENCE,
            "amqp:amqp-value:*" => section::AMQP_VALUE,
            "amqp:footer:map" => section::FOOTER,
            _ => return None,
        }),
    }
}

/// A map with symbol keys (annotations).
fn symbol_map(v: Value) -> Result<Vec<(Symbol, Value)>> {
    match v {
        Value::Map(entries) => Ok(
            last_of_each(entries.into_iter().filter_map(|(k, v)| match k {
                Value::Symbol(s) => Some(((true, s.0), v)),
                Value::String(s) => Some(((false, s), v)),
                _ => None,
            }))
            .into_iter()
            .map(|((_, k), v)| (Symbol(k), v))
            .collect(),
        ),
        Value::Null => Ok(Vec::new()),
        other => codec::invalid(format!("annotations {other:?}")),
    }
}

/// A map with string keys (application properties).
fn string_map(v: Value) -> Result<Vec<(String, Value)>> {
    match v {
        Value::Map(entries) => Ok(
            last_of_each(entries.into_iter().filter_map(|(k, v)| match k {
                Value::String(s) => Some(((false, s), v)),
                Value::Symbol(s) => Some(((true, s.0), v)),
                _ => None,
            }))
            .into_iter()
            .map(|((_, k), v)| (k, v))
            .collect(),
        ),
        Value::Null => Ok(Vec::new()),
        other => codec::invalid(format!("application properties {other:?}")),
    }
}

/// Proton decodes a map with a `put` for each entry, so a key that repeats
/// is one entry, at the place of its first, with the value of its last.
/// Keys are (is a symbol, text): a symbol and a string of the same text
/// are two keys in Java.
fn last_of_each(
    entries: impl Iterator<Item = ((bool, String), Value)>,
) -> Vec<((bool, String), Value)> {
    let entries: Vec<_> = entries.collect();
    // Few entries: compared pairwise, as cheap as hashing them.
    if entries.len() <= 16
        && !entries
            .iter()
            .enumerate()
            .any(|(i, (k, _))| entries[..i].iter().any(|(e, _)| e == k))
    {
        return entries;
    }
    let mut first: std::collections::HashMap<(bool, String), usize> =
        std::collections::HashMap::with_capacity(entries.len());
    let mut kept: Vec<((bool, String), Value)> = Vec::with_capacity(entries.len());
    for (k, v) in entries {
        match first.get(&k) {
            Some(&at) => kept[at].1 = v,
            None => {
                first.insert(k.clone(), kept.len());
                kept.push((k, v));
            }
        }
    }
    kept
}

/// Writes annotations in their Java map's order.
fn encode_annotations(code: u64, map: &Annotations, out: &mut Vec<u8>) {
    codec::encode(
        &Value::described(
            Descriptor::Code(code),
            Value::Map(
                map.iter()
                    .map(|(k, v)| (Value::Symbol(k.clone()), v.clone()))
                    .collect(),
            ),
        ),
        out,
    );
}

/// A broker property as an annotation value (`setMessageAnnotation`:
/// `SimpleString` becomes `String`).
pub fn property_to_value(v: &PropertyValue) -> Value {
    match v {
        PropertyValue::Null => Value::Null,
        PropertyValue::Bool(b) => Value::Boolean(*b),
        PropertyValue::Byte(b) => Value::Byte(*b),
        PropertyValue::Bytes(b) => Value::Binary(b.clone()),
        PropertyValue::Short(s) => Value::Short(*s),
        PropertyValue::Int(i) => Value::Int(*i),
        PropertyValue::Long(l) => Value::Long(*l),
        PropertyValue::Float(f) => Value::Float(*f),
        PropertyValue::Double(d) => Value::Double(*d),
        PropertyValue::Char(c) => Value::Char(u32::from(*c)),
        PropertyValue::String(s) => Value::String(s.to_string_lossy()),
    }
}

/// Encodes one section.
pub fn encode_section(code: u64, body: Value, out: &mut Vec<u8>) {
    codec::encode(&Value::described(Descriptor::Code(code), body), out);
}

#[cfg(test)]
mod repeated_key_tests {
    use super::*;

    /// A map key that repeats reads as its last value, as proton's decode
    /// makes it, in the application properties and the annotations alike.
    #[test]
    fn a_repeated_map_key_reads_as_its_last_value() {
        let s = |t: &str| Value::String(t.into());
        let sym = |t: &str| Value::Symbol(Symbol(t.into()));
        let mut data = Vec::new();
        encode_section(
            section::MESSAGE_ANNOTATIONS,
            Value::Map(vec![
                (sym("x-opt-a"), s("first")),
                (sym("x-opt-b"), s("b")),
                (sym("x-opt-a"), s("last")),
            ]),
            &mut data,
        );
        encode_section(
            section::APPLICATION_PROPERTIES,
            Value::Map(vec![
                (s("k"), s("first")),
                (s("other"), s("o")),
                (s("k"), s("last")),
            ]),
            &mut data,
        );
        encode_section(section::AMQP_VALUE, s("body"), &mut data);
        let m = AmqpMessage::new(0, data, 0).unwrap();
        assert_eq!(m.application_property("k"), Some(s("last")));
        assert_eq!(m.application_properties().len(), 2);
        assert_eq!(m.annotation("x-opt-a"), Some(s("last")));
        assert_eq!(m.message_annotations().unwrap().len(), 2);
    }

    #[test]
    fn memory_estimate_uses_base_overhead_and_is_immutable() {
        use saranga_storage::RecordCodec;

        // No application properties: BASE_MEMORY_OVERHEAD + data.len().
        let mut plain = Vec::new();
        encode_section(section::AMQP_VALUE, Value::string("hello"), &mut plain);
        let msg = AmqpMessage::new(0, plain.clone(), 0).unwrap();
        assert_eq!(msg.application_properties_count(), 0);
        assert_eq!(
            msg.memory_estimate(),
            BASE_MEMORY_OVERHEAD + plain.len() as i64
        );

        // MAP8 application properties: 1300 + data.len() + ap_size * 2 + ap_count * 4.
        let mut ap_section = Vec::new();
        encode_section(
            section::APPLICATION_PROPERTIES,
            Value::Map(vec![
                (Value::string("k1"), Value::string("v1")),
                (Value::string("k2"), Value::Int(42)),
            ]),
            &mut ap_section,
        );
        let mut body_section = Vec::new();
        encode_section(
            section::AMQP_VALUE,
            Value::string("payload"),
            &mut body_section,
        );
        let mut with_ap = ap_section.clone();
        with_ap.extend_from_slice(&body_section);

        let mut msg = AmqpMessage::new(0, with_ap.clone(), 0).unwrap();
        msg.set_message_id(77);
        msg.set_address("orders".into());
        msg.set_priority(7);
        msg.set_durable(false);
        msg.set_expiration(123_456);
        assert_eq!(msg.application_properties_count(), 2);
        let expected = BASE_MEMORY_OVERHEAD + (with_ap.len() + ap_section.len() * 2 + 2 * 4) as i64;
        assert_eq!(msg.memory_estimate(), expected);
        // Reading application properties must not mutate the estimate.
        assert_eq!(msg.application_properties().len(), 2);
        assert_eq!(msg.memory_estimate(), expected);

        // Wire v1 vs v2 persister selection.
        let v1 = msg.persisted_for_wire(1);
        assert_eq!(v1.persister_id(), persister::AMQP_MESSAGE_V3);
        let v2 = msg.persisted_for_wire(2);
        assert_eq!(v2.persister_id(), persister::AMQP_MESSAGE_V4);

        // V4 encode/decode round-trip preserves metadata and cached memory estimate.
        let encoded_v4 = v2.encode();
        let decoded_v4 = PersistedMessage::decode(&encoded_v4).unwrap();
        let PersistedMessage::Amqp(rec) = &decoded_v4 else {
            panic!("expected V4 AMQP record");
        };
        assert_eq!(rec.persister_id, persister::AMQP_MESSAGE_V4);
        assert_eq!(rec.durable, Some(false));
        assert_eq!(rec.priority, Some(7));
        assert_eq!(rec.expiration, Some(123_456));
        assert_eq!(rec.memory_estimate, Some(expected as i32));

        let reloaded = AmqpMessage::from_record(rec, 0).unwrap();
        assert_eq!(reloaded.message_id(), 77);
        assert_eq!(reloaded.address(), Some(SimpleString::from("orders")));
        assert!(!reloaded.is_durable());
        assert_eq!(reloaded.priority(), 7);
        assert_eq!(reloaded.expiration(), 123_456);
        assert_eq!(reloaded.memory_estimate(), expected);

        // Describe works cleanly on V4 records.
        let (_, desc) = crate::describe::describe(&decoded_v4).unwrap();
        assert!(desc.contains("durable=false"));
        assert!(desc.contains("messageID=77"));
    }

    #[test]
    fn null_and_invalid_application_properties_fall_back_to_zero_count() {
        // ApplicationProperties(null): 0x00 0x53 0x74 0x40
        let null_ap = vec![0x00, 0x53, 0x74, codec::code::NULL];
        let msg = AmqpMessage::new(0, null_ap.clone(), 0).unwrap();
        assert_eq!(msg.application_properties_count(), 0);
        assert_eq!(
            msg.memory_estimate(),
            BASE_MEMORY_OVERHEAD + (null_ap.len() + null_ap.len() * 2) as i64
        );

        // Odd entry count in MAP8 (invalid): logs AMQ111015 and falls back to 0.
        let mut odd_ap = vec![0x00, 0x53, 0x74, codec::code::MAP8, 4, 1, 0xa1, 1, b'k'];
        encode_section(section::AMQP_VALUE, Value::string("ok"), &mut odd_ap);
        let msg = AmqpMessage::new(0, odd_ap, 0).unwrap();
        assert_eq!(msg.application_properties_count(), 0);
        assert!(msg.memory_estimate() >= BASE_MEMORY_OVERHEAD);
    }

    #[test]
    fn large_message_v2_roundtrip_and_memory_estimate() {
        use saranga_storage::RecordCodec;

        let mut ap_section = Vec::new();
        encode_section(
            section::APPLICATION_PROPERTIES,
            Value::Map(vec![
                (Value::string("a"), Value::string("one")),
                (Value::string("b"), Value::string("two")),
                (Value::string("c"), Value::Int(3)),
            ]),
            &mut ap_section,
        );
        let mut data = Vec::new();
        let h = Header {
            durable: Some(true),
            priority: Some(8),
            ..Default::default()
        };
        h.encode(&mut data);
        data.extend_from_slice(&ap_section);
        encode_section(section::DATA, Value::Binary(vec![0xaa; 64]), &mut data);

        let mut msg = AmqpMessage::new(0, data.clone(), 0).unwrap();
        msg.set_message_id(555);
        msg.set_address("big".into());
        msg.set_expiration(999_999);
        msg.make_large();
        msg.reencode(0);

        let extra_size = msg.extra_properties_typed().unwrap().encode_size();
        let expected_est =
            BASE_MEMORY_OVERHEAD + (extra_size + ap_section.len() * 2 + 3 * 4) as i64;
        assert_eq!(msg.memory_estimate(), expected_est);

        // Wire v1 vs v2.
        let v1 = msg.persisted_for_wire(1);
        assert_eq!(v1.persister_id(), persister::AMQP_LARGE_MESSAGE);
        let v2 = msg.persisted_for_wire(2);
        assert_eq!(v2.persister_id(), persister::AMQP_LARGE_MESSAGE_V2);

        // V2 encode/decode round-trip.
        let encoded_v2 = v2.encode();
        let decoded_v2 = PersistedMessage::decode(&encoded_v2).unwrap();
        let PersistedMessage::AmqpLarge(rec) = &decoded_v2 else {
            panic!("expected LargeV2 AMQP record");
        };
        assert_eq!(rec.persister_id, persister::AMQP_LARGE_MESSAGE_V2);
        assert!(rec.durable);
        assert_eq!(rec.expiration, Some(999_999));
        assert_eq!(rec.priority, Some(8));
        assert_eq!(rec.reencoded, Some(true));
        assert_eq!(rec.memory_estimate, Some(expected_est as i32));

        let reloaded = AmqpMessage::from_large_record(rec, data.clone(), 0).unwrap();
        assert_eq!(reloaded.message_id(), 555);
        assert_eq!(reloaded.address(), Some(SimpleString::from("big")));
        assert!(reloaded.is_durable());
        assert_eq!(reloaded.priority(), 8);
        assert_eq!(reloaded.expiration(), 999_999);
        assert_eq!(reloaded.memory_estimate(), expected_est);
        assert!(reloaded.reencoded);

        // V1 encode/decode round-trip still works cleanly.
        let encoded_v1 = v1.encode();
        let PersistedMessage::AmqpLarge(rec_v1) = PersistedMessage::decode(&encoded_v1).unwrap()
        else {
            panic!("expected LargeV1 AMQP record");
        };
        assert_eq!(rec_v1.persister_id, persister::AMQP_LARGE_MESSAGE);
        let reloaded_v1 = AmqpMessage::from_large_record(&rec_v1, data, 0).unwrap();
        assert_eq!(reloaded_v1.expiration(), 999_999);
        assert!(reloaded_v1.reencoded);
        assert_eq!(reloaded_v1.memory_estimate(), expected_est);

        // Describe works cleanly on LargeV2 records.
        let (_, desc) = crate::describe::describe(&decoded_v2).unwrap();
        assert!(desc.contains("AMQPLargeMessage"));
        assert!(desc.contains("durable=true"));
        assert!(desc.contains("messageID=555"));
    }
}
