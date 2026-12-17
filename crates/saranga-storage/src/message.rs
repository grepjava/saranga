//! Message records: `ADD_MESSAGE_PROTOCOL` (any protocol, led by a
//! persister ID: `MessagePersister`, `CoreMessagePersister`, the AMQP
//! persisters) and `ADD_LARGE_MESSAGE` (`LargeMessagePersister`).
//!
//! AMQP messages keep their AMQP encoding opaque; only the persister's own
//! header fields are parsed, so the record re-encodes exactly.

use saranga_buffer::{DecodeError, Reader, Result, SimpleString, TypedProperties, Writer};
use saranga_message::CoreMessage;

use crate::codec::RecordCodec;
use crate::ids::persister;

/// A Core message as `CoreMessagePersister` stores it: persister ID 1, the
/// message ID, the address, then `CoreMessage.persist`: the size of the
/// message buffer and the buffer (end-of-body position, body, headers and
/// properties).
///
/// The message ID and address in front override the ones inside the
/// buffer when Artemis reloads the message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoreMessageRecord {
    pub message_id: i64,
    pub address: Option<SimpleString>,
    pub message: CoreMessage,
    /// Bytes inside the message buffer after the properties. Artemis never
    /// writes any; kept so that any buffer re-encodes exactly.
    pub extra: Vec<u8>,
}

impl CoreMessageRecord {
    /// Wraps a message to persist, as `CoreMessagePersister.encode` does.
    pub fn new(message: CoreMessage) -> Self {
        Self {
            message_id: message.message_id,
            address: message.address.clone(),
            message,
            extra: Vec::new(),
        }
    }

    /// `CoreMessage.getPersistSize() - 4`: the size of the message buffer
    /// (`getEncodeSize()`, printed as the message's `size`).
    pub fn buffer_size(&self) -> usize {
        let mut w = Writer::new();
        self.message.encode(&mut w);
        w.len() + self.extra.len()
    }

    /// The message as Artemis sees it after `CoreMessagePersister.decode`:
    /// the record's message ID and address replace the buffer's.
    pub fn to_message(&self) -> CoreMessage {
        let mut m = self.message.clone();
        m.message_id = self.message_id;
        m.address = self.address.clone();
        m
    }

    /// Reads after the persister ID byte.
    fn read_body(r: &mut Reader<'_>) -> Result<Self> {
        let message_id = r.i64()?;
        let address = r.nullable_simple_string()?;
        let size = r.len("message buffer")?;
        let buf = r.bytes(size)?;
        let mut inner = Reader::new(buf);
        let message = CoreMessage::decode(&mut inner)?;
        Ok(Self {
            message_id,
            address,
            message,
            extra: inner.rest().to_vec(),
        })
    }

    fn write_body(&self, w: &mut Writer) {
        let mut buf = Writer::new();
        self.message.encode(&mut buf);
        buf.bytes(&self.extra);
        w.i64(self.message_id)
            .nullable_simple_string(self.address.as_ref())
            .byte_array(buf.as_slice());
    }
}

/// `AMQPMessageMetadataPersister` map keys (`AbstractMapPersister`).
pub mod amqp_metadata_key {
    pub const MESSAGE_ID: i16 = 1;
    pub const MESSAGE_FORMAT: i16 = 2;
    pub const EXPIRATION: i16 = 3;
    pub const MEMORY_ESTIMATE: i16 = 4;
    pub const PRIORITY: i16 = 5;
    pub const ADDRESS: i16 = 6;
    pub const IS_DURABLE: i16 = 7;
    pub const EXTRA_PROPERTIES: i16 = 8;
    /// Used on large messages (`AMQPLargeMessagePersisterV2`) only.
    pub const IS_REENCODED: i16 = 9;
}

/// `AMQPMessageMetadataPersister.MAX_ELEMENTS`.
const AMQP_METADATA_MAX_ELEMENTS: usize = 100;
/// `AbstractMapPersister.headerSize()`: i32 record size + u16 entry count.
const AMQP_METADATA_HEADER_SIZE: usize = 6;
/// `AbstractMapPersister.Datatypes`.
mod map_type {
    pub const BOOLEAN: u8 = 0;
    pub const STRING: u8 = 1;
    pub const INTEGER: u8 = 2;
    pub const LONG: u8 = 3;
    pub const BYTE: u8 = 4;
    pub const BYTE_ARRAY: u8 = 5;
}

/// Decoded state of `AMQPMessageMetadataPersister` (`AMQPMetadataDecodingState`).
struct AmqpMetadata {
    message_id: i64,
    message_format: i64,
    expiration: i64,
    memory_estimate: i32,
    priority: i8,
    address: Option<SimpleString>,
    durable: bool,
    extra_properties: Option<TypedProperties>,
    reencoded: bool,
}

impl AmqpMetadata {
    /// `AMQPMessageMetadataPersister.getEncodeSize`.
    fn encode_size(
        is_large: bool,
        address: Option<&SimpleString>,
        extra_properties: Option<&TypedProperties>,
    ) -> usize {
        // Header (6) + 3 longs (3 * 11) + 1 int (7) + 1 byte (4) + 1 bool (4) = 54.
        let mut size =
            AMQP_METADATA_HEADER_SIZE + (2 + 1 + 8) * 3 + (2 + 1 + 4) + (2 + 1 + 1) + (2 + 1 + 1);
        if let Some(addr) = address {
            size += 2 + 1 + 4 + addr.as_bytes().len();
        }
        if is_large {
            size += 2 + 1 + 1;
        }
        if let Some(extra) = extra_properties {
            size += 2 + 1 + 4 + extra.encode_size();
        }
        size
    }

    fn entry_count(
        is_large: bool,
        address: Option<&SimpleString>,
        extra_properties: Option<&TypedProperties>,
    ) -> u16 {
        let mut count: u16 = 6;
        if address.is_some() {
            count += 1;
        }
        if is_large {
            count += 1;
        }
        if extra_properties.is_some() {
            count += 1;
        }
        count
    }

    /// `AMQPMessageMetadataPersister.encode`.
    fn write(&self, is_large: bool, w: &mut Writer) {
        let start = w.len();
        let record_size = Self::encode_size(
            is_large,
            self.address.as_ref(),
            self.extra_properties.as_ref(),
        );
        let entries = Self::entry_count(
            is_large,
            self.address.as_ref(),
            self.extra_properties.as_ref(),
        );
        w.i32(record_size as i32).u16(entries);
        w.i16(amqp_metadata_key::MESSAGE_ID)
            .u8(map_type::LONG)
            .i64(self.message_id);
        w.i16(amqp_metadata_key::MESSAGE_FORMAT)
            .u8(map_type::LONG)
            .i64(self.message_format);
        w.i16(amqp_metadata_key::EXPIRATION)
            .u8(map_type::LONG)
            .i64(self.expiration);
        w.i16(amqp_metadata_key::MEMORY_ESTIMATE)
            .u8(map_type::INTEGER)
            .i32(self.memory_estimate);
        w.i16(amqp_metadata_key::PRIORITY)
            .u8(map_type::BYTE)
            .i8(self.priority);
        if let Some(addr) = &self.address {
            w.i16(amqp_metadata_key::ADDRESS)
                .u8(map_type::BYTE_ARRAY)
                .byte_array(addr.as_bytes());
        }
        w.i16(amqp_metadata_key::IS_DURABLE)
            .u8(map_type::BOOLEAN)
            .bool(self.durable);
        if let Some(extra) = &self.extra_properties {
            let mut buf = Writer::with_capacity(extra.encode_size());
            extra.encode(&mut buf);
            w.i16(amqp_metadata_key::EXTRA_PROPERTIES)
                .u8(map_type::BYTE_ARRAY)
                .byte_array(buf.as_slice());
        }
        if is_large {
            w.i16(amqp_metadata_key::IS_REENCODED)
                .u8(map_type::BOOLEAN)
                .bool(self.reencoded);
        }
        debug_assert_eq!(w.len(), start + record_size);
    }

    /// `AMQPMessageMetadataPersister.decode` (`AbstractMapPersister.decode`).
    fn read(r: &mut Reader<'_>) -> Result<Self> {
        let size = r.i32()?;
        if size < AMQP_METADATA_HEADER_SIZE as i32 {
            return Err(DecodeError::Invalid(format!("Invalid record size {size}")));
        }
        let size = size as usize;
        if size - 4 > r.remaining() {
            return Err(DecodeError::Invalid(format!(
                "Invalid record size {size} exceeds available buffer bytes: {}",
                r.remaining()
            )));
        }
        let body = r.bytes(size - 4)?;
        let mut sub = Reader::new(body);
        let entries = sub.u16()? as usize;
        if entries > AMQP_METADATA_MAX_ELEMENTS {
            return Err(DecodeError::Invalid(format!(
                "Invalid entries size {entries} beyond max allowed elements of {AMQP_METADATA_MAX_ELEMENTS}"
            )));
        }
        let mut out = Self {
            message_id: 0,
            message_format: 0,
            expiration: 0,
            memory_estimate: 0,
            priority: 0,
            address: None,
            durable: false,
            extra_properties: None,
            reencoded: false,
        };
        for _ in 0..entries {
            let key = sub.i16()?;
            match sub.u8()? {
                map_type::BOOLEAN => {
                    let v = sub.bool()?;
                    match key {
                        amqp_metadata_key::IS_DURABLE => out.durable = v,
                        amqp_metadata_key::IS_REENCODED => out.reencoded = v,
                        _ => {}
                    }
                }
                map_type::STRING => {
                    let _ = sub.string()?;
                }
                map_type::INTEGER => {
                    let v = sub.i32()?;
                    if key == amqp_metadata_key::MEMORY_ESTIMATE {
                        out.memory_estimate = v;
                    }
                }
                map_type::LONG => {
                    let v = sub.i64()?;
                    match key {
                        amqp_metadata_key::MESSAGE_ID => out.message_id = v,
                        amqp_metadata_key::MESSAGE_FORMAT => out.message_format = v,
                        amqp_metadata_key::EXPIRATION => out.expiration = v,
                        _ => {}
                    }
                }
                map_type::BYTE => {
                    let v = sub.i8()?;
                    if key == amqp_metadata_key::PRIORITY {
                        out.priority = v;
                    }
                }
                map_type::BYTE_ARRAY => {
                    let len = sub.i32()?;
                    let len = usize::try_from(len).map_err(|_| {
                        DecodeError::Invalid(format!("Negative byte array size: {len}"))
                    })?;
                    let slice = sub.bytes(len)?;
                    match key {
                        amqp_metadata_key::ADDRESS => {
                            out.address = Some(SimpleString::from_bytes(slice.to_vec()));
                        }
                        amqp_metadata_key::EXTRA_PROPERTIES => {
                            let mut pr = Reader::new(slice);
                            out.extra_properties = Some(TypedProperties::decode(&mut pr)?);
                        }
                        _ => {}
                    }
                }
                t => {
                    return Err(DecodeError::Invalid(format!("Unknown datatype id: {t}")));
                }
            }
        }
        if !sub.is_empty() {
            let consumed = size - sub.remaining();
            return Err(DecodeError::Invalid(format!(
                "Buffer position mismatch after decode: consumed {consumed} bytes, expected {size}"
            )));
        }
        Ok(out)
    }
}

/// An AMQP message (`AMQPMessagePersister`, `AMQPMessagePersisterV2`,
/// `AMQPMessagePersisterV3` or `AMQPMessagePersisterV4`). The AMQP encoding
/// itself is opaque.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AmqpMessageRecord {
    /// [`persister::AMQP_MESSAGE`], [`persister::AMQP_MESSAGE_V2`],
    /// [`persister::AMQP_MESSAGE_V3`] or [`persister::AMQP_MESSAGE_V4`].
    pub persister_id: u8,
    pub message_id: i64,
    /// The AMQP message format (`message-format` of the transfer).
    pub message_format: i64,
    pub address: Option<SimpleString>,
    /// The AMQP-encoded message (`AMQPStandardMessage.persist`).
    pub data: Vec<u8>,
    /// V2, V3 and V4: the broker-side extra properties; `None` is written as
    /// a size of 0 in V2/V3 and omitted from the metadata map in V4.
    pub extra_properties: Option<TypedProperties>,
    /// V3 and V4: the expiration time.
    pub expiration: Option<i64>,
    /// V4: persisted durability flag; `None` for V1/V2/V3.
    pub durable: Option<bool>,
    /// V4: persisted memory estimate; `None` for V1/V2/V3.
    pub memory_estimate: Option<i32>,
    /// V4: persisted message priority; `None` for V1/V2/V3.
    pub priority: Option<i8>,
}

impl AmqpMessageRecord {
    fn read_body(persister_id: u8, r: &mut Reader<'_>) -> Result<Self> {
        if persister_id == persister::AMQP_MESSAGE_V4 {
            let meta = AmqpMetadata::read(r)?;
            let data = r.byte_array()?;
            return Ok(Self {
                persister_id,
                message_id: meta.message_id,
                message_format: meta.message_format,
                address: meta.address,
                data,
                extra_properties: meta.extra_properties,
                expiration: Some(meta.expiration),
                durable: Some(meta.durable),
                memory_estimate: Some(meta.memory_estimate),
                priority: Some(meta.priority),
            });
        }
        let message_id = r.i64()?;
        let message_format = r.i64()?;
        let address = r.nullable_simple_string()?;
        let data = r.byte_array()?;
        let mut extra_properties = None;
        let mut expiration = None;
        if persister_id >= persister::AMQP_MESSAGE_V2 {
            extra_properties = read_sized_properties(r)?;
        }
        if persister_id == persister::AMQP_MESSAGE_V3 {
            expiration = Some(r.i64()?);
        }
        Ok(Self {
            persister_id,
            message_id,
            message_format,
            address,
            data,
            extra_properties,
            expiration,
            durable: None,
            memory_estimate: None,
            priority: None,
        })
    }

    fn write_body(&self, w: &mut Writer) {
        if self.persister_id == persister::AMQP_MESSAGE_V4 {
            let meta = AmqpMetadata {
                message_id: self.message_id,
                message_format: self.message_format,
                expiration: self.expiration.unwrap_or(0),
                memory_estimate: self.memory_estimate.unwrap_or(0),
                priority: self.priority.unwrap_or(4),
                address: self.address.clone(),
                durable: self.durable.unwrap_or(true),
                extra_properties: self.extra_properties.clone(),
                reencoded: false,
            };
            meta.write(false, w);
            w.byte_array(&self.data);
            return;
        }
        w.i64(self.message_id)
            .i64(self.message_format)
            .nullable_simple_string(self.address.as_ref())
            .byte_array(&self.data);
        if self.persister_id >= persister::AMQP_MESSAGE_V2 {
            write_sized_properties(w, self.extra_properties.as_ref());
        }
        // Only V3 has the field, so only V3 writes it.
        if self.persister_id == persister::AMQP_MESSAGE_V3 {
            w.i64(self.expiration.unwrap_or(0));
        }
    }

    fn body_encode_size(&self) -> usize {
        if self.persister_id == persister::AMQP_MESSAGE_V4 {
            return AmqpMetadata::encode_size(
                false,
                self.address.as_ref(),
                self.extra_properties.as_ref(),
            ) + 4
                + self.data.len();
        }
        let mut size =
            8 + 8 + nullable_simple_string_size(self.address.as_ref()) + 4 + self.data.len();
        if self.persister_id >= persister::AMQP_MESSAGE_V2 {
            size += sized_properties_encode_size(self.extra_properties.as_ref());
        }
        if self.persister_id == persister::AMQP_MESSAGE_V3 {
            size += 8;
        }
        size
    }
}

/// An AMQP large message's header (`AMQPLargeMessagePersister` or
/// `AMQPLargeMessagePersisterV2`). The body lives in the large-messages
/// directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AmqpLargeMessageRecord {
    /// [`persister::AMQP_LARGE_MESSAGE`] (V1) or
    /// [`persister::AMQP_LARGE_MESSAGE_V2`] (V2).
    pub persister_id: u8,
    pub message_id: i64,
    pub durable: bool,
    pub message_format: i64,
    pub address: Option<SimpleString>,
    pub extra_properties: Option<TypedProperties>,
    /// V1: the saved AMQP encoding of the header sections, then the expiration
    /// and the re-encoded flag when present.
    /// V2: only the saved AMQP encoding (`AMQPLargeMessage.saveEncoding`), as
    /// expiration and re-encoded are stored in the metadata map.
    pub saved_encoding: Vec<u8>,
    /// V2: expiration time from the metadata map (`None` for V1).
    pub expiration: Option<i64>,
    /// V2: memory estimate from the metadata map (`None` for V1).
    pub memory_estimate: Option<i32>,
    /// V2: priority from the metadata map (`None` for V1).
    pub priority: Option<i8>,
    /// V2: re-encoded flag from the metadata map (`None` for V1).
    pub reencoded: Option<bool>,
}

impl AmqpLargeMessageRecord {
    fn read_body(persister_id: u8, r: &mut Reader<'_>) -> Result<Self> {
        if persister_id == persister::AMQP_LARGE_MESSAGE_V2 {
            let meta = AmqpMetadata::read(r)?;
            let saved_encoding = saranga_message::read_amqp_saved_encoding(r)?.to_vec();
            return Ok(Self {
                persister_id,
                message_id: meta.message_id,
                durable: meta.durable,
                message_format: meta.message_format,
                address: meta.address,
                extra_properties: meta.extra_properties,
                saved_encoding,
                expiration: Some(meta.expiration),
                memory_estimate: Some(meta.memory_estimate),
                priority: Some(meta.priority),
                reencoded: Some(meta.reencoded),
            });
        }
        Ok(Self {
            persister_id,
            message_id: r.i64()?,
            durable: r.bool()?,
            message_format: r.i64()?,
            address: r.nullable_simple_string()?,
            extra_properties: read_sized_properties(r)?,
            saved_encoding: read_saved_encoding(r)?,
            expiration: None,
            memory_estimate: None,
            priority: None,
            reencoded: None,
        })
    }

    fn write_body(&self, w: &mut Writer) {
        if self.persister_id == persister::AMQP_LARGE_MESSAGE_V2 {
            let meta = AmqpMetadata {
                message_id: self.message_id,
                message_format: self.message_format,
                expiration: self.expiration.unwrap_or(0),
                memory_estimate: self.memory_estimate.unwrap_or(0),
                priority: self.priority.unwrap_or(4),
                address: self.address.clone(),
                durable: self.durable,
                extra_properties: self.extra_properties.clone(),
                reencoded: self.reencoded.unwrap_or(false),
            };
            meta.write(true, w);
            w.bytes(&self.saved_encoding);
            return;
        }
        w.i64(self.message_id)
            .bool(self.durable)
            .i64(self.message_format)
            .nullable_simple_string(self.address.as_ref());
        write_sized_properties(w, self.extra_properties.as_ref());
        w.bytes(&self.saved_encoding);
    }

    fn body_encode_size(&self) -> usize {
        if self.persister_id == persister::AMQP_LARGE_MESSAGE_V2 {
            return AmqpMetadata::encode_size(
                true,
                self.address.as_ref(),
                self.extra_properties.as_ref(),
            ) + self.saved_encoding.len();
        }
        8 + 1
            + 8
            + nullable_simple_string_size(self.address.as_ref())
            + sized_properties_encode_size(self.extra_properties.as_ref())
            + self.saved_encoding.len()
    }
}

fn nullable_simple_string_size(s: Option<&SimpleString>) -> usize {
    match s {
        None => 1,
        Some(s) => 1 + 4 + s.as_bytes().len(),
    }
}

fn sized_properties_encode_size(props: Option<&TypedProperties>) -> usize {
    match props {
        None => 4,
        Some(p) => 4 + p.encode_size(),
    }
}

/// `readSavedEncoding`, then the expiration when 8 bytes are left and the
/// re-encoded flag when one is (`AMQPLargeMessagePersister.decode`), kept as
/// they were written. Only what is the record's is read: in a page the
/// message's queue IDs follow it.
fn read_saved_encoding(r: &mut Reader<'_>) -> Result<Vec<u8>> {
    let start = r.rest();
    let before = r.remaining();
    saranga_message::read_amqp_saved_encoding(r)?;
    if r.remaining() >= 8 {
        r.i64()?;
    }
    if r.remaining() > 0 {
        r.bool()?;
    }
    Ok(start[..before - r.remaining()].to_vec())
}

/// An i32 size, then (when not 0) `TypedProperties` of that size.
fn read_sized_properties(r: &mut Reader<'_>) -> Result<Option<TypedProperties>> {
    let size = r.i32()?;
    if size == 0 {
        return Ok(None);
    }
    let mismatch = || {
        DecodeError::Invalid(format!(
            "extra properties size {size} does not match their encoding"
        ))
    };
    // Read within the size given, never into what follows.
    let len = usize::try_from(size).map_err(|_| mismatch())?;
    let mut within = Reader::new(r.bytes(len)?);
    let props = TypedProperties::decode(&mut within)?;
    if !within.is_empty() {
        return Err(mismatch());
    }
    Ok(Some(props))
}

fn write_sized_properties(w: &mut Writer, props: Option<&TypedProperties>) {
    match props {
        None => {
            w.i32(0);
        }
        Some(p) => {
            let mut buf = Writer::new();
            p.encode(&mut buf);
            w.byte_array(buf.as_slice());
        }
    }
}

/// `ADD_MESSAGE_PROTOCOL`: `MessagePersister` reads the persister ID byte and
/// hands the rest to that persister.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PersistedMessage {
    Core(CoreMessageRecord),
    Amqp(AmqpMessageRecord),
    AmqpLarge(AmqpLargeMessageRecord),
}

impl PersistedMessage {
    pub fn persister_id(&self) -> u8 {
        match self {
            Self::Core(_) => persister::CORE_MESSAGE,
            Self::Amqp(m) => m.persister_id,
            Self::AmqpLarge(m) => m.persister_id,
        }
    }

    pub fn message_id(&self) -> i64 {
        match self {
            Self::Core(m) => m.message_id,
            Self::Amqp(m) => m.message_id,
            Self::AmqpLarge(m) => m.message_id,
        }
    }

    pub fn is_large(&self) -> bool {
        matches!(self, Self::AmqpLarge(_))
    }

    /// Whether the message is durable, where its record says.
    pub fn is_durable(&self) -> bool {
        match self {
            Self::Core(m) => m.message.durable,
            Self::Amqp(m) => m.durable.unwrap_or(true),
            Self::AmqpLarge(m) => m.durable,
        }
    }

    /// Exact byte length written by [`RecordCodec::encode`].
    pub fn encode_size(&self) -> usize {
        1 + match self {
            Self::Core(m) => {
                8 + nullable_simple_string_size(m.address.as_ref()) + 4 + m.buffer_size()
            }
            Self::Amqp(m) => m.body_encode_size(),
            Self::AmqpLarge(m) => m.body_encode_size(),
        }
    }
}

impl RecordCodec for PersistedMessage {
    fn read(r: &mut Reader<'_>) -> Result<Self> {
        match r.u8()? {
            persister::CORE_MESSAGE => CoreMessageRecord::read_body(r).map(Self::Core),
            id @ (persister::AMQP_MESSAGE
            | persister::AMQP_MESSAGE_V2
            | persister::AMQP_MESSAGE_V3
            | persister::AMQP_MESSAGE_V4) => AmqpMessageRecord::read_body(id, r).map(Self::Amqp),
            id @ (persister::AMQP_LARGE_MESSAGE | persister::AMQP_LARGE_MESSAGE_V2) => {
                AmqpLargeMessageRecord::read_body(id, r).map(Self::AmqpLarge)
            }
            id => Err(DecodeError::Invalid(format!(
                "couldn't find factory for type={id}"
            ))),
        }
    }

    fn write(&self, w: &mut Writer) {
        w.u8(self.persister_id());
        match self {
            Self::Core(m) => m.write_body(w),
            Self::Amqp(m) => m.write_body(w),
            Self::AmqpLarge(m) => m.write_body(w),
        }
    }
}

/// `ADD_LARGE_MESSAGE`: a Core large message's headers and properties
/// (`CoreMessage.encodeHeadersAndProperties`). There is no persister ID
/// byte. The body is the `<id>.msg` file in the large-messages directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LargeMessageRecord {
    /// The message; its body is always empty.
    pub message: CoreMessage,
}

impl RecordCodec for LargeMessageRecord {
    fn read(r: &mut Reader<'_>) -> Result<Self> {
        Ok(Self {
            message: CoreMessage::decode_headers_and_properties(r)?,
        })
    }
    fn write(&self, w: &mut Writer) {
        self.message.encode_headers_and_properties(w);
    }
}

#[cfg(test)]
mod tests {
    use saranga_buffer::PropertyValue;

    use super::*;

    fn core_message() -> CoreMessage {
        let mut m = CoreMessage {
            message_id: 7,
            address: Some("q".into()),
            user_id: Some([1; 16]),
            message_type: saranga_message::message_type::TEXT,
            durable: true,
            timestamp: 1_000,
            priority: 4,
            body: vec![1, 0, 0, 0, 2, 0x61, 0].into(),
            ..Default::default()
        };
        m.properties.insert("k".into(), PropertyValue::Int(1));
        m
    }

    fn amqp(persister_id: u8, expiration: Option<i64>) -> AmqpMessageRecord {
        AmqpMessageRecord {
            persister_id,
            message_id: 1,
            message_format: 0,
            address: None,
            data: vec![0x00, 0x53, 0x77, 0x40],
            extra_properties: None,
            expiration,
            durable: None,
            memory_estimate: None,
            priority: None,
        }
    }

    /// The expiration is V3's field: written by V3 only, always.
    #[test]
    fn only_v3_writes_the_expiration() {
        let v3 = PersistedMessage::Amqp(amqp(persister::AMQP_MESSAGE_V3, None));
        let back = PersistedMessage::decode(&v3.encode()).unwrap();
        let PersistedMessage::Amqp(a) = back else {
            unreachable!()
        };
        assert_eq!(a.expiration, Some(0));
        let v2 = PersistedMessage::Amqp(amqp(persister::AMQP_MESSAGE_V2, Some(5)));
        let PersistedMessage::Amqp(a) = PersistedMessage::decode(&v2.encode()).unwrap() else {
            unreachable!()
        };
        assert_eq!(a.expiration, None);
    }

    /// Extra properties are read within their size, not into the expiration
    /// that follows them.
    #[test]
    fn extra_properties_are_read_within_their_size() {
        let mut props = TypedProperties::default();
        props.insert("k".into(), PropertyValue::Int(1));
        let mut rec = amqp(persister::AMQP_MESSAGE_V3, Some(9));
        rec.extra_properties = Some(props);
        let mut bytes = PersistedMessage::Amqp(rec.clone()).encode();
        assert_eq!(
            PersistedMessage::decode(&bytes).unwrap(),
            PersistedMessage::Amqp(rec)
        );
        // The size field sits right before the properties: one too small.
        let at = bytes.len() - 8 - (props_len(&bytes) as usize) - 4;
        let size = i32::from_be_bytes(bytes[at..at + 4].try_into().unwrap());
        bytes[at..at + 4].copy_from_slice(&(size - 1).to_be_bytes());
        assert!(PersistedMessage::decode(&bytes).is_err());
        bytes[at..at + 4].copy_from_slice(&(-1i32).to_be_bytes());
        assert!(PersistedMessage::decode(&bytes).is_err());
    }

    fn props_len(_bytes: &[u8]) -> i32 {
        let mut props = TypedProperties::default();
        props.insert("k".into(), PropertyValue::Int(1));
        let mut w = Writer::new();
        props.encode(&mut w);
        w.as_slice().len() as i32
    }

    #[test]
    fn core_record_layout() {
        let rec = PersistedMessage::Core(CoreMessageRecord::new(core_message()));
        let bytes = rec.encode();
        assert_eq!(bytes[0], persister::CORE_MESSAGE);
        assert_eq!(&bytes[1..9], &7i64.to_be_bytes());
        assert_eq!(PersistedMessage::decode(&bytes).unwrap(), rec);
        let PersistedMessage::Core(c) = &rec else {
            unreachable!()
        };
        // id, address, size, buffer.
        assert_eq!(bytes.len(), 1 + 8 + 1 + 4 + 2 + 4 + c.buffer_size());
    }

    #[test]
    fn outer_id_and_address_win() {
        let mut c = CoreMessageRecord::new(core_message());
        c.message_id = 99;
        c.address = None;
        let m = c.to_message();
        assert_eq!(m.message_id, 99);
        assert_eq!(m.address, None);
    }

    #[test]
    fn amqp_persister_versions() {
        let mut extra = TypedProperties::new();
        extra.insert("x-opt".into(), PropertyValue::Long(5));
        for (id, props, exp) in [
            (persister::AMQP_MESSAGE, None, None),
            (persister::AMQP_MESSAGE_V2, Some(extra.clone()), None),
            (persister::AMQP_MESSAGE_V2, None, None),
            (persister::AMQP_MESSAGE_V3, Some(extra.clone()), Some(1234)),
        ] {
            let rec = PersistedMessage::Amqp(AmqpMessageRecord {
                persister_id: id,
                message_id: 3,
                message_format: 0,
                address: Some("a".into()),
                data: vec![0, 0x53, 0x70],
                extra_properties: props,
                expiration: exp,
                durable: None,
                memory_estimate: None,
                priority: None,
            });
            let encoded = rec.encode();
            assert_eq!(rec.encode_size(), encoded.len());
            assert_eq!(PersistedMessage::decode(&encoded).unwrap(), rec);
        }
        let large = PersistedMessage::AmqpLarge(AmqpLargeMessageRecord {
            persister_id: persister::AMQP_LARGE_MESSAGE,
            message_id: 1,
            durable: true,
            message_format: 0,
            address: None,
            extra_properties: Some(extra),
            // `saveEncoding`: 2, 3, 1 and 2 ints, each followed by a value
            // (null here), then the expiration and the re-encoded flag.
            saved_encoding: [2, 3, 1, 2]
                .into_iter()
                .flat_map(|ints| {
                    let mut part = vec![0u8; 4 * ints];
                    part.push(0x40);
                    part
                })
                .chain(5i64.to_be_bytes())
                .chain([1])
                .collect(),
            expiration: None,
            memory_estimate: None,
            priority: None,
            reencoded: None,
        });
        let encoded = large.encode();
        assert_eq!(large.encode_size(), encoded.len());
        assert_eq!(PersistedMessage::decode(&encoded).unwrap(), large);
        assert!(PersistedMessage::decode(&[9, 0]).is_err());
    }

    #[test]
    fn amqp_v4_roundtrip_and_metadata() {
        let mut extra = TypedProperties::new();
        extra.insert("x-opt".into(), PropertyValue::Long(5));

        for (address, props, durable) in [
            (
                Some(SimpleString::from("amqp.queue")),
                Some(extra.clone()),
                true,
            ),
            (None, None, false),
            (Some(SimpleString::from("addr")), None, false),
            (None, Some(extra), true),
        ] {
            let rec = PersistedMessage::Amqp(AmqpMessageRecord {
                persister_id: persister::AMQP_MESSAGE_V4,
                message_id: 42,
                message_format: 1,
                address,
                data: vec![0x00, 0x53, 0x77, 0x40],
                extra_properties: props,
                expiration: Some(9_999),
                durable: Some(durable),
                memory_estimate: Some(512),
                priority: Some(7),
            });
            assert_eq!(rec.persister_id(), persister::AMQP_MESSAGE_V4);
            assert_eq!(rec.is_durable(), durable);
            let encoded = rec.encode();
            assert_eq!(encoded[0], persister::AMQP_MESSAGE_V4);
            assert_eq!(rec.encode_size(), encoded.len());
            assert_eq!(PersistedMessage::decode(&encoded).unwrap(), rec);
        }
    }

    #[test]
    fn amqp_large_v2_roundtrip_and_metadata() {
        let mut extra = TypedProperties::new();
        extra.insert("x-opt".into(), PropertyValue::String("v".into()));
        let saved_encoding: Vec<u8> = [2, 3, 1, 2]
            .into_iter()
            .flat_map(|ints| {
                let mut part = vec![0u8; 4 * ints];
                part.push(0x40);
                part
            })
            .collect();

        for (address, props, durable, reencoded) in [
            (Some(SimpleString::from("large.q")), Some(extra), true, true),
            (None, None, false, false),
        ] {
            let rec = PersistedMessage::AmqpLarge(AmqpLargeMessageRecord {
                persister_id: persister::AMQP_LARGE_MESSAGE_V2,
                message_id: 99,
                durable,
                message_format: 0,
                address,
                extra_properties: props,
                saved_encoding: saved_encoding.clone(),
                expiration: Some(123_456),
                memory_estimate: Some(2048),
                priority: Some(4),
                reencoded: Some(reencoded),
            });
            assert_eq!(rec.persister_id(), persister::AMQP_LARGE_MESSAGE_V2);
            assert_eq!(rec.is_durable(), durable);
            assert!(rec.is_large());
            let encoded = rec.encode();
            assert_eq!(encoded[0], persister::AMQP_LARGE_MESSAGE_V2);
            assert_eq!(rec.encode_size(), encoded.len());
            assert_eq!(PersistedMessage::decode(&encoded).unwrap(), rec);
        }
    }

    #[test]
    fn amqp_v4_ignores_unknown_metadata_keys() {
        let mut w = Writer::new();
        w.u8(persister::AMQP_MESSAGE_V4);
        let map_start = w.len();
        w.i32(0).u16(8);
        w.i16(amqp_metadata_key::MESSAGE_ID)
            .u8(map_type::LONG)
            .i64(7);
        w.i16(amqp_metadata_key::MESSAGE_FORMAT)
            .u8(map_type::LONG)
            .i64(0);
        w.i16(amqp_metadata_key::EXPIRATION)
            .u8(map_type::LONG)
            .i64(0);
        w.i16(amqp_metadata_key::MEMORY_ESTIMATE)
            .u8(map_type::INTEGER)
            .i32(128);
        w.i16(amqp_metadata_key::PRIORITY).u8(map_type::BYTE).i8(4);
        w.i16(amqp_metadata_key::IS_DURABLE)
            .u8(map_type::BOOLEAN)
            .bool(false);
        // Forward-compatible future keys of different types.
        w.i16(99).u8(map_type::STRING).string(&"future".into());
        w.i16(100).u8(map_type::BYTE_ARRAY).byte_array(&[1, 2, 3]);
        let map_size = (w.len() - map_start) as i32;
        w.set_i32(map_start, map_size);
        w.byte_array(&[0x00, 0x53, 0x77, 0x40]);

        let decoded = PersistedMessage::decode(w.as_slice()).unwrap();
        assert!(!decoded.is_durable());
        let PersistedMessage::Amqp(a) = decoded else {
            unreachable!()
        };
        assert_eq!(a.persister_id, persister::AMQP_MESSAGE_V4);
        assert_eq!(a.message_id, 7);
        assert_eq!(a.memory_estimate, Some(128));
        assert_eq!(a.priority, Some(4));
        assert_eq!(a.durable, Some(false));
    }

    #[test]
    fn large_message_record() {
        let mut m = core_message();
        m.body.clear();
        let rec = LargeMessageRecord { message: m };
        assert_eq!(LargeMessageRecord::decode(&rec.encode()).unwrap(), rec);
    }
}
