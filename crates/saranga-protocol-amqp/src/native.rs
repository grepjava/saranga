//! AMQP messages in the broker ([`NativeMessage`]): what the broker reads
//! from them, how filters see them, and how the broker's changes reach
//! their encoding.

use std::any::Any;
use std::sync::Arc;

use saranga_buffer::{PropertyValue, SimpleString};
use saranga_message::CoreMessage;
use saranga_server::message::{NativeDecoder, NativeMessage, now_millis};
use saranga_storage::message::PersistedMessage;

use crate::convert;
use crate::message::{ADDRESS_PROPERTY, AmqpMessage};
use crate::types::Value;

const HDR_ROUTING_TYPE: &str = "_AMQ_ROUTING_TYPE";
const HDR_GROUP_ID: &str = "_AMQ_GROUP_ID";
const HDR_GROUP_SEQUENCE: &str = "_AMQ_GROUP_SEQUENCE";
const HDR_SCHEDULED_DELIVERY_TIME: &str = "_AMQ_SCHED_DELIVERY";
const HDR_VALIDATED_USER: &str = "_AMQ_VALIDATED_USER";
const JMSX_USER_ID: &str = "JMSXUserID";
const HDR_INGRESS_TIMESTAMP: &str = "_AMQ_INGRESS_TIMESTAMP";
const HDR_ROUTE_TO_IDS: &str = "_AMQ_ROUTE_TO";
const ORIG_PREFIX: &str = "_AMQ_ORIG_";
const MIRROR_INTERNAL_ID: &str = saranga_server::mirror::INTERNAL_ID;
const MIRROR_BROKER_ID: &str = saranga_server::mirror::BROKER_ID;

/// The keys the view gives every message, made once and shared.
static KEYS: std::sync::LazyLock<[SimpleString; 4]> = std::sync::LazyLock::new(|| {
    [
        HDR_ROUTING_TYPE,
        HDR_GROUP_ID,
        HDR_GROUP_SEQUENCE,
        HDR_SCHEDULED_DELIVERY_TIME,
    ]
    .map(SimpleString::from)
});

/// An AMQP message held by the broker.
#[derive(Debug, Clone)]
pub struct AmqpNative {
    pub message: AmqpMessage,
    /// `getScheduledDeliveryTime`, fixed when first read as in Artemis.
    scheduled: i64,
}

impl AmqpNative {
    pub fn new(message: AmqpMessage) -> Self {
        let scheduled = message.scheduled_delivery_time(now_millis());
        Self { message, scheduled }
    }

    pub fn arc(message: AmqpMessage) -> Arc<dyn NativeMessage> {
        Arc::new(Self::new(message))
    }
}

/// The decoder `saranga run` registers for the AMQP persisters.
pub fn decoder() -> Arc<NativeDecoder> {
    Arc::new(
        |record: &PersistedMessage, data: Option<Vec<u8>>| match record {
            PersistedMessage::Amqp(r) => Some(
                AmqpMessage::from_record(r, now_millis())
                    .map(AmqpNative::arc)
                    .map_err(|e| format!("AMQP message {}: {e}", r.message_id)),
            ),
            PersistedMessage::AmqpLarge(r) => Some(
                AmqpMessage::from_large_record(r, data.unwrap_or_default(), now_millis())
                    .map(AmqpNative::arc)
                    .map_err(|e| format!("AMQP large message {}: {e}", r.message_id)),
            ),
            PersistedMessage::Core(_) => None,
        },
    )
}

/// An application property as the broker reads it
/// (`getApplicationObjectProperty`: unsigned numbers as `long`, binary as
/// bytes).
fn view_property(v: &Value) -> Option<PropertyValue> {
    Some(match v {
        Value::Null => PropertyValue::Null,
        Value::Boolean(b) => PropertyValue::Bool(*b),
        Value::Byte(b) => PropertyValue::Byte(*b),
        Value::Short(s) => PropertyValue::Short(*s),
        Value::Int(i) => PropertyValue::Int(*i),
        Value::Long(l) => PropertyValue::Long(*l),
        Value::Float(f) => PropertyValue::Float(*f),
        Value::Double(d) => PropertyValue::Double(*d),
        Value::Char(c) => PropertyValue::Char(*c as u16),
        Value::String(s) => PropertyValue::String(SimpleString::from(s.as_str())),
        Value::Symbol(s) => PropertyValue::String(SimpleString::from(s.as_str())),
        Value::Binary(b) => PropertyValue::Bytes(b.clone()),
        Value::Ubyte(_) | Value::Ushort(_) | Value::Uint(_) | Value::Ulong(_) => {
            PropertyValue::Long(v.as_i64()?)
        }
        _ => return None,
    })
}

/// A value as a filter reads it.
fn filter_value(v: &Value) -> Option<saranga_filter::Value> {
    use saranga_filter::Value as F;
    Some(match v {
        Value::Boolean(b) => F::Bool(*b),
        Value::Byte(b) => F::Byte(*b),
        Value::Short(s) => F::Short(*s),
        Value::Int(i) => F::Int(*i),
        Value::Long(l) => F::Long(*l),
        Value::Float(f) => F::Float(*f),
        Value::Double(d) => F::Double(*d),
        Value::Char(c) => F::Char(*c as u16),
        Value::String(s) => F::String(s.clone()),
        Value::Symbol(s) => F::String(s.0.clone()),
        Value::Binary(b) => F::Bytes(b.clone()),
        Value::Ubyte(_) | Value::Ushort(_) | Value::Uint(_) | Value::Ulong(_) => {
            F::Long(v.as_i64()?)
        }
        Value::Timestamp(t) => F::Long(*t),
        _ => return None,
    })
}

/// An AMQP value from a Core property, for an application property the
/// broker puts.
fn amqp_value(v: &PropertyValue) -> Value {
    crate::message::property_to_value(v)
}

/// `Object.toString` of an AMQP message ID, as `getUserID().toString()`.
fn id_text(v: &Value) -> Option<String> {
    Some(match v {
        Value::String(s) => s.clone(),
        Value::Uuid(u) => saranga_storage::java::uuid(u),
        Value::Ulong(u) => u.to_string(),
        Value::Binary(b) => {
            // Binary.toString: printable ASCII as is, the rest escaped.
            let mut s = String::from("\"");
            for &c in b {
                if (32..127).contains(&c) && c != b'\\' {
                    s.push(c as char);
                } else {
                    s.push_str(&format!("\\x{c:02x}"));
                }
            }
            s.push('"');
            s
        }
        _ => return None,
    })
}

impl NativeMessage for AmqpNative {
    fn view(&self) -> CoreMessage {
        let m = &self.message;
        let mut core = CoreMessage {
            message_id: m.message_id(),
            address: m.address(),
            durable: m.is_durable(),
            priority: m.priority(),
            expiration: m.expiration(),
            timestamp: m.timestamp(),
            ..Default::default()
        };
        let application_properties = m.application_properties();
        let (group_id, group_sequence) = m.group();
        let routing_type = m.routing_type();
        // Room for each at once: a queued message holds its view's
        // properties, and growing them one by one would leave spare room.
        let room = application_properties.len()
            + m.extra_properties().map_or(0, |e| e.iter().count())
            + usize::from(routing_type.is_some())
            + usize::from(group_id.is_some())
            + usize::from(group_sequence.is_some())
            + usize::from(self.scheduled > 0);
        let props = &mut core.properties;
        props.reserve_exact(room);
        for (k, v) in application_properties {
            if let Some(p) = view_property(&v) {
                props.insert(SimpleString::from(k.as_str()), p);
            }
        }
        if let Some(extra) = m.extra_properties() {
            for (k, v) in extra.iter() {
                if !k.eq_str(ADDRESS_PROPERTY) {
                    props.insert(k.clone(), v.clone());
                }
            }
        }
        if let Some(t) = routing_type {
            props.insert(KEYS[0].clone(), PropertyValue::Byte(t));
        }
        if let Some(g) = group_id {
            props.insert(
                KEYS[1].clone(),
                PropertyValue::String(SimpleString::from(g)),
            );
        }
        if let Some(s) = group_sequence {
            props.insert(KEYS[2].clone(), PropertyValue::Int(s as i32));
        }
        if self.scheduled > 0 {
            props.insert(KEYS[3].clone(), PropertyValue::Long(self.scheduled));
        }
        props.unreserve();
        core
    }

    fn to_core(&self) -> CoreMessage {
        let now = now_millis();
        if self.message.is_large()
            && let Ok(standard) = self.message.standard_copy(now)
        {
            return convert::to_core(&standard, now);
        }
        convert::to_core(&self.message, now)
    }

    fn persisted(&self) -> PersistedMessage {
        self.message.persisted()
    }

    fn persisted_for_wire(&self, embed_wire_version: u8) -> PersistedMessage {
        self.message.persisted_for_wire(embed_wire_version)
    }

    fn encode_size(&self) -> usize {
        self.message.encode_size()
    }

    fn memory_estimate(&self) -> i64 {
        self.message.memory_estimate()
    }

    /// `FilterImpl` over an `AMQPMessage`: the `AMQ` header fields, `m.`
    /// for message annotations, then `getObjectPropertyForFilter`.
    fn filter_value(&self, id: &str) -> Option<saranga_filter::Value> {
        use saranga_filter::Value as F;
        let m = &self.message;
        if id.starts_with("AMQ") {
            let header = match id {
                "AMQUserID" => {
                    let props = m.properties();
                    let text = match props.as_deref().and_then(|p| p.message_id.as_ref()) {
                        Some(v) => id_text(v),
                        None => m
                            .application_property("NATIVE_MESSAGE_ID")
                            .and_then(|v| v.as_str().map(str::to_owned)),
                    };
                    text.map(|t| {
                        F::String(if t.starts_with("ID:") {
                            t
                        } else {
                            format!("ID:{t}")
                        })
                    })
                }
                "AMQPriority" => Some(F::Int(i32::from(m.priority()))),
                "AMQTimestamp" => Some(F::Long(m.timestamp())),
                "AMQDurable" => Some(F::String(
                    if m.is_durable() {
                        "DURABLE"
                    } else {
                        "NON_DURABLE"
                    }
                    .into(),
                )),
                "AMQExpiration" => Some(F::Long(m.expiration())),
                "AMQSize" => Some(F::Int(m.encode_size() as i32)),
                "AMQAddress" => m.address().map(|a| F::String(a.to_string_lossy())),
                "AMQGroupID" => m
                    .properties()
                    .and_then(|p| p.group_id.clone())
                    .map(F::String),
                _ => None,
            };
            if header.is_some() {
                return header;
            }
        }
        if let Some(name) = id.strip_prefix("m.") {
            return m.annotation_lookup(name).as_ref().and_then(filter_value);
        }
        let props = m.properties();
        let props = props.as_deref();
        let value = match id {
            "JMSType" => props.and_then(|p| p.subject.clone()).map(F::String),
            "__AMQ_CID" => m.connection_id().map(|c| F::String(c.to_owned())),
            "JMSXGroupID" => props.and_then(|p| p.group_id.clone()).map(F::String),
            "JMSXGroupSeq" => Some(F::Int(
                props.and_then(|p| p.group_sequence).unwrap_or(0) as i32
            )),
            "JMSXUserID" => props
                .and_then(|p| p.user_id.as_ref())
                .map(|u| F::String(String::from_utf8_lossy(u).into_owned())),
            "JMSCorrelationID" => {
                props
                    .and_then(|p| p.correlation_id.as_ref())
                    .and_then(|c| match c {
                        Value::Binary(b) => Some(F::Bytes(b.clone())),
                        Value::String(s) => Some(F::String(s.clone())),
                        other => convert::to_message_id_string(other).map(F::String),
                    })
            }
            _ => m.application_property(id).as_ref().and_then(filter_value),
        };
        value.or_else(|| {
            m.extra_properties()?
                .get(&SimpleString::from(id))
                .and_then(saranga_filter::Value::from_property)
        })
    }

    /// Replays the broker's changes as Artemis makes them through the
    /// `Message` API: `copy`, `setAddress`, `referenceOriginalMessage`,
    /// `setExpiration`, `setRoutingType`, `setBrokerProperty`, property
    /// puts, then `reencode` (which the send path never calls for a mere
    /// change of address or routing type).
    fn updated(&self, before: &CoreMessage, after: &CoreMessage) -> Arc<dyn NativeMessage> {
        let now = now_millis();
        // A message without an ID is getting one (`setMessageID`); one
        // whose ID changes is a copy (`copy(newID)`).
        let mut m = if before.message_id == 0 {
            let mut m = self.message.clone();
            m.set_message_id(after.message_id);
            m
        } else if after.message_id != before.message_id {
            self.message.copy(after.message_id, now)
        } else {
            self.message.clone()
        };
        let get = |c: &CoreMessage, k: &SimpleString| c.properties.get(k).cloned();
        let changed = |k: &SimpleString| get(before, k) != get(after, k);
        let mut reencode = false;
        if after.address != before.address
            && let Some(a) = &after.address
        {
            m.set_address(a.clone());
        }
        // referenceOriginalMessage: the original's names, then no expiry.
        let mut referenced = false;
        for (k, v) in after.properties.entries() {
            if k.starts_with_str(ORIG_PREFIX) && changed(k) {
                m.set_broker_property(&k.to_string_lossy(), v.clone());
                referenced = true;
            }
        }
        if referenced {
            m.set_expiration(0);
            reencode = true;
        }
        if after.expiration != before.expiration || (referenced && after.expiration != 0) {
            m.set_expiration(after.expiration);
            reencode = true;
        }
        // A copy gets its routing type set whenever it has one (a divert's
        // or a move's), even one equal to what the original's annotations
        // give.
        let rt = SimpleString::from(HDR_ROUTING_TYPE);
        let copied = before.message_id != 0 && after.message_id != before.message_id;
        if changed(&rt) || (copied && get(after, &rt).is_some()) {
            m.set_routing_type(match get(after, &rt) {
                Some(PropertyValue::Byte(b)) => Some(b),
                _ => None,
            });
        }
        if after.durable != before.durable {
            m.set_durable(after.durable);
            reencode = true;
        }
        if after.priority != before.priority {
            m.set_priority(after.priority);
            reencode = true;
        }
        for (k, v) in after.properties.entries() {
            let key = k.to_string_lossy();
            if !changed(k) || key.starts_with(ORIG_PREFIX) {
                continue;
            }
            match key.as_str() {
                HDR_ROUTING_TYPE | HDR_GROUP_ID | HDR_GROUP_SEQUENCE => {}
                // `populate-validated-user`: the user the session
                // authenticated is the message's `user-id`, which is what a
                // Core or JMS consumer reads as `_AMQ_VALIDATED_USER` and
                // `JMSXUserID`, in place of any the properties gave.
                HDR_VALIDATED_USER => {
                    if let PropertyValue::String(user) = v {
                        m.set_user_id(user.to_string_lossy().into_bytes());
                        m.remove_property(JMSX_USER_ID);
                        m.remove_property(HDR_VALIDATED_USER);
                        m.set_extra_property(HDR_VALIDATED_USER, v.clone());
                        reencode = true;
                    }
                }
                HDR_SCHEDULED_DELIVERY_TIME => {
                    if let PropertyValue::Long(t) = v {
                        m.set_scheduled_delivery_time(*t);
                        reencode = true;
                    }
                }
                HDR_INGRESS_TIMESTAMP => {
                    if let PropertyValue::Long(t) = v {
                        m.set_annotation(crate::message::annotation::INGRESS_TIME, Value::Long(*t));
                        reencode = true;
                    }
                }
                // RemoteQueueBindingImpl and ClusterConnectionBridge.
                k if k.starts_with(HDR_ROUTE_TO_IDS) => {
                    m.set_extra_property(k, v.clone());
                }
                k if k.starts_with("_AMQ_") => {
                    m.set_broker_property(k, v.clone());
                    reencode = true;
                }
                // A mirror's (`setBrokerProperty`), kept with the message
                // but not in its encoding.
                MIRROR_INTERNAL_ID | MIRROR_BROKER_ID => {
                    m.set_broker_property(&key, v.clone());
                }
                k => {
                    m.put_property(k, amqp_value(v));
                    reencode = true;
                }
            }
        }
        for (k, _) in before.properties.entries() {
            if after.properties.get(k).is_some() {
                continue;
            }
            let key = k.to_string_lossy();
            match key.as_str() {
                HDR_ROUTING_TYPE
                | HDR_GROUP_ID
                | HDR_GROUP_SEQUENCE
                | HDR_SCHEDULED_DELIVERY_TIME => {}
                // The user the client gave, dropped by `populate-validated-user`
                // when no user was validated: its `user-id` and the
                // properties a consumer would read it from go.
                HDR_VALIDATED_USER => {
                    m.clear_user_id();
                    m.remove_property(JMSX_USER_ID);
                    m.remove_property(HDR_VALIDATED_USER);
                    m.remove_extra_property(HDR_VALIDATED_USER);
                    reencode = true;
                }
                k if k.starts_with(HDR_ROUTE_TO_IDS) => {
                    m.remove_extra_property(k);
                }
                k if k.starts_with("_AMQ_") => {
                    if m.remove_annotation(&crate::message::to_annotation_name(k))
                        .is_some()
                    {
                        reencode = true;
                    }
                    m.remove_extra_property(k);
                }
                k => {
                    m.remove_property(k);
                    reencode = true;
                }
            }
        }
        if reencode {
            m.reencode(now);
        }
        AmqpNative::arc(m)
    }

    /// `AMQPStandardMessage.getStringBody`: an `amqp-value` body holding a
    /// string.
    fn string_body(&self) -> Option<String> {
        match self.message.body() {
            Some((crate::messaging::section::AMQP_VALUE, crate::types::Value::String(s))) => {
                Some(s)
            }
            _ => None,
        }
    }

    fn holds_large_body(&self, body: &saranga_server::large::LargeBody) -> bool {
        let size = body.size();
        let wanted = self.message.large_file_prefix(size);
        let prefix = body
            .reader()
            .and_then(|mut r| r.read_chunk(wanted))
            .unwrap_or_default();
        prefix.len() == wanted && self.message.file_starts_as_recorded(&prefix, size)
    }

    fn reconstitute(&self, body: Vec<u8>) -> Arc<dyn NativeMessage> {
        // `AMQPLargeMessage.toMessage`: the headers kept in memory and the
        // body read from the file, rebuilt into the whole encoding the
        // message's own record describes.
        let now = now_millis();
        match AmqpMessage::from_large_record(&self.message.large_record(), body, now) {
            Ok(m) => AmqpNative::arc(m),
            Err(e) => {
                tracing::warn!(
                    "Error on reconstituting large message {}: {e}",
                    self.message.message_id()
                );
                AmqpNative::arc(self.message.clone())
            }
        }
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `AMQPStandardMessage.getStringBody`: only an `amqp-value` string is
    /// text, for an `XPATH` selector.
    #[test]
    fn the_string_body_is_an_amqp_value_string() {
        let section = |code: u8, value: &[u8]| {
            let mut s = vec![0x00, 0x53, code];
            s.extend_from_slice(value);
            s
        };
        let text = b"<root><order/></root>";
        let mut string = vec![0xa1, text.len() as u8];
        string.extend_from_slice(text);
        let value = AmqpNative::arc(AmqpMessage::new(0, section(0x77, &string), 0).unwrap());
        assert_eq!(
            value.string_body().as_deref(),
            Some("<root><order/></root>")
        );
        let mut binary = vec![0xa0, text.len() as u8];
        binary.extend_from_slice(text);
        let data = AmqpNative::arc(AmqpMessage::new(0, section(0x75, &binary), 0).unwrap());
        assert_eq!(data.string_body(), None);
    }

    #[test]
    fn persisted_for_wire_switches_between_v1_and_v2() {
        use saranga_storage::ids::persister;

        let mut raw = Vec::new();
        crate::message::encode_section(
            crate::messaging::section::AMQP_VALUE,
            Value::string("hi"),
            &mut raw,
        );
        let mut msg = AmqpMessage::new(0, raw, 0).unwrap();
        msg.set_message_id(10);
        let native = AmqpNative::new(msg);
        assert_eq!(
            native.persisted_for_wire(1).persister_id(),
            persister::AMQP_MESSAGE_V3
        );
        assert_eq!(
            native.persisted_for_wire(2).persister_id(),
            persister::AMQP_MESSAGE_V4
        );
    }

    #[test]
    fn redistribution_delivery_count_added_and_removed_cleanly() {
        use saranga_server::message::{HDR_REDISTRIBUTION_DELIVERY_COUNT, make_copy};

        let mut raw = Vec::new();
        crate::message::encode_section(
            crate::messaging::section::AMQP_VALUE,
            Value::string("redist"),
            &mut raw,
        );
        let mut msg = AmqpMessage::new(0, raw, 0).unwrap();
        msg.set_message_id(1);
        msg.set_address("q".into());
        let native = AmqpNative::new(msg);

        // Add `_AMQ_REDISTRIBUTION_DELIVERY_COUNT`: sets both extra_properties and annotation.
        let before = native.view();
        let mut after = before.clone();
        after.properties.insert(
            HDR_REDISTRIBUTION_DELIVERY_COUNT.into(),
            PropertyValue::Int(3),
        );
        let with_count = native.updated(&before, &after);
        let amqp_with = with_count
            .as_any()
            .downcast_ref::<AmqpNative>()
            .expect("AmqpNative");
        assert_eq!(
            amqp_with
                .message
                .extra_properties()
                .and_then(|e| e.get(&SimpleString::from(HDR_REDISTRIBUTION_DELIVERY_COUNT))),
            Some(&PropertyValue::Int(3))
        );
        assert_eq!(
            amqp_with
                .message
                .annotation("x-opt-REDISTRIBUTION-DELIVERY-COUNT"),
            Some(Value::Int(3))
        );

        // Removing via `make_copy` strips both extra property and annotation.
        let before_copy = with_count.view();
        let after_copy = make_copy(&before_copy, 2, "DLA", "q", false, true, 100);
        let copied = with_count.updated(&before_copy, &after_copy);
        let amqp_copied = copied
            .as_any()
            .downcast_ref::<AmqpNative>()
            .expect("AmqpNative");
        assert_eq!(
            amqp_copied
                .message
                .extra_properties()
                .and_then(|e| e.get(&SimpleString::from(HDR_REDISTRIBUTION_DELIVERY_COUNT))),
            None
        );
        assert_eq!(
            amqp_copied
                .message
                .annotation("x-opt-REDISTRIBUTION-DELIVERY-COUNT"),
            None
        );
    }
}
