//! An MQTT connection: `MQTTProtocolHandler`, `MQTTConnectionManager`,
//! `MQTTSession`, `MQTTPublishManager`, `MQTTSubscriptionManager`,
//! `MQTTRetainMessageManager` and `MQTTSessionCallback`.
//!
//! One task reads and handles packets in order. Everything sent goes
//! through one ordered queue whose entries wait for the journal writes
//! before them (`runAfterStorageOperations`); the queues delivering to the
//! client's subscriptions add to it too.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use saranga_buffer::{PropertyValue, Reader, SimpleString};
use saranga_core_protocol::ErrorType;
use saranga_message::{CoreMessage, message_type};
use saranga_security::Authenticated;
use saranga_server::interceptor::Log;
use saranga_server::message::{ServerMessage, now_millis};
use saranga_server::postoffice::{QueueSpec, RoutingTypes};
use saranga_server::protocol::{Connection as Accepted, DirectOut, Writability, Written};
use saranga_server::queue::{AckResult, DeliverySink, Queue, WeakQueue};
use saranga_server::session::{
    AckPending, ClientConnection, Completion, ServerSession, SessionOptions, Transport,
};
use saranga_server::transaction::TxRef;
use saranga_server::wildcard::WildcardConfig;
use saranga_server::{Broker, BrokerError, RoutingType};
use tokio::io::{AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};

use crate::Settings;
use crate::codec::{self, Packet, Properties, Publish, Subscription, Value, Version, prop};
use crate::state::{
    self, ConnectedClient, Control, CoreDeliveryInfo, CorrelationKey, SessionState, StateManager,
    StateRef, SubscriptionItem, TopicSubscription, WillStatus, lock,
};
use crate::util::{self, reason};

static NEXT_CONNECTION: AtomicU64 = AtomicU64::new(1);

/// What goes to the client, in order.
enum Out {
    /// Bytes to write once these journal writes are done; with no bytes,
    /// only the queue updates waiting on the writes.
    Send {
        wait: Completion,
        bytes: Option<Vec<u8>>,
    },
    /// Everything before is written: close.
    Close,
}

/// The ordered output, shared with the delivering queues.
pub struct Outbound {
    tx: mpsc::UnboundedSender<Out>,
    direct: DirectOut,
    /// What the writer has yet to write: deliveries wait past its
    /// high-water mark.
    writability: Arc<Writability>,
    /// For the outgoing interceptors.
    broker: Arc<Broker>,
    client: Arc<ClientConnection>,
    /// The version the client connected with (`Version::level`), 0 until
    /// a CONNECT names one.
    level: AtomicU8,
}

impl Outbound {
    fn new(
        tx: mpsc::UnboundedSender<Out>,
        direct: DirectOut,
        writability: Arc<Writability>,
        broker: Arc<Broker>,
        client: Arc<ClientConnection>,
    ) -> Self {
        Self {
            tx,
            direct,
            writability,
            broker,
            client,
            level: AtomicU8::new(0),
        }
    }

    fn set_version(&self, version: Version) {
        self.level.store(version.level(), Ordering::Relaxed);
    }

    fn version(&self) -> Version {
        match self.level.load(Ordering::Relaxed) {
            3 => Version::V3_1,
            5 => Version::V5,
            _ => Version::V3_1_1,
        }
    }

    /// `sendToClient`'s outgoing interceptors: the packets decoded for
    /// them and written again only where one was changed; `None` once one
    /// is refused, which is then not sent.
    fn intercept(&self, bytes: Vec<u8>) -> Option<Vec<u8>> {
        let interceptors = self.broker.interceptors();
        if !interceptors.intercepts_outgoing::<Packet>() {
            return Some(bytes);
        }
        let version = self.version();
        let mut decoder = codec::Decoder::for_version(version);
        let mut rest = bytes.clone();
        let mut out = Vec::with_capacity(bytes.len());
        while !rest.is_empty() {
            let before = rest.len();
            let Some(Ok(packet)) = decoder.decode(&mut rest) else {
                // Not a packet this side decodes: as it is.
                out.extend_from_slice(&bytes[bytes.len() - before..]);
                break;
            };
            let mut intercepted = packet.clone();
            if let Some(by) =
                interceptors.invoke_outgoing(&mut intercepted, &self.client, Log::Server)
            {
                tracing::debug!(
                    "Interceptor {by} rejected MQTT control packet: {}",
                    packet.name()
                );
                return None;
            }
            if intercepted == packet {
                out.extend_from_slice(&bytes[bytes.len() - before..bytes.len() - rest.len()]);
            } else {
                out.extend(intercepted.encode(version)?);
            }
        }
        Some(out)
    }

    fn send(&self, wait: Completion, bytes: Option<Vec<u8>>) {
        let bytes = bytes.and_then(|b| self.intercept(b));
        let tx = &self.tx;
        match bytes {
            // Ready now: to the socket while the writer has nothing left
            // to write, rather than waking it on another thread.
            Some(bytes) if wait.is_empty() => {
                self.direct.write(bytes, |bytes| {
                    self.writability.queued(bytes.len());
                    tx.send(Out::Send {
                        wait: Completion::default(),
                        bytes: Some(bytes),
                    })
                    .is_ok()
                });
            }
            bytes => {
                self.writability.queued(bytes.as_ref().map_or(0, Vec::len));
                self.direct
                    .queue(|| tx.send(Out::Send { wait, bytes }).is_ok());
            }
        }
    }

    fn close(&self) {
        let tx = &self.tx;
        self.direct.queue(|| tx.send(Out::Close).is_ok());
    }
}

async fn write_loop<W: AsyncWrite + Unpin>(
    mut wr: W,
    mut rx: mpsc::UnboundedReceiver<Out>,
    written: Written,
    writability: Arc<Writability>,
) {
    let mut buf: Vec<u8> = Vec::with_capacity(64 * 1024);
    // How many of the items taken are in `buf`, to count off once written.
    let mut held = 0;
    let mut broken = false;
    while let Some(out) = rx.recv().await {
        let close = match out {
            Out::Send { wait, bytes } => {
                // What is ready goes out before waiting for the journal, so
                // packets already written are not held behind a later sync.
                let mut done = std::pin::pin!(wait.wait());
                let result = match saranga_server::session::poll_once(done.as_mut()).await {
                    Some(r) => r,
                    None => {
                        if !broken && !buf.is_empty() {
                            broken = wr.write_all(&buf).await.is_err() || wr.flush().await.is_err();
                        }
                        writability.written(buf.len());
                        buf.clear();
                        written.done(std::mem::take(&mut held));
                        done.await
                    }
                };
                match result {
                    Ok(()) => {
                        if let Some(b) = bytes {
                            buf.extend_from_slice(&b);
                        }
                    }
                    Err(e) => {
                        writability.written(bytes.as_ref().map_or(0, Vec::len));
                        tracing::error!(
                            "AMQ834016: Storage operation failed. Error code: 0; message: {e}"
                        )
                    }
                }
                held += 1;
                false
            }
            Out::Close => true,
        };
        if close || rx.is_empty() || buf.len() > 256 * 1024 {
            if !broken && !buf.is_empty() {
                broken = wr.write_all(&buf).await.is_err() || wr.flush().await.is_err();
            }
            writability.written(buf.len());
            buf.clear();
            written.done(std::mem::take(&mut held));
        }
        if close {
            break;
        }
    }
    let _ = wr.shutdown().await;
}

/// What the delivering queues ask of the connection's task.
enum Event {
    /// A QoS 0 delivery went out: acknowledge it (`individualAcknowledge`).
    Ack { consumer: i64, message: i64 },
    /// The queue answered a QoS 0 delivery's acknowledgement.
    AckedAlone {
        pending: AckPending,
        result: AckResult,
    },
    /// The queue answered a QoS 1 or 2 acknowledgement made in `tx`
    /// ([`Core::acknowledge_delivery`]).
    Acked {
        packet_id: i32,
        needs_pubrel: bool,
        consumer: i64,
        tx: TxRef,
        pending: AckPending,
        result: AckResult,
    },
    /// A delivery for a subscription that is gone goes back
    /// (`individualCancel`).
    Cancel { consumer: i64, message: i64 },
    /// A QoS 1 or 2 delivery too large for the client is acknowledged as
    /// if sent ([MQTT-3.1.2-25]).
    Discard { packet_id: i32 },
    /// The broker disconnected a consumer (`MQTTSessionCallback.disconnect`):
    /// it goes (`removeItself`).
    Disconnect { consumer: i64 },
    /// Management closed the session (`closeSessionWithID`).
    CloseSession { name: String },
    /// A delivery passed over packet IDs a correlation alone held: check
    /// them ([`Core::reclaim`]).
    Reclaim,
    /// Deliveries that found no packet ID free go again
    /// ([`Core::retry_stalled`]).
    RetryStalled,
}

/// A packet handler's failure.
enum Failure {
    /// `DisconnectException`: an MQTT 5 client is told why.
    Disconnect(u8),
    /// Anything else: logged, and the connection fails.
    Error(String),
}

impl From<BrokerError> for Failure {
    fn from(e: BrokerError) -> Self {
        Self::Error(e.message)
    }
}

type Handled = Result<(), Failure>;

/// The lock a publish holds while it replaces a topic's retained message,
/// one of a fixed set chosen by the topic, for every MQTT acceptor.
/// Artemis has none, and there concurrent publishes can leave a topic more
/// than one retained message.
fn retain_lock(topic: &str) -> Arc<tokio::sync::Mutex<()>> {
    use std::hash::{Hash, Hasher};
    static LOCKS: std::sync::LazyLock<Vec<Arc<tokio::sync::Mutex<()>>>> =
        std::sync::LazyLock::new(|| (0..64).map(|_| Arc::default()).collect());
    let mut h = std::collections::hash_map::DefaultHasher::new();
    topic.hash(&mut h);
    LOCKS[(h.finish() % LOCKS.len() as u64) as usize].clone()
}

fn is_security(e: &BrokerError) -> bool {
    e.kind == ErrorType::SecurityException
}

/// The start of the message of the error raised when a subscription's core
/// queue name is already bound to a different address (the `<client>.<address>`
/// naming is ambiguous when either half contains the delimiter). Used to turn
/// that collision into a per-subscription SUBACK failure.
const QUEUE_ADDRESS_COLLISION: &str = "core queue already bound to a different address";

fn queue_address_collision(queue: &str, have: &str, want: &str) -> BrokerError {
    BrokerError::illegal_state(format!(
        "{QUEUE_ADDRESS_COLLISION}: {queue} is bound to {have}, not {want}"
    ))
}

fn is_queue_address_collision(e: &BrokerError) -> bool {
    e.kind == ErrorType::IllegalState && e.message.starts_with(QUEUE_ADDRESS_COLLISION)
}

/// What a client's subscriptions deliver through, shared by its sinks.
pub struct Shared {
    out: Arc<Outbound>,
    events: mpsc::UnboundedSender<Event>,
    state: StateRef,
    manager: Arc<StateManager>,
    version: Version,
    client_id: String,
    wildcard: WildcardConfig,
    /// QoS by consumer (`consumerQoSLevels`).
    consumer_qos: Mutex<HashMap<i64, i32>>,
    /// The client's Receive Maximum, or -1.
    receive_maximum: i32,
    default_max_in_flight: i32,
    /// The session stopped: deliveries in flight are dropped.
    closed: AtomicBool,
    /// Acknowledgements sent to their queue whose answer (`Event::Acked`,
    /// which commits their transaction) is still to be handled.
    acks_waiting: AtomicUsize,
}

/// `MQTTSessionCallback` for one consumer.
struct MqttSink {
    shared: Arc<Shared>,
    consumer_id: i64,
    /// The subscription queue's name, used as the correlation key component.
    queue_name: SimpleString,
    /// The subscription's queue, prompted once the connection drains.
    queue: OnceLock<WeakQueue>,
}

impl DeliverySink for MqttSink {
    fn deliver(
        &self,
        _consumer_id: i64,
        message: &Arc<ServerMessage>,
        _delivery_count: i32,
    ) -> i64 {
        if self.shared.closed.load(Ordering::SeqCst) {
            return 0;
        }
        if let Err(e) = publish_to_client(
            &self.shared,
            message.delivery_core(),
            self.consumer_id,
            &self.queue_name,
        ) {
            tracing::warn!(
                "AMQ832000: Unable to send message to MQTT client {}: {}: {e}",
                self.shared.client_id,
                message.message_id()
            );
        }
        1
    }

    fn deliver_large(&self, _: i64, _: &ServerMessage, _: i64, _: i32) -> i64 {
        0
    }

    fn deliver_continuation(&self, _: i64, _: Vec<u8>, _: bool) -> i64 {
        0
    }

    fn chunk_size(&self) -> usize {
        usize::MAX
    }

    fn supports_large(&self) -> bool {
        false
    }

    fn disconnect(&self, consumer_id: i64, _reason: &str) {
        let _ = self.shared.events.send(Event::Disconnect {
            consumer: consumer_id,
        });
    }

    /// `hasCredits`: no more QoS 1 and 2 PUBLISH than the client's Receive
    /// Maximum may be in flight unacknowledged ([MQTT-3.3.4-9]). The quota
    /// bounds QoS 1 and 2 whatever their persistence: a non-durable Core
    /// message delivered at QoS 1 counts the same as a durable one. (Artemis
    /// gates on `ref.isDurable()`, so a non-durable QoS 1/2 message slips past
    /// its Receive Maximum.)
    ///
    /// Admitting a QoS 1 or 2 message reserves its slot in the same locked
    /// step, so two subscription queues of one connection cannot both pass the
    /// check and send past the Receive Maximum. The caller delivers every
    /// admitted message (an expired one is dropped before this check), so a
    /// reservation is never left unspent.
    fn has_credits(&self, message: &ServerMessage) -> bool {
        let s = &self.shared;
        // `MQTTSessionCallback.isWritable`, before any slot is reserved.
        if let Some(q) = self.queue.get()
            && !s.out.writability.is_writable(q)
        {
            return false;
        }
        let max = if s.receive_maximum > 0 {
            s.receive_maximum
        } else {
            s.default_max_in_flight
        };
        if max <= 0 {
            return true;
        }
        // QoS 0 carries no packet ID and never counts against the quota.
        let qos = decide_qos(s, message.delivery_core(), self.consumer_id);
        if qos < 1 {
            return true;
        }
        let mut st = lock(&s.state);
        if st.send_quota >= max {
            return false;
        }
        st.send_quota += 1;
        st.reserved
            .insert((self.consumer_id, message.delivery_core().message_id), qos);
        true
    }
}

/// `decideQoS`: the lower of the subscription's and the message's; -1
/// when the subscription is gone. A message's level outside 0 to 2 (any
/// producer can set the property) is taken as the nearest one, so that it
/// is never mistaken for a subscription gone.
fn decide_qos(shared: &Shared, message: &CoreMessage, consumer: i64) -> i32 {
    let Some(sub) = lock(&shared.consumer_qos).get(&consumer).copied() else {
        return -1;
    };
    let qos = match message.properties.get_str(util::MQTT_QOS_LEVEL_KEY) {
        Some(v) => int_value(v).unwrap_or(2).clamp(0, 2),
        None => 2,
    };
    sub.min(qos)
}

fn int_value(v: &PropertyValue) -> Option<i32> {
    match v {
        PropertyValue::Int(i) => Some(*i),
        PropertyValue::Byte(b) => Some(i32::from(*b)),
        PropertyValue::Short(s) => Some(i32::from(*s)),
        PropertyValue::Long(l) => Some(*l as i32),
        PropertyValue::String(s) => s.to_string_lossy().trim().parse().ok(),
        _ => None,
    }
}

fn bool_value(v: Option<&PropertyValue>) -> bool {
    match v {
        Some(PropertyValue::Bool(b)) => *b,
        Some(PropertyValue::String(s)) => s.to_string_lossy().eq_ignore_ascii_case("true"),
        _ => false,
    }
}

fn string_value(v: &PropertyValue) -> Option<String> {
    match v {
        PropertyValue::Null => None,
        PropertyValue::String(s) => Some(saranga_storage::java::simple_string(s)),
        other => Some(format!("{other:?}")),
    }
}

/// The QoS a delivery goes out at: the one its Receive Maximum slot was
/// reserved for (Artemis decides it once, with `incrementSendQuota`, in
/// `publishToClient`). If the subscription has gone since, the slot is
/// freed and the message goes back (-1). A QoS 1 or 2 delivery that found
/// no reservation (the subscription's QoS was raised after admission)
/// takes its slot now, so the quota its acknowledgement gives back was
/// counted.
fn delivery_qos(shared: &Shared, message: &CoreMessage, consumer: i64) -> i32 {
    let now = decide_qos(shared, message, consumer);
    let max = max_in_flight(shared);
    let mut st = lock(&shared.state);
    match st.reserved.remove(&(consumer, message.message_id)) {
        Some(qos) if now >= 0 => qos,
        Some(_) => {
            st.send_quota -= 1;
            -1
        }
        None => {
            if now >= 1 && max > 0 {
                st.send_quota += 1;
            }
            now
        }
    }
}

/// The client's Receive Maximum, else the default: QoS 1 and 2 deliveries
/// in flight count against it when it is positive.
fn max_in_flight(shared: &Shared) -> i32 {
    if shared.receive_maximum > 0 {
        shared.receive_maximum
    } else {
        shared.default_max_in_flight
    }
}

/// Asks the connection, once at a time, to check the packet IDs a new
/// delivery passed over because a correlation alone held them.
fn ask_reclaim(shared: &Shared, s: &mut crate::state::SessionState) {
    if !s.reclaim.is_empty() && !s.reclaim_asked {
        s.reclaim_asked = true;
        let _ = shared.events.send(Event::Reclaim);
    }
}

/// `MQTTPublishManager.publishToClient`.
fn publish_to_client(
    shared: &Shared,
    message: &CoreMessage,
    consumer: i64,
    queue_name: &SimpleString,
) -> Result<(), String> {
    let qos = delivery_qos(shared, message, consumer);
    match qos {
        0 => {
            // [MQTT-2.2.1-2] and [MQTT-3.3.1-2]: no packet ID, no DUP.
            if publish(shared, 0, message, false, 0, consumer)? {
                let _ = shared.events.send(Event::Ack {
                    consumer,
                    message: message.message_id,
                });
            }
            Ok(())
        }
        1 | 2 => {
            let broker = shared.manager.broker().ok_or("broker stopped")?;
            let key = CorrelationKey {
                message_id: message.message_id,
                queue_name: queue_name.clone(),
            };
            let correlations = &shared.manager.correlations;
            let mut pending = None;
            let (packet_id, redelivery) = {
                let mut s = lock(&shared.state);
                // A redelivery after a reconnect or restart reuses a packet ID
                // already recorded for this message whose exchange is not
                // currently in flight, so each of a message's overlapping
                // subscriptions keeps its own identity across the reconnect.
                let reuse = correlations
                    .packet_ids(&shared.client_id, &key)
                    .into_iter()
                    .find(|id| !s.core_delivery_info_exists(*id));
                let chosen = match reuse {
                    Some(id) => (id, true),
                    None => {
                        let generated = s.generate_packet_id(
                            &broker,
                            correlations,
                            &shared.manager.internal_prefix,
                        );
                        ask_reclaim(shared, &mut s);
                        let id = match generated {
                            Ok(id) => id,
                            Err(e) => {
                                // No ID free (AMQ850001): the delivery waits
                                // for the check, its quota slot given back
                                // (Artemis counts it only once an ID is had).
                                if max_in_flight(shared) > 0 {
                                    s.send_quota -= 1;
                                }
                                s.stalled.push((consumer, message.message_id));
                                return Err(e);
                            }
                        };
                        pending = correlations.put(&broker, &shared.client_id, key.clone(), id);
                        (id, false)
                    }
                };
                s.put_core_delivery_info(
                    chosen.0,
                    CoreDeliveryInfo {
                        consumer_id: consumer,
                        key,
                    },
                );
                // The send quota was reserved atomically in `has_credits`.
                chosen
            };
            let mut wait = Completion::default();
            if let Some(p) = pending {
                wait.push(p);
            }
            publish_after(shared, wait, packet_id, message, redelivery, qos, consumer)?;
            Ok(())
        }
        _ => {
            // The client went and its subscription's QoS with it.
            let _ = shared.events.send(Event::Cancel {
                consumer,
                message: message.message_id,
            });
            Ok(())
        }
    }
}

fn publish(
    shared: &Shared,
    packet_id: i32,
    message: &CoreMessage,
    redelivery: bool,
    qos: i32,
    consumer: i64,
) -> Result<bool, String> {
    publish_after(
        shared,
        Completion::default(),
        packet_id,
        message,
        redelivery,
        qos,
        consumer,
    )
}

/// `publishToClient(packetId, message, redelivery, qos)`: false when a
/// QoS 1 or 2 message was too large to send.
fn publish_after(
    shared: &Shared,
    wait: Completion,
    packet_id: i32,
    message: &CoreMessage,
    redelivery: bool,
    qos: i32,
    consumer: i64,
) -> Result<bool, String> {
    let address = message
        .address
        .as_ref()
        .map(saranga_storage::java::simple_string)
        .unwrap_or_default();
    let mut topic = util::mqtt_topic(&address, &shared.wildcard);
    let payload = match message.message_type {
        message_type::TEXT => {
            let mut r = Reader::new(&message.body);
            // A null text body is a valid Core/JMS representation (a JMS
            // TextMessage with no text, or a management import without a
            // `text` member); carry it as an empty MQTT payload rather than
            // failing the publish and stranding the reserved Receive Maximum
            // slot. (Artemis passes the null to `ByteBufUtil.utf8Bytes` and
            // throws, leaking the slot.)
            match r.nullable_simple_string() {
                Ok(Some(text)) => saranga_storage::java::simple_string(&text).into_bytes(),
                Ok(None) => Vec::new(),
                Err(e) => {
                    return undeliverable(shared, wait, packet_id, qos, message, &e.to_string());
                }
            }
        }
        _ => message.body.to_vec(),
    };
    let has = |k: &str| message.properties.get_str(k).is_some();
    let mut is_retain = has(util::MQTT_MESSAGE_RETAIN_INITIAL_DISTRIBUTION_KEY);
    let mut properties = Properties::default();
    // With a topic alias, the state stays locked until the PUBLISH is queued
    // to be written: a delivery on another subscription that finds the alias
    // must not queue its reference before the packet that defines it.
    let mut aliased = None;
    if shared.version == Version::V5 {
        // The lock is held across the alias decision and the size check, so a
        // discarded message's alias is never left in the state.
        let mut s = lock(&shared.state);
        properties = publish_properties(&s, message, &topic);
        if !is_retain && bool_value(message.properties.get_str(util::MQTT_MESSAGE_RETAIN_KEY)) {
            // Retain As Published belongs to the subscription that delivered
            // this message, found by its consumer, not by the topic (a
            // wildcard subscription is not stored under the concrete topic).
            if s.subscriptions
                .values()
                .find(|i| i.consumer == Some(consumer))
                .is_some_and(|i| i.subscription.option.retain_as_published)
            {
                is_retain = true;
            }
        }
        // Discard an unrepresentable message before taking a topic alias for
        // it, so a topic that is never sent leaves no alias the client did not
        // learn (a later message would otherwise reference it).
        if !topic_representable(&topic) || !properties.fits_wire() {
            drop(s);
            return discard_unrepresentable(shared, wait, packet_id, qos);
        }
        let mut added_alias = None;
        if s.client_topic_alias_maximum.is_some() {
            match s.server_topic_alias(&topic) {
                None => {
                    if let Some(alias) = s.add_server_topic_alias(&topic) {
                        properties.add_int(prop::TOPIC_ALIAS, alias);
                        added_alias = Some(topic.clone());
                    }
                }
                Some(alias) => {
                    properties.add_int(prop::TOPIC_ALIAS, alias);
                    topic = String::new();
                }
            }
        }
        let max = s.client_max_packet_size;
        if max != 0 {
            let size = encoded_publish_size(&topic, qos, &properties, payload.len());
            if size > i64::from(max) {
                // [MQTT-3.1.2-25] discard it, as if sent. An alias this call
                // registered is undone, since its defining packet never goes.
                if let Some(t) = added_alias {
                    s.remove_server_topic_alias(&t);
                }
                drop(s);
                tracing::debug!(
                    "Not sending message {} to client as its size ({size}) exceeds the max ({max})",
                    message.message_id
                );
                if qos == 0 {
                    return Ok(true);
                }
                let _ = shared.events.send(Event::Discard { packet_id });
                return Ok(false);
            }
        }
        aliased = Some((s, added_alias));
    }
    let dup = qos != 0 && redelivery;
    match codec::publish(
        shared.version,
        dup,
        qos as u8,
        is_retain,
        &topic,
        packet_id,
        &properties,
        &payload,
    ) {
        Some(bytes) => {
            shared.out.send(wait, Some(bytes));
            drop(aliased);
        }
        None => {
            if let Some((mut s, Some(t))) = aliased {
                s.remove_server_topic_alias(&t);
            }
            return discard_unrepresentable(shared, wait, packet_id, qos);
        }
    }
    Ok(true)
}

/// Whether an MQTT topic can be put on the wire: no wildcard or NUL
/// ([MQTT-3.3.2-2]) and within the two-byte length every wire string carries.
fn topic_representable(topic: &str) -> bool {
    !topic.contains(['#', '+', '\0']) && topic.len() <= u16::MAX as usize
}

/// Discards a message whose topic or properties cannot be encoded, settling
/// its reference and freeing its reserved Receive Maximum slot the way the
/// Maximum Packet Size path does, so an unrepresentable delivery cannot strand
/// the connection. QoS 0 carries no slot, so it is simply dropped.
fn discard_unrepresentable(
    shared: &Shared,
    wait: Completion,
    packet_id: i32,
    qos: i32,
) -> Result<bool, String> {
    shared.out.send(wait, None);
    if qos == 0 {
        return Ok(true);
    }
    let _ = shared.events.send(Event::Discard { packet_id });
    Ok(false)
}

/// A message that cannot be made into a PUBLISH (a malformed TEXT body,
/// malformed `mqtt.ordered.user.property.*` names): logged as Artemis logs
/// it, then discarded as an unrepresentable one is, so its reserved Receive
/// Maximum slot is freed and the message settled rather than left delivering
/// for good. (Artemis throws after `incrementSendQuota`, leaking the slot.)
fn undeliverable(
    shared: &Shared,
    wait: Completion,
    packet_id: i32,
    qos: i32,
    message: &CoreMessage,
    why: &str,
) -> Result<bool, String> {
    tracing::warn!(
        "AMQ832000: Unable to send message to MQTT client {}: {}: {why}",
        shared.client_id,
        message.message_id
    );
    discard_unrepresentable(shared, wait, packet_id, qos)
}

/// The encoded size of the PUBLISH, to compare against the client's Maximum
/// Packet Size ([MQTT-3.1.2-25]). Artemis's `MQTTUtil.calculateMessageSize`
/// undercounts: its `calculatePublishPropertiesSize` omits the two-byte
/// length of each UTF-8 string property (Content Type, Response Topic) and
/// the four bytes of lengths in each User Property pair, and its
/// `calculateRemainingLength` always counts a two-byte packet identifier even
/// at QoS 0 while dropping the topic's own two-byte length. Saranga counts the
/// bytes actually sent: every length prefix, and a packet identifier only when
/// the QoS carries one.
fn encoded_publish_size(topic: &str, qos: i32, properties: &Properties, payload: usize) -> i64 {
    let mut props = 0i64;
    if properties.has(prop::PAYLOAD_FORMAT_INDICATOR) {
        props += 2;
    }
    if properties.has(prop::TOPIC_ALIAS) {
        props += 3;
    }
    if properties.has(prop::MESSAGE_EXPIRY_INTERVAL) {
        props += 5;
    }
    for id in properties.subscription_ids() {
        props += 1 + util::variable_byte_integer_size(i64::from(*id));
    }
    for k in [prop::CONTENT_TYPE, prop::RESPONSE_TOPIC] {
        if let Some(s) = properties.string(k) {
            props += 1 + 2 + s.len() as i64;
        }
    }
    for (k, v) in properties.user_properties() {
        props += 1 + 2 + k.len() as i64 + 2 + v.len() as i64;
    }
    if let Some(b) = properties.binary(prop::CORRELATION_DATA) {
        props += 1 + 2 + b.len() as i64;
    }
    props += util::variable_byte_integer_size(props);
    let packet_id = if qos > 0 { 2 } else { 0 };
    let remaining = 2 + topic.len() as i64 + packet_id + props + payload as i64;
    1 + util::variable_byte_integer_size(remaining) + remaining
}

/// Strict integer conversion matching `TypedProperties.getIntProperty`.
fn strict_int_value(v: &PropertyValue) -> Option<i32> {
    match v {
        PropertyValue::Int(i) => Some(*i),
        PropertyValue::Byte(b) => Some(i32::from(*b)),
        PropertyValue::Short(s) => Some(i32::from(*s)),
        PropertyValue::String(s) => saranga_storage::java::simple_string(s).parse::<i32>().ok(),
        _ => None,
    }
}

/// String conversion matching `TypedProperties.getStringProperty` (bytes and
/// null are not convertible to a string).
fn user_property_string_value(v: &PropertyValue) -> Option<String> {
    match v {
        PropertyValue::String(s) => Some(saranga_storage::java::simple_string(s)),
        PropertyValue::Bool(b) => Some(b.to_string()),
        PropertyValue::Byte(b) => Some(b.to_string()),
        PropertyValue::Short(s) => Some(s.to_string()),
        PropertyValue::Int(i) => Some(i.to_string()),
        PropertyValue::Long(l) => Some(l.to_string()),
        PropertyValue::Float(f) => Some(f.to_string()),
        PropertyValue::Double(d) => Some(d.to_string()),
        PropertyValue::Char(c) => Some(String::from_utf16_lossy(&[*c])),
        PropertyValue::Bytes(_) | PropertyValue::Null => None,
    }
}

/// Best-effort reconstruction of MQTT 5 user properties from core message
/// properties (`MQTTPublishManager.getUserProperties`). Malformed entries are
/// logged and skipped so a message is never dropped because of bad properties.
fn user_properties(s: &SessionState, message: &CoreMessage) -> Vec<(String, String)> {
    let client_id = s.client_id();
    let encoded_count = match message
        .properties
        .get_str(util::MQTT_USER_PROPERTY_EXISTS_KEY)
        .and_then(strict_int_value)
    {
        None => {
            tracing::warn!(
                "AMQ834025: Discarding all MQTT user properties on message {} for client {} because {} is absent or not an integer.",
                message.message_id,
                client_id,
                util::MQTT_USER_PROPERTY_EXISTS_KEY
            );
            return Vec::new();
        }
        Some(n) if n < 0 => {
            tracing::warn!(
                "AMQ834026: Discarding all MQTT user properties on message {} for client {} because {} is negative ({n}).",
                message.message_id,
                client_id,
                util::MQTT_USER_PROPERTY_EXISTS_KEY
            );
            return Vec::new();
        }
        Some(n) => n,
    };

    let mut ordered: std::collections::BTreeMap<i32, (String, String)> =
        std::collections::BTreeMap::new();
    let mut inspected_count = 0i32;

    for (raw_name, value) in message.properties.entries() {
        let prop_name = saranga_storage::java::simple_string(raw_name);
        let Some(rest) = prop_name.strip_prefix(util::MQTT_USER_PROPERTY_KEY_PREFIX) else {
            continue;
        };
        inspected_count += 1;

        let (pos_str, key_opt) = match rest.split_once('.') {
            Some((p, k)) => (p, Some(k)),
            None => (rest, None),
        };
        let Ok(position) = pos_str.parse::<i32>() else {
            tracing::warn!(
                "AMQ834018: Skipping MQTT user property {prop_name} on message {} for client {client_id} because its position is not an integer.",
                message.message_id
            );
            continue;
        };
        if position < 0 {
            tracing::warn!(
                "AMQ834019: Skipping MQTT user property {prop_name} on message {} for client {client_id} because its position ({position}) is negative.",
                message.message_id
            );
            continue;
        }
        let Some(key) = key_opt else {
            tracing::warn!(
                "AMQ834020: Skipping MQTT user property {prop_name} on message {} for client {client_id} because it has no key.",
                message.message_id
            );
            continue;
        };
        let Some(val) = user_property_string_value(value) else {
            tracing::warn!(
                "AMQ834021: Skipping MQTT user property {prop_name} on message {} for client {client_id} because its value is not a string.",
                message.message_id
            );
            continue;
        };
        if let Some((replaced_key, _)) = ordered.insert(position, (key.to_owned(), val)) {
            tracing::warn!(
                "AMQ834022: MQTT user property {prop_name} on message {} for client {client_id} replaced the user property with key {replaced_key} previously found at position {position}.",
                message.message_id
            );
        }
    }

    let cap = encoded_count as usize;
    if ordered.len() > cap {
        tracing::warn!(
            "AMQ834024: Found {} MQTT user properties on message {} for client {client_id}, but {} is {encoded_count}; discarding the surplus from the end.",
            ordered.len(),
            message.message_id,
            util::MQTT_USER_PROPERTY_EXISTS_KEY
        );
        while ordered.len() > cap {
            ordered.pop_last();
        }
    } else if inspected_count != encoded_count {
        tracing::warn!(
            "AMQ834023: Found {inspected_count} MQTT user properties on message {} for client {client_id}, but {} is {encoded_count}.",
            message.message_id,
            util::MQTT_USER_PROPERTY_EXISTS_KEY
        );
    }

    ordered.into_values().collect()
}

/// `getPublishProperties`.
fn publish_properties(s: &SessionState, message: &CoreMessage, topic: &str) -> Properties {
    let get = |k: &str| message.properties.get_str(k);
    let mut props = Properties::default();
    if let Some(v) = get(util::MQTT_PAYLOAD_FORMAT_INDICATOR_KEY) {
        props.add_int(prop::PAYLOAD_FORMAT_INDICATOR, int_value(v).unwrap_or(0));
    }
    if let Some(v) = get(util::MQTT_RESPONSE_TOPIC_KEY).and_then(string_value) {
        props.add(prop::RESPONSE_TOPIC, Value::Str(v));
    }
    if let Some(PropertyValue::Bytes(b)) = get(util::MQTT_CORRELATION_DATA_KEY) {
        props.add(prop::CORRELATION_DATA, Value::Binary(b.clone()));
    }
    if get(util::MQTT_USER_PROPERTY_EXISTS_KEY).is_some() {
        for (k, v) in user_properties(s, message) {
            props.add_user(k, v);
        }
    }
    if let Some(v) = get(util::MQTT_CONTENT_TYPE_KEY).and_then(string_value) {
        props.add(prop::CONTENT_TYPE, Value::Str(v));
    }
    for id in s.matching_subscription_identifiers(topic) {
        props.add_int(prop::SUBSCRIPTION_IDENTIFIER, id);
    }
    if message.expiration != 0 {
        // [MQTT-3.3.2-6] what is left of the expiry, to the nearest second.
        // The interval is unsigned; keep its bits by wrapping into the codec's
        // i32 (Java's `(int)` truncates), not by saturating as `f64 as i32`
        // would, so a value over i32::MAX is forwarded whole and not shortened.
        let left =
            ((message.expiration.wrapping_sub(now_millis()) as f64 / 1000.0).round() as i64) as i32;
        props.add_int(prop::MESSAGE_EXPIRY_INTERVAL, left);
    }
    props
}

/// `MQTTSession` with its managers: what the client's connection drives
/// while it is connected, and what is kept in its state once it is not.
pub struct Core {
    session: ServerSession,
    state: StateRef,
    manager: Arc<StateManager>,
    version: Version,
    /// `isClean`.
    clean: bool,
    settings: Settings,
    shared: Arc<Shared>,
    /// `MQTTSubscriptionManager.started`.
    subscriptions_started: bool,
    client_id: String,
    /// The session's one producer, made at its first publish
    /// (`MQTTPublishManager.senderName`).
    sender: Option<String>,
}

impl Core {
    fn broker(&self) -> Arc<Broker> {
        self.session.broker().clone()
    }

    fn prefix(&self) -> String {
        self.manager.internal_prefix.clone()
    }

    /// `sendToClient`: once the session's journal writes are done.
    fn send(&mut self, bytes: Vec<u8>) {
        let wait = self.session.take_completion();
        self.shared.out.send(wait, Some(bytes));
    }

    /// Lets the queue updates waiting on journal writes happen.
    fn flush(&mut self) {
        let wait = self.session.take_completion();
        if !wait.is_empty() {
            self.shared.out.send(wait, None);
        }
    }

    fn send_pub_reply(&mut self, kind: u8, packet_id: i32, reason: u8) {
        let bytes = codec::pub_reply(self.version, kind, packet_id, reason);
        self.send(bytes);
    }

    /// `MQTTPublishManager.sendToQueue`: a PUBLISH from the client, or a
    /// will (`internal`), which is not acknowledged and skips the QoS 2
    /// bookkeeping.
    async fn send_to_queue(
        &mut self,
        publish: Publish,
        internal: bool,
    ) -> Result<(), PublishError> {
        let mut topic = publish.topic.clone();
        if self.version == Version::V5
            && let Some(alias) = publish.properties.int(prop::TOPIC_ALIAS)
        {
            if alias == 0 || alias > self.settings.topic_alias_maximum {
                // [MQTT-3.3.2-8], [MQTT-3.3.2-9]
                return Err(PublishError::Disconnect(reason::TOPIC_ALIAS_INVALID));
            }
            let mut s = lock(&self.state);
            match s.client_topic_alias(alias).cloned() {
                None => {
                    if topic.is_empty() {
                        return Err(PublishError::Disconnect(reason::TOPIC_ALIAS_INVALID));
                    }
                    tracing::debug!("Adding new alias {alias} for topic {topic}");
                    s.put_client_topic_alias(alias, topic.clone());
                }
                Some(_) if !topic.is_empty() => {
                    s.put_client_topic_alias(alias, topic.clone());
                }
                Some(existing) => topic = existing,
            }
        }
        let broker = self.broker();
        let wildcard = *broker.post_office().wildcard();
        let core_address = util::core_address(&topic, &wildcard);
        let mut message = create_server_message(&broker, &self.client_id, &core_address, &publish);
        let qos = publish.qos;
        if qos > 0 {
            message.durable = true;
        }
        let tx =
            ((qos == 2 && !internal) || publish.retain).then(|| self.session.new_transaction());
        // One topic's retained message is replaced by one publish at a time,
        // until its replacement is in the queue: two at once would each find
        // the queue empty and both stay.
        let retaining = match publish.retain {
            true => Some(retain_lock(&topic).lock_owned().await),
            false => None,
        };
        let result: Result<(), BrokerError> = async {
            let po = broker.post_office();
            let info = po.address_info(&core_address);
            if info.is_none() && po.settings(&core_address).auto_create_addresses {
                self.session.create_address(
                    &core_address,
                    RoutingTypes::of(RoutingType::Multicast),
                    true,
                )?;
                set_routing_type(&mut message, RoutingType::Multicast);
            }
            if let Some(info) = info {
                let t = if info.routing_types.multicast {
                    RoutingType::Multicast
                } else {
                    RoutingType::Anycast
                };
                set_routing_type(&mut message, t);
            }
            let retained = message.clone();
            let sender = self.sender.get_or_insert_with(|| {
                let name = uuid::Uuid::new_v4().to_string();
                self.session.add_producer(&name, "MQTT", None);
                name
            });
            self.session.set_sender(Some(sender.as_str().into()));
            let sent = self.session.send_in(message, None, tx.clone()).await;
            self.session.set_sender(None);
            sent?;
            if qos == 2 && !internal {
                let prefix = self.prefix();
                let mut s = lock(&self.state);
                let tx = tx.as_ref().expect("QoS 2 has a transaction");
                s.publish_cache(&prefix)
                    .add(&self.session, publish.packet_id, tx)?;
            }
            if publish.retain {
                let reset = publish.payload.is_empty();
                self.handle_retained_message(retained, &topic, reset, tx.as_ref())
                    .await?;
            }
            if let Some(tx) = &tx {
                self.session.commit_tx(tx)?;
            }
            Ok(())
        }
        .await;
        if result.is_err()
            && let Some(tx) = &tx
        {
            let _ = self.session.rollback_tx(tx);
        }
        // Let go once the queue has the replacement, as the commit's queue
        // updates are made; a rollback gives back what it took at once.
        if let Some(guard) = retaining
            && result.is_ok()
        {
            self.session.after_completion(Box::new(move || drop(guard)));
            self.flush();
        }
        if let Err(e) = result {
            if !is_security(&e) {
                tracing::error!(
                    "AMQ834006: Failed to publish MQTT message. Client ID: {}. Packet ID: {}. Exception message: {}",
                    self.client_id,
                    publish.packet_id,
                    e.message
                );
                return Err(PublishError::Other(e));
            }
            if internal {
                return Err(PublishError::Other(e));
            }
            match self.version {
                Version::V5 => {
                    self.send_message_ack(qos, publish.packet_id, reason::NOT_AUTHORIZED);
                    return Ok(());
                }
                // [MQTT-3.3.5-2] acknowledge or close; closing is the default.
                Version::V3_1_1 if self.settings.close_on_publish_authorization_failure => {
                    return Err(PublishError::Disconnect(reason::UNSPECIFIED_ERROR));
                }
                Version::V3_1_1 => {
                    tracing::debug!("MQTT 3.1.1 client not authorized to publish message.")
                }
                Version::V3_1 => {
                    tracing::debug!("MQTT 3.1 client not authorized to publish message.")
                }
            }
        }
        if !internal {
            self.send_message_ack(qos, publish.packet_id, reason::SUCCESS);
        } else {
            self.flush();
        }
        Ok(())
    }

    fn send_message_ack(&mut self, qos: u8, packet_id: i32, code: u8) {
        match qos {
            1 => self.send_pub_reply(4, packet_id, code),
            2 => self.send_pub_reply(5, packet_id, code),
            _ => self.flush(),
        }
    }

    /// `MQTTRetainMessageManager.handleRetainedMessage`: the topic's
    /// retained message is replaced, or removed by an empty one.
    async fn handle_retained_message(
        &mut self,
        message: CoreMessage,
        topic: &str,
        reset: bool,
        tx: Option<&saranga_server::transaction::TxRef>,
    ) -> Result<(), BrokerError> {
        let broker = self.broker();
        let po = broker.post_office();
        let retain_address = util::core_retain_address(topic, po.wildcard());
        let queue = match po.queue(&retain_address) {
            Some(q) => q,
            None => {
                let mut spec = QueueSpec::new(retain_address.as_str(), retain_address.as_str());
                spec.auto_created = true;
                po.create_queue(spec, true)?
            }
        };
        // The message replaced goes in the same transaction as its
        // replacement: if that fails, the rollback returns it.
        match tx {
            Some(tx) => {
                let old = queue.take_matching(None).await;
                let mut t = saranga_server::transaction::lock(tx);
                let t = &mut *t;
                let mut stored = Ok(());
                for mut r in old {
                    if stored.is_ok() {
                        match queue.store_ack_tx(t.id, &mut r, &mut t.paging) {
                            Ok(written) => t.persistent |= written,
                            Err(e) => stored = Err(e),
                        }
                    }
                    t.acks.push((queue.clone(), r));
                }
                stored.map_err(|e| BrokerError::new(ErrorType::IoError, e.to_string()))?;
            }
            None => {
                queue.delete_matching(None).await;
            }
        }
        if !reset {
            let mut copy = message;
            copy.message_id = po.ids().next();
            // `LargeServerMessageImpl.checkLargeMessage`, as the message
            // itself was sent.
            let large = self.session.check_large_message(&mut copy)?;
            self.session
                .send_to_queue(copy, large, &queue, tx.cloned())?;
        }
        Ok(())
    }

    /// `addRetainedMessagesToQueue`: the retained messages of every topic
    /// the filter matches go to the new subscription's queue.
    async fn add_retained_messages_to_queue(
        &mut self,
        queue: &Queue,
        filter: &str,
    ) -> Result<(), BrokerError> {
        let broker = self.broker();
        let po = broker.post_office();
        let retain_address = util::core_retain_address(filter, po.wildcard());
        let names = self
            .session
            .binding_query(&retain_address, true)
            .queue_names;
        // The destination queue's routing filter is bypassed by the direct
        // insertion below, so apply its leading-`$` exclusion here too: a
        // wildcard-leading subscription does not see `$` topics
        // ([MQTT-4.7.2-1]), and retained replay must match live routing.
        let exclude_dollar = queue.filter_string().as_deref()
            == Some(self.settings.message_filter_no_dollar.as_str());
        let tx = self.session.new_transaction();
        let result: Result<(), BrokerError> = async {
            for name in names {
                let Some(retained) = po.queue(&name) else {
                    continue;
                };
                if exclude_dollar {
                    // The retained queue is bound to `$sys.mqtt.retain.<addr>`;
                    // recover the original address to test its leading `$`.
                    let cfg = retained.config();
                    let bound: &str = &cfg.address;
                    let topic = bound
                        .strip_prefix(util::MQTT_RETAIN_ADDRESS_PREFIX)
                        .unwrap_or(bound);
                    if topic.starts_with(util::DOLLAR) {
                        continue;
                    }
                }
                let Some(last) = retained.browse().await.pop() else {
                    continue;
                };
                // A large AMQP message is rebuilt from its file: as a Core
                // copy its body is the message's, not its AMQP sections.
                let native_large = last.message.native().is_some() && last.message.is_large();
                let mut copy = match native_large {
                    true => last
                        .message
                        .whole_core()
                        .map_err(|e| BrokerError::new(ErrorType::IoError, e.to_string()))?,
                    false => last.message.delivery_core().clone(),
                };
                copy.message_id = po.ids().next();
                copy.properties.insert(
                    util::MQTT_MESSAGE_RETAIN_INITIAL_DISTRIBUTION_KEY.into(),
                    PropertyValue::Null,
                );
                // `Message.copy(newID)`: a large body is copied to a file
                // named after the new ID, which is the one a restart looks
                // for; shared, the copy had no body after a restart.
                let large = match last.message.large() {
                    Some(_) if native_large => self.session.check_large_message(&mut copy)?,
                    Some(body) => Some(body.copy(copy.message_id, copy.durable).map_err(|e| {
                        tracing::warn!(
                            "AMQ222053: Error on copying large message {} for DLA or Expiry: {e}",
                            last.message.message_id()
                        );
                        BrokerError::new(ErrorType::IoError, e.to_string())
                    })?),
                    None => None,
                };
                self.session
                    .send_to_queue(copy, large, queue, Some(tx.clone()))?;
            }
            Ok(())
        }
        .await;
        match result {
            Ok(()) => self.session.commit_tx(&tx),
            Err(e) => {
                let _ = self.session.rollback_tx(&tx);
                Err(e)
            }
        }
    }

    /// Frees the packet IDs a delivery passed over for a correlation alone
    /// whose message can no longer come back to this client: no queue it
    /// consumes from holds it (another member of a shared subscription
    /// settled it after this client went, or it expired or was removed).
    /// Artemis keeps such a correlation, and its packet ID, until this
    /// client acknowledges the message, which it never will, so enough of
    /// them leave the session no packet ID to give. A correlation whose
    /// message a queue still holds stays, so a redelivery reuses its ID.
    /// Deliveries that found no ID free go back to their queues once one is.
    async fn reclaim(&mut self) {
        let ids = {
            let mut s = lock(&self.state);
            s.reclaim_asked = false;
            std::mem::take(&mut s.reclaim)
        };
        let client = self.shared.client_id.clone();
        let correlations = &self.shared.manager.correlations;
        let records = correlations.holding(&client, &ids);
        if records.is_empty() {
            return;
        }
        let consumers: Vec<i64> = lock(&self.shared.consumer_qos).keys().copied().collect();
        let mut queues: Vec<Queue> = Vec::new();
        for c in consumers {
            if let Some(q) = self.session.consumer_queue(c)
                && !queues.iter().any(|known| known.name() == q.name())
            {
                queues.push(q.clone());
            }
        }
        let wanted: HashSet<i64> = records.iter().map(|(k, _)| k.message_id).collect();
        let mut held = HashSet::new();
        for q in &queues {
            held.extend(q.holding(wanted.clone()).await);
        }
        let Some(broker) = self.shared.manager.broker() else {
            return;
        };
        let mut freed = 0;
        for (key, packet_id) in records {
            // Still queued, or out again on this connection meanwhile.
            if held.contains(&key.message_id)
                || lock(&self.state).core_delivery_info_exists(packet_id)
            {
                continue;
            }
            if correlations.forget(&broker, &client, &key, packet_id) {
                freed += 1;
            }
        }
        if freed > 0 {
            lock(&self.state).stall_retry_ms = 0;
            self.retry_stalled();
            return;
        }
        // Nothing freed (a queue with paged messages holds them all, say):
        // stalled deliveries go again later, the wait doubling, in case the
        // acknowledgement that frees an ID never comes on this connection.
        let delay = {
            let mut s = lock(&self.state);
            if s.stalled.is_empty() {
                return;
            }
            s.stall_retry_ms = (s.stall_retry_ms * 2).clamp(1000, 30_000);
            s.stall_retry_ms
        };
        let events = self.shared.events.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
            let _ = events.send(Event::RetryStalled);
        });
    }

    /// `MQTTSubscriptionManager.start`: the stored subscriptions get their
    /// consumers back, and QoS 2 deliveries waiting for PUBCOMP get their
    /// PUBREL again.
    async fn start_subscriptions(&mut self) -> Result<(), BrokerError> {
        if self.subscriptions_started {
            return Ok(());
        }
        let items: Vec<TopicSubscription> = lock(&self.state)
            .subscriptions
            .values()
            .map(|i| i.subscription.clone())
            .collect();
        for sub in items {
            self.add_subscription(sub, None, true).await?;
        }
        let broker = self.broker();
        let prefix = self.prefix();
        let ids = lock(&self.state).pubrec_cache(&prefix).packet_ids(&broker);
        for id in ids {
            self.send_pub_reply(6, id, reason::SUCCESS);
        }
        self.subscriptions_started = true;
        Ok(())
    }

    /// `addSubscription`.
    async fn add_subscription(
        &mut self,
        sub: TopicSubscription,
        id: Option<i32>,
        initial: bool,
    ) -> Result<(), BrokerError> {
        let filter = sub.filter.clone();
        let qos = i32::from(sub.option.qos);
        let no_local = sub.option.no_local;
        let raw = util::extract_address_name(&filter).to_owned();
        if util::is_shared(&raw) && !raw[util::SHARED_SUBSCRIPTION_PREFIX.len()..].contains('/') {
            return Err(BrokerError::internal(format!(
                "begin 7, end -1, length {}",
                raw.encode_utf16().count()
            )));
        }
        let parsed = util::decompose_shared(&raw).1.to_owned();
        let (queue, created) = self
            .queue_for_subscription(&raw, &parsed, util::is_fully_qualified(&filter))
            .await?;
        let result: Result<(), BrokerError> = async {
            if initial {
                let consumer = self.create_consumer(&queue, qos, no_local, None).await?;
                if let Some(item) = lock(&self.state).subscriptions.get_mut(&filter) {
                    item.consumer = Some(consumer);
                }
                return Ok(());
            }
            let existing = lock(&self.state)
                .subscriptions
                .get(&filter)
                .map(|i| (i.consumer, i.subscription.option.no_local));
            match existing {
                None => {
                    let consumer = self.create_consumer(&queue, qos, no_local, None).await?;
                    lock(&self.state).subscriptions.insert(
                        filter.clone(),
                        SubscriptionItem::new(sub.clone(), id, Some(consumer)),
                    );
                }
                Some((consumer, old_no_local)) => {
                    if let Some(c) = consumer {
                        lock(&self.shared.consumer_qos).insert(c, qos);
                        if old_no_local != no_local {
                            self.session.close_consumer(c, false).await;
                            let removed =
                                lock(&self.state).remove_core_delivery_infos(queue.name());
                            let c = self.create_consumer(&queue, qos, no_local, Some(c)).await?;
                            if let Some(item) = lock(&self.state).subscriptions.get_mut(&filter) {
                                item.consumer = Some(c);
                            }
                            if removed > 0 {
                                self.wake_consumers();
                                self.retry_stalled();
                            }
                        }
                    }
                    if let Some(item) = lock(&self.state).subscriptions.get_mut(&filter) {
                        item.update(sub.clone(), id);
                    }
                }
            }
            let handling = sub.option.retain_handling;
            if handling == 0 || (handling == 1 && existing.is_none()) {
                self.add_retained_messages_to_queue(&queue, &parsed).await?;
            }
            Ok(())
        }
        .await;
        if let Err(e) = result {
            // Whatever broke, a queue this subscription made goes.
            if created {
                let _ = self
                    .broker()
                    .post_office()
                    .delete_queue(queue.name(), false, false);
            }
            return Err(e);
        }
        Ok(())
    }

    /// `createQueueForSubscription`.
    async fn queue_for_subscription(
        &mut self,
        raw: &str,
        parsed: &str,
        fully_qualified: bool,
    ) -> Result<(Queue, bool), BrokerError> {
        let broker = self.broker();
        let po = broker.post_office();
        let wildcard = *po.wildcard();
        let core_address = util::core_address(parsed, &wildcard);
        let core_queue = util::core_queue(raw, &self.client_id, &wildcard);
        if let Some(q) = po.queue(&core_queue) {
            // The core queue name is `<client>.<address>`, and both halves can
            // contain the delimiter, so distinct (client, topic) pairs can map
            // to one name (client `a.b` + topic `c` and client `a` + topic
            // `b/c` both give `a.b.c`). Artemis reuses the existing queue
            // without checking its address and so serves one client the other's
            // messages; refuse the subscription when the name is already bound
            // to a different address rather than mis-delivering.
            let want = self.session.remove_prefix(&core_address);
            let have = q.config();
            if &*have.address != want {
                return Err(queue_address_collision(&core_queue, &have.address, want));
            }
            return Ok((q, false));
        }
        let bq = self.session.binding_query(&core_address, true);
        if fully_qualified && !bq.auto_create_queues {
            return Err(BrokerError::no_such_queue(&core_address));
        }
        let info = match po.address_info(self.session.remove_prefix(&core_address)) {
            Some(i) => i,
            None => {
                if !bq.auto_create_addresses {
                    return Err(BrokerError::address_does_not_exist(&core_address));
                }
                self.session.create_address(
                    &core_address,
                    RoutingTypes::of(RoutingType::Multicast),
                    true,
                )?;
                po.address_info(self.session.remove_prefix(&core_address))
                    .ok_or_else(|| BrokerError::address_does_not_exist(&core_address))?
            }
        };
        // findOrCreateQueue: 3.x clean sessions get a non-durable queue
        // ([MQTT-3.1.2-6]).
        let durable = self.version == Version::V5 || !self.clean;
        let address: &str = &info.name;
        let filter = self.message_filter(address);
        if info.routing_types.multicast {
            let mut spec = QueueSpec::new(core_queue.as_str(), address);
            spec.routing_type = Some(RoutingType::Multicast);
            spec.filter_string = Some(filter);
            spec.durable = durable;
            // Another connection (a shared subscription's other member)
            // may make the queue first: its queue is this subscription's.
            // (Artemis catches this for the anycast queue only.)
            return match self.session.create_queue(spec) {
                Err(e) if e.kind == ErrorType::QueueExists => {
                    let q = po
                        .queue(&core_queue)
                        .ok_or_else(|| BrokerError::no_such_queue(&core_queue))?;
                    let have = q.config();
                    if &*have.address != address {
                        return Err(queue_address_collision(&core_queue, &have.address, address));
                    }
                    Ok((q, false))
                }
                other => other.map(|q| (q, true)),
            };
        }
        if info.routing_types.anycast {
            if !bq.queue_names.is_empty() {
                let mut name = None;
                for q in &bq.queue_names {
                    if name.is_none() || &**q == address {
                        name = Some(q.clone());
                    }
                }
                let name = name.expect("not empty");
                return po
                    .queue(&name)
                    .map(|q| (q, false))
                    .ok_or_else(|| BrokerError::no_such_queue(&name));
            }
            let mut spec = QueueSpec::new(address, address);
            spec.routing_type = Some(RoutingType::Anycast);
            spec.filter_string = Some(filter);
            spec.durable = durable;
            return match self.session.create_queue(spec) {
                Err(e) if e.kind == ErrorType::QueueExists => po
                    .queue(address)
                    .map(|q| (q, false))
                    .ok_or_else(|| BrokerError::no_such_queue(address)),
                other => other.map(|q| (q, true)),
            };
        }
        Err(BrokerError::invalid_routing_type_for_address(
            "MULTICAST",
            address,
            &info.routing_types.describe(),
        ))
    }

    /// `getMessageFilter`: subscriptions starting with a wildcard do not
    /// see `$` topics ([MQTT-4.7.2-1]).
    fn message_filter(&self, address: &str) -> String {
        let w = *self.broker().post_office().wildcard();
        if address.starts_with(w.single_word) || address.starts_with(w.any_words) {
            self.settings.message_filter_no_dollar.clone()
        } else {
            self.settings.message_filter.clone()
        }
    }

    /// `createConsumer`: no flow control; no-local subscriptions skip the
    /// client's own messages by its client ID.
    async fn create_consumer(
        &mut self,
        queue: &Queue,
        qos: i32,
        no_local: bool,
        existing: Option<i64>,
    ) -> Result<i64, BrokerError> {
        let broker = self.broker();
        let cid = existing.unwrap_or_else(|| broker.post_office().ids().next());
        // A message no client ID came with (STOMP, a Core producer) is not
        // the client's own; the ID is a string literal, quotes doubled.
        let filter = no_local.then(|| {
            let p = util::CONNECTION_ID_PROPERTY;
            format!(
                "{p} IS NULL OR {p} <> '{}'",
                self.client_id.replace('\'', "''")
            )
        });
        let sink = Arc::new(MqttSink {
            shared: self.shared.clone(),
            consumer_id: cid,
            queue_name: SimpleString::from(&**queue.name()),
            queue: OnceLock::new(),
        });
        self.session
            .create_consumer(cid, queue.name(), filter, 0, false, move |q: &Queue| {
                let _ = sink.queue.set(q.downgrade());
                sink as Arc<dyn DeliverySink>
            })
            .await?;
        self.session.consumer_credits(cid, -1);
        lock(&self.shared.consumer_qos).insert(cid, qos);
        Ok(cid)
    }

    /// `MQTTSubscriptionManager.stop`.
    async fn stop_subscriptions(&mut self) {
        let consumers: Vec<i64> = {
            let mut s = lock(&self.state);
            s.subscriptions
                .values_mut()
                .filter_map(|i| i.consumer.take())
                .collect()
        };
        for c in consumers {
            self.session.close_consumer(c, false).await;
        }
        self.subscriptions_started = false;
    }

    /// `addSubscriptions`: the granted QoS (or failure code) of each.
    async fn add_subscriptions(
        &mut self,
        subscriptions: Vec<Subscription>,
        id: Option<i32>,
    ) -> Result<Vec<u8>, BrokerError> {
        self.start_subscriptions().await?;
        let mut codes = Vec::with_capacity(subscriptions.len());
        for s in subscriptions {
            let qos = s.option.qos;
            let sub = TopicSubscription {
                filter: s.filter,
                option: s.option,
            };
            match self.add_subscription(sub, id, false).await {
                Ok(()) => codes.push(qos),
                Err(e) if is_security(&e) => codes.push(match self.version {
                    Version::V5 => reason::NOT_AUTHORIZED,
                    Version::V3_1_1 => reason::UNSPECIFIED_ERROR,
                    // MQTT 3.1 cannot say no.
                    Version::V3_1 => qos,
                }),
                // A queue-name collision fails just this subscription (3.1,
                // which has no failure code, drops the connection instead of
                // mis-delivering).
                Err(e) if is_queue_address_collision(&e) && self.version != Version::V3_1 => {
                    codes.push(reason::UNSPECIFIED_ERROR);
                }
                Err(e) => return Err(e),
            }
        }
        self.store_durable_state()?;
        Ok(codes)
    }

    fn store_durable_state(&mut self) -> Result<(), BrokerError> {
        let state = self.state.clone();
        let mut s = lock(&state);
        s.stored = true;
        self.manager.store_durable_state(&mut self.session, &s)
    }

    /// `removeSubscriptions`: a reason code for each topic. `retain_session`
    /// keeps the durable session record even when the last subscription goes
    /// (an UNSUBSCRIBE does not end a persistent session); the clean-up paths
    /// pass false so a session that is actually ending removes its record.
    async fn remove_subscriptions(
        &mut self,
        topics: &[String],
        enforce_security: bool,
        retain_session: bool,
    ) -> Vec<u8> {
        if topics.is_empty() {
            return Vec::new();
        }
        let broker = self.broker();
        let po = broker.post_office();
        let wildcard = *po.wildcard();
        let mut codes = Vec::with_capacity(topics.len());
        for topic in topics {
            let item = lock(&self.state).subscriptions.remove(topic);
            let Some(item) = item else {
                codes.push(reason::NO_SUBSCRIPTION_EXISTED);
                continue;
            };
            if let Some(c) = item.consumer {
                let sub_queue = self.session.consumer_queue(c).map(|q| q.name().clone());
                self.session.close_consumer(c, false).await;
                lock(&self.shared.consumer_qos).remove(&c);
                if let Some(sub_queue) = sub_queue {
                    let removed_infos = lock(&self.state).remove_core_delivery_infos(&sub_queue);
                    let released_corrs = self.manager.correlations.remove_for_queue(
                        &broker,
                        &self.client_id,
                        &sub_queue,
                    );
                    if removed_infos > 0 {
                        self.wake_consumers();
                    }
                    if removed_infos > 0 || released_corrs > 0 {
                        self.retry_stalled();
                    }
                }
            }
            let result: Result<(), BrokerError> = async {
                if util::is_shared(topic)
                    && !topic[util::SHARED_SUBSCRIPTION_PREFIX.len()..].contains('/')
                {
                    return Err(BrokerError::internal("begin 7, end -1"));
                }
                let name = util::core_queue(topic, &self.client_id, &wildcard);
                if let Some(queue) = po.queue(&name) {
                    if queue.config().configuration_managed {
                        // Emptied in place of a delete, and only when it would
                        // be deleted: no other member or consumer is on it.
                        if queue.consumer_count() == 0 {
                            queue.delete_matching(None).await;
                        }
                    } else if !util::is_shared(topic) || queue.consumer_count() == 0 {
                        self.session
                            .delete_queue_with(&name, enforce_security)
                            .await?;
                    }
                }
                Ok(())
            }
            .await;
            codes.push(match result {
                Ok(()) => reason::SUCCESS,
                Err(e) => {
                    tracing::error!("AMQ834000: Error removing subscription. {}", e.message);
                    reason::UNSPECIFIED_ERROR
                }
            });
        }
        if !lock(&self.state).subscriptions.is_empty() || retain_session {
            // A retained session keeps its record with the subscriptions it has
            // left, empty or not; an empty subscription set does not end it.
            if let Err(e) = self.store_durable_state() {
                tracing::warn!("{}", e.message);
            }
        } else {
            self.manager.remove_durable_state(&self.client_id).await;
        }
        codes
    }

    /// `MQTTSession.clean`: every subscription goes, then the state.
    async fn clean(&mut self, enforce_security: bool) {
        let (topics, stored) = {
            let mut s = lock(&self.state);
            let topics: Vec<String> = s.subscriptions.keys().cloned().collect();
            (topics, std::mem::take(&mut s.stored))
        };
        if topics.is_empty() && stored {
            // A session stored without subscriptions has a record too.
            self.manager.remove_durable_state(&self.client_id).await;
        }
        self.remove_subscriptions(&topics, enforce_security, false)
            .await;
        let broker = self.broker();
        let prefix = self.prefix();
        self.manager.correlations.clear(&broker, &self.client_id);
        lock(&self.state).clear(&broker, &prefix);
    }

    /// `sendWillMessage`.
    async fn send_will_message(&mut self) {
        let (will, generation) = {
            let mut s = lock(&self.state);
            if s.will_status != WillStatus::NotSent {
                return;
            }
            s.will_status = WillStatus::Sending;
            (s.will.clone(), s.will_generation)
        };
        let mut properties = Properties::default();
        if let Some(v) = will.payload_format_indicator {
            properties.add_int(prop::PAYLOAD_FORMAT_INDICATOR, v);
        }
        if let Some(v) = will.message_expiry_interval {
            // Forwarded as-is; publish_to_core turns it into an expiration set
            // from now, so the will's lifetime starts when it is published.
            properties.add_int(prop::MESSAGE_EXPIRY_INTERVAL, v);
        }
        if let Some(v) = &will.content_type {
            properties.add(prop::CONTENT_TYPE, Value::Str(v.clone()));
        }
        if let Some(v) = &will.response_topic {
            properties.add(prop::RESPONSE_TOPIC, Value::Str(v.clone()));
        }
        if let Some(v) = &will.correlation_data {
            properties.add(prop::CORRELATION_DATA, Value::Binary(v.clone()));
        }
        for (k, v) in will.user_properties.iter().flatten() {
            properties.add_user(k.clone(), v.clone());
        }
        let publish = Publish {
            dup: false,
            qos: will.qos,
            retain: will.retain,
            remaining_length: 0,
            topic: will.topic.unwrap_or_default(),
            packet_id: 0,
            properties,
            payload: will.message.unwrap_or_default(),
        };
        tracing::debug!("{} sending will message", self.client_id);
        let sent = self.send_to_queue(publish, true).await;
        {
            // Only while the will is still the one published: a CONNECT
            // meanwhile set its own, which this must leave alone.
            let mut s = lock(&self.state);
            if s.will_generation == generation {
                if sent.is_ok() {
                    s.will_status = WillStatus::Sent;
                    s.will.message = None;
                } else {
                    s.will_status = WillStatus::NotSent;
                }
            }
        }
        match sent {
            Ok(()) => {}
            Err(e) => match e {
                PublishError::Other(e) if is_security(&e) => tracing::error!(
                    "AMQ834007: Authorization failure sending will message: {}",
                    e.message
                ),
                PublishError::Other(e) => {
                    tracing::error!("AMQ834003: Error sending will message. {}", e.message)
                }
                PublishError::Disconnect(_) => {
                    tracing::error!("AMQ834003: Error sending will message.")
                }
            },
        }
    }

    /// `MQTTPublishManager.acknowledgeDelivery`: the client confirmed a
    /// QoS 1 or 2 delivery; for QoS 2 the PUBREL follows. The
    /// acknowledgement goes to the queue without waiting for it, so that a client acknowledging message after
    /// message has them all on their way at once; the queue's answer comes
    /// back as [`Event::Acked`] and [`acked`](Self::acked) commits.
    async fn acknowledge_delivery(&mut self, packet_id: i32, needs_pubrel: bool) {
        let info = lock(&self.state).core_delivery_info(packet_id).cloned();
        let Some(info) = info else {
            self.ack_reply(packet_id, reason::PACKET_IDENTIFIER_NOT_FOUND, needs_pubrel);
            return;
        };
        if !self.session.has_consumer(info.consumer_id) {
            if self.session.is_closed() {
                tracing::debug!(
                    "MQTT client {} sent an acknowledgement for packet {packet_id}, but internal consumer {} was not found because the session is closed.",
                    self.client_id,
                    info.consumer_id
                );
            } else {
                tracing::warn!(
                    "AMQ834014: MQTT client {} acknowledged packet {packet_id}, but internal consumer {} is gone. Completing packet-level settlement so the Receive Maximum slot is freed.",
                    self.client_id,
                    info.consumer_id
                );
            }
            self.ack_without_consumer(packet_id, needs_pubrel, info.key);
            return;
        }
        let tx = self.session.new_transaction();
        let result: Result<(), BrokerError> = (|| {
            if needs_pubrel {
                let prefix = self.prefix();
                lock(&self.state)
                    .pubrec_cache(&prefix)
                    .add(&self.session, packet_id, &tx)?;
            }
            self.manager.correlations.remove_in(
                &self.session,
                &self.client_id,
                &info.key,
                packet_id,
                &tx,
            )?;
            let events = self.shared.events.clone();
            let held = tx.clone();
            let consumer = info.consumer_id;
            self.shared.acks_waiting.fetch_add(1, Ordering::SeqCst);
            let waiting = self.shared.clone();
            self.session.acknowledge_in_then(
                consumer,
                info.key.message_id,
                true,
                &tx,
                move |pending, result| {
                    let acked = Event::Acked {
                        packet_id,
                        needs_pubrel,
                        consumer,
                        tx: held,
                        pending,
                        result,
                    };
                    if let Err(mpsc::error::SendError(Event::Acked {
                        pending, result, ..
                    })) = events.send(acked)
                    {
                        waiting.acks_waiting.fetch_sub(1, Ordering::SeqCst);
                        pending.finish_alone(result);
                    }
                },
            )
        })();
        if let Err(e) = result {
            self.ack_failed(packet_id, needs_pubrel, &tx, e);
        }
    }

    /// Settles a QoS 1 or 2 acknowledgement whose originating subscription
    /// consumer is gone (unsubscribed or closed) while the delivery was still
    /// in flight. The Core message was already returned to its queue when the
    /// consumer closed, so there is nothing to acknowledge there; the packet
    /// still owns connection state — its delivery info, its Receive Maximum
    /// slot, and (for QoS 2) its PUBREC exchange — which must be settled so the
    /// slot is freed and the connection's other subscriptions keep delivering.
    fn ack_without_consumer(&mut self, packet_id: i32, needs_pubrel: bool, key: CorrelationKey) {
        let tx = self.session.new_transaction();
        let result: Result<(), BrokerError> = (|| {
            if needs_pubrel {
                let prefix = self.prefix();
                lock(&self.state)
                    .pubrec_cache(&prefix)
                    .add(&self.session, packet_id, &tx)?;
            }
            self.manager.correlations.remove_in(
                &self.session,
                &self.client_id,
                &key,
                packet_id,
                &tx,
            )?;
            self.session.commit_tx(&tx)
        })();
        match result {
            Ok(()) => self.settle_acked(packet_id, needs_pubrel, None),
            Err(e) => self.ack_failed(packet_id, needs_pubrel, &tx, e),
        }
    }

    /// The rest of [`acknowledge_delivery`](Self::acknowledge_delivery)
    /// once the queue answered.
    fn acked(
        &mut self,
        packet_id: i32,
        needs_pubrel: bool,
        consumer: i64,
        tx: TxRef,
        pending: AckPending,
        result: AckResult,
    ) {
        let result = self
            .session
            .acknowledged_tx(pending, &tx, result)
            .and_then(|_| self.session.commit_tx(&tx));
        match result {
            Ok(()) => self.settle_acked(packet_id, needs_pubrel, Some(consumer)),
            Err(e) => self.ack_failed(packet_id, needs_pubrel, &tx, e),
        }
    }

    /// The packet-level settlement shared by [`acked`](Self::acked) and
    /// [`ack_without_consumer`](Self::ack_without_consumer): drop the delivery
    /// info and, for QoS 1, release the Receive Maximum slot; for QoS 2 record
    /// the slot so only this connection's PUBCOMP releases it. `wake` is the
    /// just-acknowledged consumer, woken for QoS 1 (it is gone in the
    /// no-consumer path).
    fn settle_acked(&mut self, packet_id: i32, needs_pubrel: bool, wake: Option<i64>) {
        let others = {
            let mut s = lock(&self.state);
            s.remove_core_delivery_info(packet_id);
            if needs_pubrel {
                // A successful QoS 2 PUBREC keeps its Receive Maximum slot
                // until PUBCOMP ([MQTT] 4.9); record the packet ID so the
                // PUBCOMP handler releases only a slot this connection
                // reserved, never one resumed from the persisted PUBREC cache.
                // (An error PUBREC takes the `!needs_pubrel` path and releases
                // it now.)
                s.pubcomp_slots.insert(packet_id);
                Vec::new()
            } else {
                s.send_quota -= 1;
                // The send quota is the connection's, so the freed slot can
                // belong to any subscription: wake them all, not only the one
                // just acknowledged.
                s.subscriptions
                    .values()
                    .filter_map(|i| i.consumer)
                    .collect::<Vec<_>>()
            }
        };
        for c in others {
            self.session.prompt_delivery(c);
        }
        if !needs_pubrel && let Some(c) = wake {
            self.session.prompt_delivery(c);
        }
        // A QoS 1 packet ID is free now (a QoS 2 one at PUBCOMP): a delivery
        // that found none goes again.
        if !needs_pubrel {
            self.retry_stalled();
        }
        self.ack_reply(packet_id, reason::SUCCESS, needs_pubrel);
    }

    fn wake_consumers(&mut self) {
        let consumers: Vec<i64> = lock(&self.state)
            .subscriptions
            .values()
            .filter_map(|i| i.consumer)
            .collect();
        for c in consumers {
            self.session.prompt_delivery(c);
        }
    }

    /// `removePacketIdFromCache`: removes `packet_id` from `publish_cache` or
    /// `pubrec_cache` in a committed transaction, awaiting storage completion
    /// so the journal delete is synced before replying or releasing state.
    async fn remove_packet_id_from_cache(
        &mut self,
        is_pubrec: bool,
        packet_id: i32,
        received_type: &str,
        cached_type: &str,
    ) -> Result<(), BrokerError> {
        let prefix = self.prefix();
        let tx = self.session.new_transaction();
        let result = (|| {
            let deleted = {
                let mut s = lock(&self.state);
                let cache = if is_pubrec {
                    s.pubrec_cache(&prefix)
                } else {
                    s.publish_cache(&prefix)
                };
                cache.remove_in(&self.session, packet_id, &tx)?
            };
            if !deleted {
                tracing::debug!(
                    "MQTT client {} sent {received_type} for packet {packet_id} but no corresponding {cached_type} was found in the cache",
                    self.client_id
                );
            }
            self.session.commit_tx(&tx)
        })();
        if let Err(e) = result {
            let _ = self.session.rollback_tx(&tx);
            return Err(e);
        }
        self.session
            .take_completion()
            .wait()
            .await
            .map_err(|e| BrokerError::new(ErrorType::IoError, e.to_string()))
    }

    /// Deliveries that found no packet ID free go back to their queues, to
    /// be delivered again now that one may be.
    fn retry_stalled(&mut self) {
        let stalled = std::mem::take(&mut lock(&self.state).stalled);
        for (consumer, message) in stalled {
            self.session.cancel_one(consumer, message, false);
        }
    }

    /// Releases the Receive Maximum slot a QoS 2 exchange held until PUBCOMP
    /// and wakes every subscription on the connection, since the freed slot
    /// can belong to any of them. A PUBCOMP whose packet ID holds no slot on
    /// this connection — a PUBREL retransmitted for a session resumed from the
    /// persisted PUBREC cache — releases nothing, so the quota cannot go
    /// negative and grant unearned credit.
    fn release_send_slot(&mut self, packet_id: i32) {
        let others = {
            let mut s = lock(&self.state);
            if !s.pubcomp_slots.remove(&packet_id) {
                return;
            }
            s.send_quota -= 1;
            s.subscriptions
                .values()
                .filter_map(|i| i.consumer)
                .collect::<Vec<_>>()
        };
        for c in others {
            self.session.prompt_delivery(c);
        }
    }

    fn ack_failed(&mut self, packet_id: i32, needs_pubrel: bool, tx: &TxRef, e: BrokerError) {
        let _ = self.session.rollback_tx(tx);
        tracing::warn!(
            "AMQ832001: MQTT client {} failed to acknowledge message: {}",
            self.client_id,
            e.message
        );
        self.ack_reply(packet_id, reason::PACKET_IDENTIFIER_NOT_FOUND, needs_pubrel);
    }

    fn ack_reply(&mut self, packet_id: i32, code: u8, needs_pubrel: bool) {
        if needs_pubrel {
            self.send_pub_reply(6, packet_id, code);
        } else {
            self.flush();
        }
    }

    /// `MQTTSession.stop`: the session closes; a clean or expiring session
    /// goes, and a failed client's will goes out unless it waits for its
    /// delay. False when the state was removed.
    async fn stop(&mut self, failure: bool, publish_will: bool) -> bool {
        // 5.0 3.14.2.1: a reason-0x04 DISCONNECT publishes the will as an
        // abnormal close would, though the session close itself is clean.
        let want_will = failure || publish_will;
        lock(&self.state).failed = want_will;
        self.shared.closed.store(true, Ordering::SeqCst);
        self.stop_subscriptions().await;
        self.session.set_started(false).await;
        self.session.close(failure).await;
        let (expiry, is_will, will_delay, cleanup_guard) = self.manager.detach_for_stop(
            &self.client_id,
            &self.state,
            self.version == Version::V5,
            self.clean,
        );
        let mut removed = false;
        if self.version == Version::V5 {
            if expiry == 0 {
                // A session that ends now sends its will whatever its delay.
                if is_will && want_will {
                    self.send_will_message().await;
                }
                if cleanup_guard.is_some() {
                    self.clean(false).await;
                    self.manager
                        .remove_session_state(&self.client_id, &self.state);
                }
                removed = true;
            } else if is_will && want_will && will_delay <= 0 {
                // No Will Delay Interval (5.0 3.1.3.2.2): the will goes now, not when the
                // session ends; the scan sends only delayed ones.
                self.send_will_message().await;
            }
        } else {
            if is_will && want_will {
                self.send_will_message().await;
            }
            if self.clean || expiry == 0 {
                if cleanup_guard.is_some() {
                    self.clean(false).await;
                    self.manager
                        .remove_session_state(&self.client_id, &self.state);
                }
                removed = true;
            }
        }
        self.flush();
        drop(cleanup_guard);
        !removed
    }
}

/// `sendToQueue`'s failures.
enum PublishError {
    Disconnect(u8),
    Other(BrokerError),
}

fn set_routing_type(message: &mut CoreMessage, t: RoutingType) {
    message.properties.insert(
        saranga_server::message::HDR_ROUTING_TYPE.into(),
        PropertyValue::Byte(t.to_byte()),
    );
}

/// `MQTTUtil.createServerMessage` with its body.
fn create_server_message(
    broker: &Broker,
    client_id: &str,
    address: &str,
    publish: &Publish,
) -> CoreMessage {
    let now = now_millis();
    let mut m = CoreMessage {
        message_id: broker.post_office().ids().next(),
        address: Some(address.into()),
        message_type: message_type::BYTES,
        timestamp: now,
        body: publish.payload.clone().into(),
        ..CoreMessage::default()
    };
    let p = &mut m.properties;
    let mut put = |k: &str, v: PropertyValue| p.insert(k.into(), v);
    put(
        util::MQTT_MESSAGE_RETAIN_KEY,
        PropertyValue::Bool(publish.retain),
    );
    put(
        util::MQTT_QOS_LEVEL_KEY,
        PropertyValue::Int(i32::from(publish.qos)),
    );
    put(
        util::CONNECTION_ID_PROPERTY,
        PropertyValue::String(client_id.into()),
    );
    let props = &publish.properties;
    if let Some(v) = props.int(prop::PAYLOAD_FORMAT_INDICATOR) {
        put(
            util::MQTT_PAYLOAD_FORMAT_INDICATOR_KEY,
            PropertyValue::Int(v),
        );
    }
    if let Some(v) = props.string(prop::RESPONSE_TOPIC) {
        put(
            util::MQTT_RESPONSE_TOPIC_KEY,
            PropertyValue::String(v.into()),
        );
    }
    if let Some(v) = props.binary(prop::CORRELATION_DATA) {
        put(
            util::MQTT_CORRELATION_DATA_KEY,
            PropertyValue::Bytes(v.to_vec()),
        );
    }
    // [MQTT-3.3.2-18] user properties keep their order in their names.
    let user = props.user_properties();
    if !user.is_empty() {
        put(
            util::MQTT_USER_PROPERTY_EXISTS_KEY,
            PropertyValue::Int(user.len() as i32),
        );
        for (i, (k, v)) in user.iter().enumerate() {
            put(
                &format!("{}{i}.{k}", util::MQTT_USER_PROPERTY_KEY_PREFIX),
                PropertyValue::String(v.as_str().into()),
            );
        }
    }
    if let Some(v) = props.string(prop::CONTENT_TYPE) {
        put(util::MQTT_CONTENT_TYPE_KEY, PropertyValue::String(v.into()));
    }
    if let Some(v) = props.int(prop::MESSAGE_EXPIRY_INTERVAL) {
        // A four-byte unsigned count of seconds.
        m.expiration = now + i64::from(v as u32) * 1000;
    }
    m
}

/// The connection's task state (`MQTTProtocolHandler` and
/// `MQTTConnectionManager`).
struct Conn {
    broker: Arc<Broker>,
    manager: Arc<StateManager>,
    settings: Settings,
    id: u64,
    client: Arc<ClientConnection>,
    remote: String,
    out: Arc<Outbound>,
    events: mpsc::UnboundedSender<Event>,
    control: mpsc::UnboundedSender<Control>,
    decoder: codec::Decoder,
    version: Option<Version>,
    client_id: Option<String>,
    client_id_assigned: bool,
    /// The connection TTL in milliseconds; -1 for none.
    ttl: i64,
    using_server_keep_alive: bool,
    core: Option<Core>,
    /// `MQTTSession.stopped`.
    stopped: bool,
    /// The connection is closing: nothing more is read.
    closing: bool,
    /// A DISCONNECT with reason 0x04 asked for the will to be published.
    disconnect_with_will: bool,
    /// What the queues tell the connection.
    events_rx: mpsc::UnboundedReceiver<Event>,
}

/// Serves an MQTT connection until it closes.
pub async fn serve(
    broker: Arc<Broker>,
    c: Accepted,
    manager: Arc<StateManager>,
    settings: Settings,
) {
    let remote = c.info.remote_address.clone();
    let client = Arc::new(
        ClientConnection::new(
            Transport::socket("MQTT", "MQTTConnection", c.peer, c.local),
            Arc::new(c.info),
            c.acceptor.prefixes.clone(),
        )
        .with_acceptor(&c.acceptor),
    );
    let _registered = broker.registry().add(&client);
    let failed = client.clone();
    let (mut rd, wr) = saranga_server::protocol::split(c.stream);
    let (out_tx, out_rx) = mpsc::unbounded_channel();
    let (direct, written) = DirectOut::new(&wr);
    let writability = Arc::new(Writability::of(&c.acceptor));
    let writer = tokio::spawn(write_loop(wr, out_rx, written, writability.clone()));
    let (events_tx, events_rx) = mpsc::unbounded_channel();
    let (control_tx, mut control_rx) = mpsc::unbounded_channel();
    // createConnectionEntry: the server's keep-alive until CONNECT says.
    let ttl = match settings.server_keep_alive {
        -1 | 0 => -1,
        k => i64::from(k) * util::KEEP_ALIVE_ADJUSTMENT,
    };
    let out = Arc::new(Outbound::new(
        out_tx,
        direct,
        writability,
        broker.clone(),
        client.clone(),
    ));
    let decoder_max_packet_size = if settings.maximum_packet_size > 0 {
        settings.maximum_packet_size as usize
    } else {
        util::MAX_PACKET_SIZE as usize
    };
    let mut conn = Conn {
        broker,
        manager,
        settings,
        id: NEXT_CONNECTION.fetch_add(1, Ordering::Relaxed),
        client,
        remote,
        out,
        events: events_tx,
        control: control_tx,
        decoder: codec::Decoder::with_max_packet_size(decoder_max_packet_size),
        version: None,
        client_id: None,
        client_id_assigned: false,
        ttl,
        using_server_keep_alive: false,
        core: None,
        stopped: false,
        closing: false,
        disconnect_with_will: false,
        events_rx,
    };
    let mut buf: Vec<u8> = Vec::with_capacity(8 * 1024);
    let mut last_read = tokio::time::Instant::now();
    saranga_server::protocol::unwinding(async {
        loop {
            // The connection TTL check (`FailureCheckAndFlushThread`); a TTL of
            // 0 fails a connection idle for one check period. Only bytes from
            // the client keep it alive (`checkDataReceived`), not what goes to
            // it meanwhile.
            let deadline = match conn.ttl {
                t if t < 0 => None,
                0 => Some(last_read + Duration::from_millis(2000)),
                t => Some(last_read + Duration::from_millis(t as u64)),
            };
            tokio::select! {
                // Management failed the connection: a failure, as if the
                // client had gone.
                () = failed.failed() => {
                    conn.disconnect(true).await;
                    break;
                }
                Some(event) = conn.events_rx.recv() => conn.on_event(event).await,
                Some(control) = control_rx.recv() => match control {
                    Control::TakeOver { done } => {
                        conn.taken_over().await;
                        let _ = done.send(());
                        break;
                    }
                    Control::Destroy => {
                        conn.disconnect(true).await;
                        break;
                    }
                },
                () = tokio::time::sleep_until(deadline.unwrap_or(last_read)),
                    if !conn.closing && deadline.is_some() =>
                {
                    tracing::warn!(
                        "AMQ222067: Connection failure has been detected: AMQ229014: Did not receive data from {} within the {}ms connection TTL. The connection will now be closed. [code=CONNECTION_TIMEDOUT]",
                        conn.remote, conn.ttl
                    );
                    conn.disconnect(true).await;
                    break;
                }
                read = rd.read_buf(&mut buf), if !conn.closing => match read {
                    // The client went without DISCONNECT: a failure.
                    Ok(0) | Err(_) => {
                        conn.disconnect(true).await;
                        break;
                    }
                    Ok(_) => {
                        last_read = tokio::time::Instant::now();
                        conn.process(&mut buf).await
                    }
                },
            }
            if conn.closing {
                break;
            }
        }
    })
    .await;
    // Acknowledgements the queues answered are finished; any answering
    // later find the channel closed and finish on their own.
    conn.events_rx.close();
    while let Ok(event) = conn.events_rx.try_recv() {
        if matches!(event, Event::Acked { .. } | Event::AckedAlone { .. }) {
            conn.on_event(event).await;
        }
    }
    if !conn.stopped {
        conn.disconnect(true).await;
    }
    conn.out.close();
    drop(conn);
    let _ = writer.await;
}

impl Conn {
    fn v5(&self) -> bool {
        self.version == Some(Version::V5)
    }

    fn encode_version(&self) -> Version {
        self.decoder.version.unwrap_or(Version::V3_1_1)
    }

    /// `sendToClient`.
    fn send(&mut self, bytes: Vec<u8>) {
        match &mut self.core {
            Some(core) => core.send(bytes),
            None => self.out.send(Completion::default(), Some(bytes)),
        }
    }

    fn send_disconnect(&mut self, code: u8) {
        let bytes = codec::disconnect(self.encode_version(), code);
        self.send(bytes);
    }

    fn send_connack(&mut self, code: u8, session_present: bool, properties: &Properties) {
        // [MQTT-3.2.2-4], [MQTT-3.2.2-6]
        let present = session_present && code == reason::SUCCESS;
        let bytes = codec::connack(self.encode_version(), present, code, properties);
        self.send(bytes);
    }

    /// Decodes and handles each whole packet.
    async fn process(&mut self, buf: &mut Vec<u8>) {
        while !self.closing {
            let Some(decoded) = self.decoder.decode(buf) else {
                return;
            };
            match decoded {
                Err(e) => {
                    tracing::debug!("Disconnecting client due to message decoding failure. {e}");
                    match e {
                        codec::DecodeError::PacketTooLarge { connect_version } => {
                            if connect_version == Some(Version::V5) {
                                let bytes = codec::connack(
                                    Version::V5,
                                    false,
                                    reason::PACKET_TOO_LARGE,
                                    &Properties::default(),
                                );
                                self.send(bytes);
                            } else if self.v5() {
                                self.send_disconnect(reason::PACKET_TOO_LARGE);
                            }
                        }
                        codec::DecodeError::Malformed(_) => {
                            if self.v5() {
                                self.send_disconnect(reason::MALFORMED_PACKET);
                            }
                        }
                    }
                    self.disconnect(true).await;
                }
                // Management closed the session (`closeSessionWithID`).
                Ok(packet) if self.core.as_ref().is_some_and(|c| c.session.is_closed()) => {
                    let client_id = self.core.as_ref().map(|c| c.client_id.clone());
                    tracing::debug!(
                        "Unable to handle MQTT packet [{}] from {}. Internal session is closed.",
                        packet.name(),
                        client_id.as_deref().unwrap_or("null")
                    );
                    if self.v5() {
                        self.send_disconnect(reason::IMPLEMENTATION_SPECIFIC_ERROR);
                    }
                    self.disconnect(true).await;
                }
                Ok(mut packet) => {
                    if let Some(v) = self.decoder.version {
                        self.out.set_version(v);
                    }
                    if let Some(by) = self.broker.interceptors().invoke_incoming(
                        &mut packet,
                        &self.client,
                        Log::Server,
                    ) {
                        tracing::debug!(
                            "Interceptor {by} rejected MQTT control packet: {}",
                            packet.name()
                        );
                        self.disconnect(true).await;
                        continue;
                    }
                    match packet {
                        Packet::PingReq => self.send(codec::pingresp()),
                        packet => self.act(packet).await,
                    }
                }
            }
        }
    }

    /// `act`.
    async fn act(&mut self, packet: Packet) {
        let name = packet.name();
        let result = match packet {
            Packet::Connect(c) => {
                self.handle_connect(*c).await;
                Ok(())
            }
            Packet::Disconnect { reason, properties } => {
                if let Some(v) = properties.int(prop::SESSION_EXPIRY_INTERVAL)
                    && let Some(core) = &mut self.core
                {
                    let original = lock(&core.state).client_session_expiry_interval;
                    if original == 0 && v != 0 {
                        if self.v5() {
                            self.send_disconnect(reason::PROTOCOL_ERROR);
                        }
                        self.disconnect(true).await;
                        return;
                    }
                    // A retained session keeps its revised expiry across a
                    // restart: persist the new interval now, while the session
                    // is still open. An expiry of 0 ends the session, so stop()
                    // removes its record instead.
                    let persist = {
                        let mut st = lock(&core.state);
                        st.client_session_expiry_interval = v;
                        v as u32 > 0 && st.stored
                    };
                    if persist && let Err(e) = core.store_durable_state() {
                        tracing::warn!("{}", e.message);
                    }
                }
                // 5.0 3.14.2.1: reason 0x04 is a clean disconnect that still
                // asks for the will to be published.
                self.disconnect_with_will = reason == reason::DISCONNECT_WITH_WILL;
                self.disconnect(false).await;
                Ok(())
            }
            // Enhanced authentication is not implemented.
            Packet::Auth { .. } => Ok(()),
            Packet::ConnAck { .. }
            | Packet::SubAck { .. }
            | Packet::UnsubAck { .. }
            | Packet::PingResp
            | Packet::PingReq => {
                self.disconnect(true).await;
                Ok(())
            }
            other => match self.core.is_some() {
                true => self.handle(other).await,
                // The session does not exist yet.
                false => Err(Failure::Error("session is null".into())),
            },
        };
        if let Some(core) = &mut self.core {
            core.flush();
        }
        match result {
            Ok(()) => {}
            Err(Failure::Disconnect(code)) => {
                if self.v5() {
                    self.send_disconnect(code);
                }
                self.disconnect(true).await;
            }
            Err(Failure::Error(e)) => {
                tracing::error!(
                    "AMQ834002: Error processing MQTT packet; client ID: {}; packet: {name}; {e}",
                    self.client_id.as_deref().unwrap_or("null")
                );
                // A connection the broker failed is closed already
                // (`MQTTConnection.fail`): nothing more reaches the client.
                if self.v5() && self.client.cause().is_none() {
                    self.send_disconnect(reason::IMPLEMENTATION_SPECIFIC_ERROR);
                }
                self.disconnect(true).await;
            }
        }
    }

    /// The packets of a connected session.
    async fn handle(&mut self, packet: Packet) -> Handled {
        let max_packet_size = self.settings.maximum_packet_size;
        let core = self.core.as_mut().expect("connected");
        let broker = core.broker();
        let prefix = core.prefix();
        match packet {
            Packet::Publish(p) => {
                if core.version == Version::V5
                    && max_packet_size != -1
                    && 1 + util::variable_byte_integer_size(i64::from(p.remaining_length))
                        + i64::from(p.remaining_length)
                        > i64::from(max_packet_size)
                {
                    return Err(Failure::Disconnect(reason::PACKET_TOO_LARGE));
                }
                if p.qos == 2
                    && lock(&core.state)
                        .publish_cache(&prefix)
                        .contains(&broker, p.packet_id)
                {
                    let mut code = reason::SUCCESS;
                    if p.dup {
                        tracing::info!(
                            "AMQ834017: Ignoring duplicate MQTT QoS2 PUBLISH (DUP flag set); packet ID: {}; client ID: {}. Expected reuse of an in-flight packet ID.",
                            p.packet_id,
                            core.client_id
                        );
                    } else {
                        tracing::warn!(
                            "AMQ834009: Ignoring duplicate MQTT QoS2 PUBLISH (DUP flag not set); packet ID: {}; client ID: {}. Unexpected reuse of an in-flight packet ID.",
                            p.packet_id,
                            core.client_id
                        );
                        if core.version == Version::V5
                            && self.settings.reject_unexpected_duplicate_packet_id
                        {
                            code = reason::PACKET_IDENTIFIER_IN_USE;
                        }
                    }
                    core.send_pub_reply(5, p.packet_id, code);
                    return Ok(());
                }
                match core.send_to_queue(p, false).await {
                    Ok(()) => Ok(()),
                    Err(PublishError::Disconnect(code)) => Err(Failure::Disconnect(code)),
                    Err(PublishError::Other(e)) => Err(e.into()),
                }
            }
            Packet::PubAck { packet_id, .. } => {
                core.acknowledge_delivery(packet_id, false).await;
                Ok(())
            }
            Packet::PubRec { packet_id, reason } => {
                if reason >= 0x80 {
                    core.acknowledge_delivery(packet_id, false).await;
                } else if lock(&core.state)
                    .pubrec_cache(&prefix)
                    .contains(&broker, packet_id)
                {
                    core.send_pub_reply(6, packet_id, reason::SUCCESS);
                } else {
                    core.acknowledge_delivery(packet_id, true).await;
                }
                Ok(())
            }
            Packet::PubRel { packet_id, .. } => {
                core.remove_packet_id_from_cache(false, packet_id, "PUBREL", "PUBLISH")
                    .await?;
                core.send_pub_reply(7, packet_id, reason::SUCCESS);
                Ok(())
            }
            Packet::PubComp { packet_id, .. } => {
                core.remove_packet_id_from_cache(true, packet_id, "PUBCOMP", "PUBREC")
                    .await?;
                // [MQTT] 4.9: the QoS 2 slot is held until PUBCOMP. Release it
                // now and wake any subscription waiting for a slot — but only
                // if this connection actually reserved the slot (see
                // `release_send_slot`).
                core.release_send_slot(packet_id);
                // The packet ID is free now: a delivery that found none goes
                // again.
                core.retry_stalled();
                Ok(())
            }
            Packet::Subscribe {
                packet_id,
                properties,
                subscriptions,
            } => {
                let id = properties.int(prop::SUBSCRIPTION_IDENTIFIER);
                let codes = core.add_subscriptions(subscriptions, id).await?;
                let bytes = codec::suback(core.version, packet_id, &codes);
                core.send(bytes);
                Ok(())
            }
            Packet::Unsubscribe {
                packet_id,
                properties,
                topics,
            } => {
                let codes = core.remove_subscriptions(&topics, true, true).await;
                let bytes = codec::unsuback(core.version, packet_id, &properties, &codes);
                core.send(bytes);
                Ok(())
            }
            _ => Ok(()),
        }
    }

    async fn on_event(&mut self, event: Event) {
        if matches!(event, Event::Acked { .. })
            && let Some(core) = &self.core
        {
            core.shared.acks_waiting.fetch_sub(1, Ordering::SeqCst);
        }
        let Some(core) = &mut self.core else {
            // The session went before the queue answered.
            match event {
                Event::AckedAlone { pending, result } => pending.finish_alone(result),
                Event::Acked {
                    pending, result, ..
                } => pending.finish_alone(result),
                _ => {}
            }
            return;
        };
        match event {
            Event::Ack { consumer, message } => {
                let events = self.events.clone();
                let sent = core.session.acknowledge_then(
                    consumer,
                    message,
                    true,
                    move |pending, result| {
                        if let Err(mpsc::error::SendError(Event::AckedAlone { pending, result })) =
                            events.send(Event::AckedAlone { pending, result })
                        {
                            pending.finish_alone(result);
                        }
                    },
                );
                if let Err(e) = sent {
                    tracing::debug!("{}", e.message);
                }
            }
            Event::AckedAlone { pending, result } => {
                if let Err(e) = core.session.acknowledged(pending, result) {
                    tracing::debug!("{}", e.message);
                }
            }
            Event::Acked {
                packet_id,
                needs_pubrel,
                consumer,
                tx,
                pending,
                result,
            } => core.acked(packet_id, needs_pubrel, consumer, tx, pending, result),
            Event::Cancel { consumer, message } => {
                core.session.cancel_one(consumer, message, false)
            }
            Event::Discard { packet_id } => core.acknowledge_delivery(packet_id, false).await,
            Event::Disconnect { consumer } => core.session.close_consumer(consumer, false).await,
            // `ServerSessionImpl.close(failed = true)`: the client is not
            // told (`MQTTSessionCallback` has no close) until it sends a
            // packet, which disconnects it (AMQ834015).
            Event::CloseSession { name } if core.session.name() == name => {
                core.session.close(true).await;
            }
            Event::CloseSession { .. } => {}
            Event::Reclaim => core.reclaim().await,
            Event::RetryStalled => core.retry_stalled(),
        }
        core.flush();
    }

    /// `handleConnect`.
    async fn handle_connect(&mut self, connect: codec::Connect) {
        if self.core.is_some() {
            // A second CONNECT: Artemis's link stealing takes the
            // connection's own session over.
            if self.v5() {
                self.send_disconnect(reason::SESSION_TAKEN_OVER);
            }
            self.disconnect(false).await;
            return;
        }
        self.version = Some(connect.version);
        let mut client_id = connect.client_id.clone();
        // validateClientID: [MQTT-3.1.3-6], [MQTT-3.1.3-7], [MQTT-3.1.3-8]
        if client_id.is_empty() {
            if connect.clean_start {
                client_id = uuid::Uuid::new_v4().to_string();
                self.client_id_assigned = true;
            } else {
                self.invalid_client_id().await;
                return;
            }
        }
        self.client_id = Some(client_id.clone());
        self.client.set_client_id(Some(client_id.clone()));
        let password = connect
            .password
            .as_ref()
            .map(|p| String::from_utf8_lossy(p).into_owned());
        let username = connect.username.clone();
        let authenticated = match self.validate_user(username.clone(), password.clone()).await {
            Ok(a) => a,
            Err(()) => return,
        };
        if !self.link_stealing(&client_id).await {
            return;
        }
        // Routed after the login, which a role key needs.
        if let Some(router) = self.client.router().map(str::to_owned) {
            let user = authenticated
                .validated_user
                .clone()
                .or_else(|| username.clone());
            if !self
                .route(&router, &client_id, user.as_deref(), &authenticated)
                .await
            {
                return;
            }
        }
        self.calculate_keep_alive(&connect);
        self.connect(connect, client_id, username, password, authenticated)
            .await;
    }

    /// `MQTTRoutingHandler.route`: false when the connection was refused
    /// (`USE_ANOTHER_SERVER` or `SERVER_UNAVAILABLE`) or redirected
    /// (`USE_ANOTHER_SERVER` with the target as the server reference),
    /// and closed.
    async fn route(
        &mut self,
        router: &str,
        client_id: &str,
        username: Option<&str>,
        authenticated: &Authenticated,
    ) -> bool {
        use saranga_server::routing::{Request, Routed, TargetResult};
        let routed = saranga_server::routing::route(
            &self.broker,
            router,
            &Request {
                connection: &self.client,
                client_id: Some(client_id),
                username,
                subject: authenticated.subject.as_deref(),
            },
        )
        .await;
        let (code, properties) = match routed {
            Routed::Local => return true,
            // `refuse` of a missing result: the packet's failure.
            Routed::NotFound(_) => {
                tracing::error!(
                    "AMQ834002: Error processing MQTT packet; client ID: {client_id}; packet: CONNECT; Cannot invoke \"org.apache.activemq.artemis.core.server.routing.targets.TargetResult.getStatus()\" because the return value of \"org.apache.activemq.artemis.core.protocol.mqtt.MQTTRoutingContext.getResult()\" is null"
                );
                if self.v5() {
                    self.send_disconnect(reason::IMPLEMENTATION_SPECIFIC_ERROR);
                }
                self.disconnect(true).await;
                return false;
            }
            Routed::Refused { result, .. } => match result {
                TargetResult::RefusedUseAnother => {
                    (reason::USE_ANOTHER_SERVER, Properties::default())
                }
                _ => (reason::SERVER_UNAVAILABLE, Properties::default()),
            },
            Routed::Redirect { target, .. } => {
                let (host, port) = target.host_port();
                let mut properties = Properties::default();
                properties.add(
                    codec::prop::SERVER_REFERENCE,
                    codec::Value::Str(format!("{host}:{port}")),
                );
                (reason::USE_ANOTHER_SERVER, properties)
            }
        };
        self.send_connack(code, false, &properties);
        self.disconnect(true).await;
        false
    }

    async fn invalid_client_id(&mut self) {
        let code = if self.v5() {
            reason::CLIENT_IDENTIFIER_NOT_VALID
        } else {
            reason::IDENTIFIER_REJECTED_3
        };
        self.send_connack(code, false, &Properties::default());
        self.disconnect(true).await;
    }

    /// `validateUser`: a refused login gets its CONNACK, then the
    /// connection closes. Login modules may block, so they run off the
    /// task.
    async fn validate_user(
        &mut self,
        username: Option<String>,
        password: Option<String>,
    ) -> Result<Authenticated, ()> {
        let Some(store) = self.broker.security().cloned() else {
            return Ok(Authenticated::default());
        };
        let info = self.client.security_info();
        let result = tokio::task::spawn_blocking(move || {
            store.authenticate(username.as_deref(), password.as_deref(), &info)
        })
        .await;
        match result {
            Ok(Ok(a)) => Ok(a),
            _ => {
                let code = if self.v5() {
                    reason::BAD_USER_NAME_OR_PASSWORD
                } else {
                    reason::NOT_AUTHORIZED_3
                };
                self.send_connack(code, false, &Properties::default());
                self.disconnect(true).await;
                Err(())
            }
        }
    }

    /// `handleLinkStealing` ([MQTT-3.1.4-2]): false when this connection is
    /// refused.
    ///
    /// The ID is claimed (checked and registered) in one step, so of two
    /// connects racing for it one takes the other over in turn, rather than
    /// both taking over the same connection and both staying.
    async fn link_stealing(&mut self, client_id: &str) -> bool {
        let claimed = self.manager.claim_connected_client(
            client_id,
            ConnectedClient {
                connection: self.id,
                control: self.control.clone(),
            },
            self.settings.allow_link_stealing,
        );
        if let state::Claim::Free = claimed {
            return true;
        }
        if let state::Claim::Replaced(existing) = claimed {
            let (done, wait) = oneshot::channel();
            if existing.control.send(Control::TakeOver { done }).is_ok() {
                let _ = tokio::time::timeout(Duration::from_secs(30), wait).await;
            }
            tracing::debug!(
                "Existing MQTT session closed due to incoming session from {} with the same client ID: {client_id}",
                self.remote
            );
            // Another connect took the ID meanwhile: its takeover, queued
            // for this connection, closes it next.
            self.manager.is_client_connected(client_id, self.id)
        } else {
            if self.v5() {
                self.send_disconnect(reason::UNSPECIFIED_ERROR);
            }
            tracing::debug!(
                "Incoming MQTT session from {} closed due to existing session with the same client ID: {client_id}",
                self.remote
            );
            // Stopped first, so closing does not touch the other session.
            self.stopped = true;
            self.closing = true;
            false
        }
    }

    /// Another connection took the client ID.
    async fn taken_over(&mut self) {
        if self.v5() {
            self.send_disconnect(reason::SESSION_TAKEN_OVER);
        }
        // 5.0 3.1.4: a takeover is not a clean disconnect, so an immediate
        // will is published. A delayed will is cancelled when the taking-over
        // CONNECT resumes the session (it resets `failed`).
        self.disconnect_with_will = true;
        self.disconnect(false).await;
    }

    /// `calculateKeepAlive`: the client's keep-alive unless the server's
    /// is lower, one and a half times over ([MQTT-3.1.2-22]).
    fn calculate_keep_alive(&mut self, connect: &codec::Connect) {
        let server = self.settings.server_keep_alive;
        let client = i32::from(connect.keep_alive);
        if server == -1 || (client <= server && client != 0) {
            self.ttl = i64::from(client) * util::KEEP_ALIVE_ADJUSTMENT;
        } else {
            self.using_server_keep_alive = true;
        }
    }

    /// `MQTTConnectionManager.connect`.
    async fn connect(
        &mut self,
        connect: codec::Connect,
        client_id: String,
        username: Option<String>,
        password: Option<String>,
        authenticated: Authenticated,
    ) {
        let version = connect.version;
        if version == Version::V5 && connect.properties.has(prop::AUTHENTICATION_METHOD) {
            self.send_connack(
                reason::BAD_AUTHENTICATION_METHOD,
                false,
                &Properties::default(),
            );
            self.disconnect(true).await;
            return;
        }
        // The Netty codec's "clean session" is 5's "clean start" too.
        let clean_start = connect.clean_start;
        // Attaching marks the state attached under the states-map lock, so the
        // session scan cannot expire this session between the lookup and the
        // attach; and waits for a cleanup of the client's expired session
        // still under way, which would otherwise delete what this one makes.
        let (state, session_present, previous) = loop {
            match self.manager.attach_session(&client_id) {
                Ok(attached) => break attached,
                Err(mut cleaning) => {
                    let _ = cleaning.changed().await;
                }
            }
        };
        drop(previous);
        let mut session = ServerSession::new(
            self.broker.clone(),
            self.client.clone(),
            SessionOptions {
                name: uuid::Uuid::new_v4().to_string(),
                username,
                password,
                xa: false,
                auto_commit_sends: false,
                auto_commit_acks: false,
                pre_acknowledge: false,
                default_address: None,
            },
            authenticated,
        );
        let (events, name) = (self.events.clone(), session.name().to_owned());
        session.entry().set_closer(Box::new(move |_force| {
            let _ = events.send(Event::CloseSession { name: name.clone() });
        }));
        session.set_started(true).await;
        let props = &connect.properties;
        let receive_maximum = if version == Version::V5 {
            props.int(prop::RECEIVE_MAXIMUM).unwrap_or(-1)
        } else {
            -1
        };
        let shared = Arc::new(Shared {
            out: self.out.clone(),
            events: self.events.clone(),
            state: state.clone(),
            manager: self.manager.clone(),
            version,
            client_id: client_id.clone(),
            wildcard: *self.broker.post_office().wildcard(),
            consumer_qos: Mutex::default(),
            receive_maximum,
            default_max_in_flight: self.settings.default_maximum_in_flight,
            closed: AtomicBool::new(false),
            acks_waiting: AtomicUsize::new(0),
        });
        let mut core = Core {
            session,
            state: state.clone(),
            manager: self.manager.clone(),
            version,
            clean: false,
            settings: self.settings.clone(),
            shared,
            subscriptions_started: false,
            client_id: client_id.clone(),
            sender: None,
        };
        if clean_start {
            // [MQTT-3.1.2-6] the previous session goes.
            core.clean(true).await;
            core.clean = true;
        }
        {
            // Each CONNECT sets the will afresh: a resumed session keeps
            // none of its last connection's.
            let mut s = lock(&state);
            s.is_will = false;
            s.will = crate::state::Will::default();
            s.will_status = WillStatus::NotSent;
            s.will_generation += 1;
        }
        if let Some(will) = &connect.will {
            let mut s = lock(&state);
            s.is_will = true;
            s.will.message = Some(will.message.clone());
            s.will.qos = will.qos;
            s.will.retain = will.retain;
            s.will.topic = will.topic.clone();
            s.will_status = WillStatus::NotSent;
            if version == Version::V5 {
                if let Some(d) = will.properties.int(prop::WILL_DELAY_INTERVAL) {
                    s.will.delay_interval = i64::from(d as u32);
                }
                let user = will.properties.user_properties();
                if !user.is_empty() {
                    s.will.user_properties = Some(user.to_vec());
                }
                // Keep the will's publication properties so the will PUBLISH
                // carries them; its Message Expiry Interval starts counting
                // when the will is published, not at CONNECT.
                s.will.message_expiry_interval = will.properties.int(prop::MESSAGE_EXPIRY_INTERVAL);
                s.will.payload_format_indicator =
                    will.properties.int(prop::PAYLOAD_FORMAT_INDICATOR);
                s.will.content_type = will
                    .properties
                    .string(prop::CONTENT_TYPE)
                    .map(str::to_owned);
                s.will.response_topic = will
                    .properties
                    .string(prop::RESPONSE_TOPIC)
                    .map(str::to_owned);
                s.will.correlation_data = will
                    .properties
                    .binary(prop::CORRELATION_DATA)
                    .map(<[u8]>::to_vec);
            }
        }
        let connack_properties = {
            let mut s = lock(&state);
            if version == Version::V5 {
                s.client_session_expiry_interval =
                    props.int(prop::SESSION_EXPIRY_INTERVAL).unwrap_or(0);
                s.client_max_packet_size = props.int(prop::MAXIMUM_PACKET_SIZE).unwrap_or(0) as u32;
                s.client_topic_alias_maximum = props.int(prop::TOPIC_ALIAS_MAXIMUM);
                self.connack_properties(&client_id)
            } else {
                s.client_session_expiry_interval = if clean_start {
                    0
                } else {
                    self.settings.default_session_expiry_interval
                };
                Properties::default()
            }
        };
        // Any nonzero interval is kept (an unsigned count of seconds, or -1
        // for never); only 0, expire-on-disconnect, is not.
        let expiry = lock(&state).client_session_expiry_interval;
        if expiry as u32 > 0
            && let Err(e) = core.store_durable_state()
        {
            tracing::warn!("{}", e.message);
        }
        self.core = Some(core);
        self.send_connack(
            reason::SUCCESS,
            session_present && !clean_start,
            &connack_properties,
        );
        // [MQTT-3.2.0-1] the session starts after its CONNACK.
        let core = self.core.as_mut().expect("just set");
        if let Err(e) = core.start_subscriptions().await {
            tracing::error!("AMQ834001: Error disconnecting client. {}", e.message);
            self.disconnect(true).await;
        }
    }

    /// `getConnackProperties`.
    fn connack_properties(&self, client_id: &str) -> Properties {
        let mut p = Properties::default();
        if self.client_id_assigned {
            p.add(
                prop::ASSIGNED_CLIENT_IDENTIFIER,
                Value::Str(client_id.to_owned()),
            );
        }
        if self.settings.topic_alias_maximum != -1 {
            p.add_int(prop::TOPIC_ALIAS_MAXIMUM, self.settings.topic_alias_maximum);
        }
        if self.using_server_keep_alive {
            p.add_int(prop::SERVER_KEEP_ALIVE, self.settings.server_keep_alive);
        }
        if self.settings.maximum_packet_size != -1 {
            p.add_int(prop::MAXIMUM_PACKET_SIZE, self.settings.maximum_packet_size);
        }
        p
    }

    /// `MQTTConnectionManager.disconnect`: the session stops, the
    /// connection closes, and the client is no longer connected.
    async fn disconnect(&mut self, failure: bool) {
        self.closing = true;
        if self.stopped {
            return;
        }
        self.stopped = true;
        // Acknowledgements answered after the session went would finish
        // without their transaction (the PUBREC cache entry, the deleted
        // packet ID record): as Artemis commits it with the acknowledgement,
        // their answers are handled first, and what came with them.
        while self
            .core
            .as_ref()
            .is_some_and(|c| c.shared.acks_waiting.load(Ordering::SeqCst) > 0)
        {
            match tokio::time::timeout(Duration::from_secs(10), self.events_rx.recv()).await {
                Ok(Some(event)) => Box::pin(self.on_event(event)).await,
                _ => break,
            }
        }
        let will = self.disconnect_with_will;
        self.disconnect_with_will = false;
        if let Some(mut core) = self.core.take() {
            let state = core.state.clone();
            let kept = core.stop(failure, will).await;
            if kept {
                // The state keeps the session for a delayed will and expiry.
                lock(&state).session = Some(Box::new(core));
            }
        }
        if let Some(id) = &self.client_id {
            self.manager.remove_connected_client(id, self.id);
        }
    }
}

/// The scan found a disconnected client's will delay over. The session is
/// taken only if that will (`generation`) is still due: while the scan
/// published others, the client may have connected again, set a new will
/// and gone, and that one waits for its own delay.
pub async fn send_detached_will(state: &StateRef, generation: u64) {
    let core = {
        let mut s = lock(state);
        if s.will_generation != generation || !s.will_due(now_millis()) {
            return;
        }
        s.session.take()
    };
    let Some(mut core) = core else {
        return;
    };
    core.send_will_message().await;
    state::wait(core.session.take_completion()).await;
    let mut s = lock(state);
    if s.session.is_none() && !s.attached {
        s.session = Some(core);
    }
}

/// The scan found a disconnected client's session expired: its will goes
/// if it failed, and its subscriptions go.
pub async fn expire_detached(manager: &StateManager, state: &StateRef) {
    let (core, send_will, client_id) = {
        let mut s = lock(state);
        (
            s.session.take(),
            s.is_will && !s.attached && s.failed,
            s.client_id().to_owned(),
        )
    };
    let Some(mut core) = core else {
        // Restored from the session store and not connected since: no
        // connection to clean up through, so the broker does it.
        clean_restored(manager, state, &client_id).await;
        return;
    };
    if send_will {
        core.send_will_message().await;
    }
    core.clean(false).await;
    state::wait(core.session.take_completion()).await;
}

/// `MQTTSession.clean` for a session with no connection: its subscription
/// queues, packet ID correlations and stored record go.
async fn clean_restored(manager: &StateManager, state: &StateRef, client_id: &str) {
    let Some(broker) = manager.broker() else {
        return;
    };
    let po = broker.post_office();
    let wildcard = *po.wildcard();
    let topics: Vec<String> = lock(state).subscriptions.keys().cloned().collect();
    for topic in &topics {
        if util::is_shared(topic) && !topic[util::SHARED_SUBSCRIPTION_PREFIX.len()..].contains('/')
        {
            continue;
        }
        let name = util::core_queue(topic, client_id, &wildcard);
        let Some(queue) = po.queue(&name) else {
            continue;
        };
        if queue.config().configuration_managed {
            // Emptied in place of a delete, and only when it would be
            // deleted: no other member or consumer is on it.
            if queue.consumer_count() == 0 {
                queue.delete_matching(None).await;
            }
        } else if !util::is_shared(topic) || queue.consumer_count() == 0 {
            let address = queue.config().address.clone();
            match po.delete_queue_reporting(&name, true).await {
                Ok(durable) => {
                    if po.address_auto_deletable(&address, durable) {
                        po.remove_address(&address);
                    }
                }
                Err(e) => tracing::error!("AMQ834000: Error removing subscription. {}", e.message),
            }
        }
    }
    manager.correlations.clear(&broker, client_id);
    lock(state).clear(&broker, &manager.internal_prefix);
    manager.remove_durable_state(client_id).await;
}
