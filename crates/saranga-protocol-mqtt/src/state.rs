//! What MQTT keeps between connections: `MQTTStateManager`,
//! `MQTTSessionState`, `SubscriptionItem`, `PacketIdCache` and the
//! journalled packet-ID map (`JournalHashMap` of `PacketIdCorrelationKey`).

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, MutexGuard, Weak};

use saranga_buffer::{JString, PropertyValue, Reader, SimpleString, Writer};
use saranga_message::CoreMessage;
use saranga_server::duplicate::CacheRef;
use saranga_server::message::now_millis;
use saranga_server::queue::Queue;
use saranga_server::session::{Completion, ServerSession};
use saranga_server::storage::Pending;
use saranga_server::transaction::TxRef;
use saranga_server::{Broker, BrokerError};
use tokio::sync::{mpsc, oneshot};

use crate::codec::SubscriptionOption;
use crate::util::{self, MQTT_SESSION_STORE, MQTT_WILDCARD, TWO_BYTE_INT_MAX};

/// `JournalRecordIds.MQTT_PACKET_ID_CORRELATION`.
pub const MQTT_PACKET_ID_CORRELATION: u8 = 54;

pub fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// `MqttTopicSubscription`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TopicSubscription {
    pub filter: String,
    pub option: SubscriptionOption,
}

/// `SubscriptionItem`: a subscription, its identifier and the consumer
/// reading its queue while the client is connected.
#[derive(Debug, Clone)]
pub struct SubscriptionItem {
    pub subscription: TopicSubscription,
    pub id: Option<i32>,
    /// The topic filter, without any share, that identifier matching uses;
    /// set only once the subscription has an identifier.
    address: Option<String>,
    pub consumer: Option<i64>,
}

impl SubscriptionItem {
    pub fn new(subscription: TopicSubscription, id: Option<i32>, consumer: Option<i64>) -> Self {
        let mut item = Self {
            subscription: subscription.clone(),
            id: None,
            address: None,
            consumer,
        };
        item.set(subscription, id, true);
        item
    }

    /// `update`.
    pub fn update(&mut self, subscription: TopicSubscription, id: Option<i32>) {
        self.set(subscription, id, false);
    }

    fn set(&mut self, subscription: TopicSubscription, id: Option<i32>, first: bool) {
        if let Some(new_id) = id
            && Some(new_id) != self.id
            && (self.address.is_none() || first || self.subscription.filter != subscription.filter)
        {
            self.address = Some(util::decompose_shared(&subscription.filter).1.to_owned());
        }
        self.subscription = subscription;
        self.id = id;
    }

    /// `getMatchingId`: the identifier, if the topic matches the filter.
    pub fn matching_id(&self, topic: &str) -> Option<i32> {
        let id = self.id?;
        let address = self.address.as_deref()?;
        MQTT_WILDCARD.matches(topic, address).then_some(id)
    }
}

/// `WillStatus`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WillStatus {
    NotSent,
    Sent,
    Sending,
}

/// A will message, as CONNECT gave it.
#[derive(Debug, Clone, Default)]
pub struct Will {
    pub message: Option<Vec<u8>>,
    pub topic: Option<String>,
    pub qos: u8,
    pub retain: bool,
    pub delay_interval: i64,
    pub user_properties: Option<Vec<(String, String)>>,
    /// The MQTT 5 will publication properties, kept so the will PUBLISH
    /// carries them and its Message Expiry Interval starts when it is sent.
    pub message_expiry_interval: Option<i32>,
    pub payload_format_indicator: Option<i32>,
    pub content_type: Option<String>,
    pub response_topic: Option<String>,
    pub correlation_data: Option<Vec<u8>>,
}

/// `CoreDeliveryInfo`: the consumer an in-flight packet ID came from and
/// the message it carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoreDeliveryInfo {
    pub consumer_id: i64,
    pub key: CorrelationKey,
}

/// `PacketIdCorrelationKey`: a message as delivered through one subscription
/// queue.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CorrelationKey {
    pub message_id: i64,
    pub queue_name: SimpleString,
}

/// `PacketIdCache`: QoS 2 packet IDs in a duplicate-ID cache named
/// `<internal prefix>mqtt.qos.<publish|pubrec>.<client>`, so they survive a
/// restart.
#[derive(Clone)]
pub struct PacketIdCache {
    name: String,
    cache: Option<CacheRef>,
}

impl PacketIdCache {
    fn new(prefix: &str, client_id: &str, kind: &str) -> Self {
        Self {
            name: format!("{prefix}mqtt.qos.{kind}.{client_id}"),
            cache: None,
        }
    }

    /// `check`: the cache, if it exists; looking it up must not create it.
    fn check(&mut self, broker: &Broker) -> Option<&CacheRef> {
        let po = broker.post_office();
        if self.cache.is_none() && po.duplicate_cache_exists(&self.name) {
            self.cache = Some(po.named_duplicate_cache(&self.name, TWO_BYTE_INT_MAX));
        }
        self.cache.as_ref()
    }

    /// `add`, in `tx`.
    pub fn add(
        &mut self,
        session: &ServerSession,
        packet_id: i32,
        tx: &TxRef,
    ) -> Result<(), BrokerError> {
        let cache = self.cache.get_or_insert_with(|| {
            session
                .broker()
                .post_office()
                .named_duplicate_cache(&self.name, TWO_BYTE_INT_MAX)
        });
        session.add_duplicate_in(tx, cache, util::int_to_bytes(packet_id))
    }

    pub fn contains(&mut self, broker: &Broker, packet_id: i32) -> bool {
        self.check(broker).is_some_and(|c| {
            saranga_server::duplicate::lock(c).contains(&util::int_to_bytes(packet_id))
        })
    }

    /// `remove(packetId, tx)`: removes `packet_id` as part of `tx`. Returns
    /// whether it was present.
    pub fn remove_in(
        &mut self,
        session: &ServerSession,
        packet_id: i32,
        tx: &TxRef,
    ) -> Result<bool, BrokerError> {
        let Some(cache) = self.check(session.broker()) else {
            return Ok(false);
        };
        session.remove_duplicate_in(tx, cache, &util::int_to_bytes(packet_id))
    }

    /// `getPacketIds`, oldest first.
    pub fn packet_ids(&mut self, broker: &Broker) -> Vec<i32> {
        self.check(broker)
            .map(|c| {
                saranga_server::duplicate::lock(c)
                    .entries()
                    .into_iter()
                    .map(|(id, _)| util::bytes_to_int(&id))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// `clear`: the cache and its records go.
    fn clear(&mut self, broker: &Broker) {
        broker.post_office().delete_duplicate_cache(&self.name);
        self.cache = None;
    }
}

/// `MQTTSessionState`: one client ID's session, connected or not.
pub struct SessionState {
    client_id: String,
    pub subscriptions: HashMap<String, SubscriptionItem>,
    pub publish_cache: Option<PacketIdCache>,
    pub pubrec_cache: Option<PacketIdCache>,
    pub attached: bool,
    pub disconnected_time: i64,
    /// The last packet ID handed out (`PacketIdGenerator`).
    current_packet_id: i32,
    pub client_session_expiry_interval: i32,
    pub is_will: bool,
    pub will: Will,
    pub will_status: WillStatus,
    /// Which will `will` and `will_status` are: set afresh by each CONNECT
    /// (and a clean), so a will still being published for an earlier
    /// connection does not mark the new one sent when it finishes.
    pub will_generation: u64,
    pub failed: bool,
    pub client_max_packet_size: u32,
    client_topic_aliases: HashMap<i32, String>,
    pub client_topic_alias_maximum: Option<i32>,
    server_topic_aliases: HashMap<String, i32>,
    core_delivery_infos: HashMap<i32, CoreDeliveryInfo>,
    pub send_quota: i32,
    /// The QoS each admitted message (consumer, message ID) was given a
    /// Receive Maximum slot for: its delivery publishes at that QoS, decided
    /// once, so a re-SUBSCRIBE in between cannot strand the slot or spend
    /// one never reserved.
    pub reserved: HashMap<(i64, i64), i32>,
    /// Outbound QoS 2 packet IDs that hold a Receive Maximum slot on the
    /// current connection awaiting PUBCOMP. Unlike the durable PUBREC cache,
    /// this is reset when the connection drops, so a PUBCOMP for an exchange
    /// resumed from the persisted cache does not release a slot the new
    /// connection never reserved.
    pub pubcomp_slots: HashSet<i32>,
    /// The session store may hold a record of this session.
    pub stored: bool,
    /// The session of the client's last connection (`getSession`), kept
    /// once it disconnects to send a delayed will and to clean up when the
    /// session expires.
    pub session: Option<Box<crate::connection::Core>>,
    /// Packet IDs a new delivery passed over because a correlation alone held
    /// them (not in flight on this connection, not awaiting PUBREL): the
    /// connection checks whether their messages can still come back to
    /// this client, and frees those that cannot.
    pub reclaim: HashSet<i32>,
    /// The connection has been asked to check [`Self::reclaim`].
    pub reclaim_asked: bool,
    /// Deliveries (consumer, message) that found no packet ID free: they go
    /// back to their queue once a check frees some.
    pub stalled: Vec<(i64, i64)>,
    /// How long stalled deliveries last waited before going again, when a
    /// check freed nothing (doubling, at most 30 s).
    pub stall_retry_ms: u64,
}

impl SessionState {
    pub fn new(client_id: &str) -> Self {
        Self {
            client_id: client_id.to_owned(),
            subscriptions: HashMap::new(),
            publish_cache: None,
            pubrec_cache: None,
            attached: false,
            disconnected_time: 0,
            current_packet_id: 0,
            client_session_expiry_interval: 0,
            is_will: false,
            will: Will::default(),
            will_status: WillStatus::NotSent,
            will_generation: 0,
            failed: false,
            client_max_packet_size: 0,
            client_topic_aliases: HashMap::new(),
            client_topic_alias_maximum: None,
            server_topic_aliases: HashMap::new(),
            core_delivery_infos: HashMap::new(),
            send_quota: 0,
            reserved: HashMap::new(),
            pubcomp_slots: HashSet::new(),
            stored: false,
            session: None,
            reclaim: HashSet::new(),
            reclaim_asked: false,
            stalled: Vec::new(),
            stall_retry_ms: 0,
        }
    }

    /// The constructor that reads a state message of the session store:
    /// a version byte, the subscriptions, and (since 2.31) the session
    /// expiry interval.
    pub fn decode(message: &CoreMessage) -> Result<Self, String> {
        let client_id = message
            .properties
            .get_str(util::HDR_LAST_VALUE_NAME)
            .map(property_string)
            .unwrap_or_default();
        let mut state = Self::new(&client_id);
        let mut r = Reader::new(&message.body);
        let e = |e: saranga_buffer::DecodeError| e.to_string();
        let _version = r.u8().map_err(e)?;
        let count = r.i32().map_err(e)?;
        for _ in 0..count {
            let filter = r.string().map_err(e)?.to_string_lossy();
            let qos = r.i32().map_err(e)?;
            let no_local = r.bool().map_err(e)?;
            let retain_as_published = r.bool().map_err(e)?;
            let retain_handling = r.i32().map_err(e)?;
            let id = r.nullable_i32().map_err(e)?;
            if !(0..=2).contains(&qos) {
                return Err(format!("invalid QoS: {qos}"));
            }
            if !(0..=2).contains(&retain_handling) {
                return Err(format!("invalid RetainedHandlingPolicy: {retain_handling}"));
            }
            let subscription = TopicSubscription {
                filter: filter.clone(),
                option: SubscriptionOption {
                    qos: qos as u8,
                    no_local,
                    retain_as_published,
                    retain_handling: retain_handling as u8,
                },
            };
            state
                .subscriptions
                .insert(filter, SubscriptionItem::new(subscription, id, None));
        }
        if !r.is_empty() {
            state.client_session_expiry_interval = r.i32().map_err(e)?;
            state.disconnected_time = now_millis();
        }
        state.stored = true;
        Ok(state)
    }

    pub fn client_id(&self) -> &str {
        &self.client_id
    }

    /// Whether a disconnected client's delayed will is due (`scanSessions`):
    /// it failed, and its will delay is over.
    pub fn will_due(&self, now: i64) -> bool {
        self.is_will
            && !self.attached
            && self.failed
            && self.will.delay_interval > 0
            && self.disconnected_time + self.will.delay_interval * 1000 < now
    }

    /// `clear`.
    pub fn clear(&mut self, broker: &Broker, prefix: &str) {
        self.subscriptions.clear();
        self.publish_cache(prefix).clear(broker);
        self.pubrec_cache(prefix).clear(broker);
        self.current_packet_id = 0;
        self.disconnected_time = 0;
        self.is_will = false;
        self.will = Will::default();
        self.will_status = WillStatus::NotSent;
        self.will_generation += 1;
        self.failed = false;
        self.client_max_packet_size = 0;
        self.clear_topic_aliases();
        self.client_topic_alias_maximum = Some(0);
    }

    /// `getPublishCache`: inbound QoS 2 packet IDs awaiting PUBREL.
    pub fn publish_cache(&mut self, prefix: &str) -> &mut PacketIdCache {
        let id = self.client_id.clone();
        self.publish_cache
            .get_or_insert_with(|| PacketIdCache::new(prefix, &id, "publish"))
    }

    /// `getPubRecCache`: outbound QoS 2 packet IDs awaiting PUBCOMP.
    pub fn pubrec_cache(&mut self, prefix: &str) -> &mut PacketIdCache {
        let id = self.client_id.clone();
        self.pubrec_cache
            .get_or_insert_with(|| PacketIdCache::new(prefix, &id, "pubrec"))
    }

    pub fn put_client_topic_alias(&mut self, alias: i32, topic: String) {
        self.client_topic_aliases.insert(alias, topic);
    }

    pub fn client_topic_alias(&self, alias: i32) -> Option<&String> {
        self.client_topic_aliases.get(&alias)
    }

    /// `addServerTopicAlias`: the next alias, if the client takes that
    /// many.
    pub fn add_server_topic_alias(&mut self, topic: &str) -> Option<i32> {
        let alias = self.server_topic_aliases.len() as i32 + 1;
        if alias <= self.client_topic_alias_maximum.unwrap_or(0) {
            self.server_topic_aliases.insert(topic.to_owned(), alias);
            Some(alias)
        } else {
            None
        }
    }

    pub fn server_topic_alias(&self, topic: &str) -> Option<i32> {
        self.server_topic_aliases.get(topic).copied()
    }

    /// Undoes an [`Self::add_server_topic_alias`] whose defining packet was
    /// not sent, so the client is never told an alias it did not learn.
    pub fn remove_server_topic_alias(&mut self, topic: &str) {
        self.server_topic_aliases.remove(topic);
    }

    pub fn clear_topic_aliases(&mut self) {
        self.client_topic_aliases.clear();
        self.server_topic_aliases.clear();
    }

    pub fn core_delivery_info(&self, packet_id: i32) -> Option<&CoreDeliveryInfo> {
        self.core_delivery_infos.get(&packet_id)
    }

    pub fn put_core_delivery_info(&mut self, packet_id: i32, info: CoreDeliveryInfo) {
        self.core_delivery_infos.insert(packet_id, info);
    }

    pub fn remove_core_delivery_info(&mut self, packet_id: i32) -> Option<CoreDeliveryInfo> {
        self.core_delivery_infos.remove(&packet_id)
    }

    pub fn core_delivery_info_exists(&self, packet_id: i32) -> bool {
        self.core_delivery_infos.contains_key(&packet_id)
    }

    /// `removeCoreDeliveryInfos`: drops in-flight delivery state for
    /// `queue_name` and releases their send-quota slots.
    pub fn remove_core_delivery_infos(&mut self, queue_name: &str) -> usize {
        let target = SimpleString::from(queue_name);
        let before = self.core_delivery_infos.len();
        self.core_delivery_infos
            .retain(|_, info| info.key.queue_name != target);
        let removed = before - self.core_delivery_infos.len();
        if removed > 0 {
            self.send_quota = (self.send_quota - removed as i32).max(0);
            tracing::debug!(
                "Discarded {removed} in-delivery info(s) for client {} on queue {queue_name}",
                self.client_id
            );
        }
        removed
    }

    pub fn clear_core_delivery_info(&mut self) {
        self.core_delivery_infos.clear();
        self.pubcomp_slots.clear();
    }

    /// `getMatchingSubscriptionIdentifiers` for an MQTT topic.
    pub fn matching_subscription_identifiers(&self, topic: &str) -> Vec<i32> {
        self.subscriptions
            .values()
            .filter_map(|item| item.matching_id(topic))
            .collect()
    }

    /// `PacketIdGenerator.generatePacketId`: the next ID from 1 to 65535
    /// not in flight, wrapping around.
    pub fn generate_packet_id(
        &mut self,
        broker: &Broker,
        correlations: &Correlations,
        prefix: &str,
    ) -> Result<i32, String> {
        let start = self.current_packet_id;
        loop {
            self.current_packet_id += 1;
            if self.current_packet_id > TWO_BYTE_INT_MAX {
                self.current_packet_id = 0;
            }
            let id = self.current_packet_id;
            if start == id {
                if id != 0 && !self.packet_id_in_use(broker, correlations, prefix, id) {
                    return Ok(id);
                }
                return Err("AMQ850001: Unable to generate MQTT packet ID. All valid values between 1 and 65535 are in use. IDs will become available as messages are acknowledged by the client that has received them.".into());
            }
            if id != 0 && !self.packet_id_in_use(broker, correlations, prefix, id) {
                return Ok(id);
            }
        }
    }

    /// `packetIdInUse`: in flight at QoS 1 or 2, or waiting for PUBCOMP.
    fn packet_id_in_use(
        &mut self,
        broker: &Broker,
        correlations: &Correlations,
        prefix: &str,
        id: i32,
    ) -> bool {
        let _ = prefix;
        if self.core_delivery_info_exists(id) {
            return true;
        }
        let awaiting_pubrel = self
            .pubrec_cache
            .as_mut()
            .is_some_and(|c| c.contains(broker, id));
        let correlated = correlations.contains_value(&self.client_id, id);
        // Only a correlation holds it: one whose message another member of
        // a shared subscription settled, or that went otherwise, holds it
        // for good (Artemis removes a correlation only on this client's own
        // acknowledgement), so it is checked.
        if correlated && !awaiting_pubrel {
            self.reclaim.insert(id);
        }
        correlated || awaiting_pubrel
    }

    /// `serializeState`: the session-store message for this state.
    pub fn encode(&self, message_id: i64) -> CoreMessage {
        let mut message = CoreMessage {
            message_id,
            address: Some(MQTT_SESSION_STORE.into()),
            durable: true,
            ..CoreMessage::default()
        };
        message.properties.insert(
            util::HDR_LAST_VALUE_NAME.into(),
            PropertyValue::String(self.client_id.as_str().into()),
        );
        let mut w = Writer::new();
        w.u8(0);
        w.i32(self.subscriptions.len() as i32);
        for item in self.subscriptions_in_hash_map_order() {
            let sub = &item.subscription;
            w.string(&JString::from(sub.filter.as_str()));
            w.i32(i32::from(sub.option.qos));
            w.bool(sub.option.no_local);
            w.bool(sub.option.retain_as_published);
            w.i32(i32::from(sub.option.retain_handling));
            w.nullable_i32(item.id);
        }
        w.i32(self.client_session_expiry_interval);
        message.body = w.into_vec().into();
        message
    }

    /// The subscriptions in the order `new HashMap<>(subscriptionItems)`
    /// iterates them.
    fn subscriptions_in_hash_map_order(&self) -> Vec<&SubscriptionItem> {
        let mut items: Vec<&SubscriptionItem> = self.subscriptions.values().collect();
        items.sort_by(|a, b| a.subscription.filter.cmp(&b.subscription.filter));
        let hashes: Vec<i32> = items
            .iter()
            .map(|i| {
                let units: Vec<u16> = i.subscription.filter.encode_utf16().collect();
                saranga_storage::java::string_hash(&units)
            })
            .collect();
        let n = items.len();
        let capacity = (n as f32 / 0.75 + 1.0) as usize;
        saranga_storage::java::hash_map_order(&hashes, Some((capacity, 0.75)))
            .into_iter()
            .map(|i| items[i])
            .collect()
    }
}

fn property_string(v: &PropertyValue) -> String {
    match v {
        PropertyValue::String(s) => s.to_string_lossy(),
        other => format!("{other:?}"),
    }
}

pub type StateRef = Arc<Mutex<SessionState>>;

/// One record of the packet-ID map (`MapRecord`).
#[derive(Debug, Clone)]
struct MapRecord {
    id: i64,
    packet_id: i32,
}

/// `JournalHashMapProvider` of packet-ID correlations: per client, which
/// packet ID each in-flight message went out with, journalled so a
/// redelivery after a restart reuses it.
///
/// A message routed through one address to several overlapping subscriptions
/// is delivered once per subscription, each exchange with its own packet ID
/// but the same key, so a key maps to a list of records rather than one: the
/// records are kept apart (by packet ID) instead of the later exchange
/// overwriting the earlier one and costing it its identity on a redelivery.
/// The journal record format is unchanged — one record per packet ID — so the
/// journal stays compatible with Artemis (which keeps only the last).
#[derive(Default)]
pub struct Correlations {
    maps: Mutex<CorrelationMaps>,
}

/// Each client's records by key, and how many of its records hold each
/// packet ID, so whether an ID is in use is a lookup, not a scan of every
/// record (`containsValue`) for each ID tried.
#[derive(Default)]
struct CorrelationMaps {
    by_key: HashMap<String, HashMap<CorrelationKey, Vec<MapRecord>>>,
    in_use: HashMap<String, HashMap<i32, usize>>,
}

impl CorrelationMaps {
    fn add(&mut self, client_id: &str, key: CorrelationKey, record: MapRecord) {
        *self
            .in_use
            .entry(client_id.to_owned())
            .or_default()
            .entry(record.packet_id)
            .or_default() += 1;
        self.by_key
            .entry(client_id.to_owned())
            .or_default()
            .entry(key)
            .or_default()
            .push(record);
    }

    fn released(&mut self, client_id: &str, packet_id: i32) {
        if let Some(ids) = self.in_use.get_mut(client_id) {
            if let Some(n) = ids.get_mut(&packet_id) {
                *n -= 1;
                if *n == 0 {
                    ids.remove(&packet_id);
                }
            }
            if ids.is_empty() {
                self.in_use.remove(client_id);
            }
        }
    }
}

impl Correlations {
    /// `AbstractHashMapPersister.encode` with `PacketIdCorrelationKey`'s
    /// persister.
    fn encode(id: i64, client_id: &str, key: &CorrelationKey, packet_id: i32) -> Vec<u8> {
        use saranga_storage::codec::{MqttPacketIdCorrelation, RecordCodec};
        MqttPacketIdCorrelation {
            id,
            version: 0,
            client_id: JString::from(client_id),
            core_message_id: key.message_id,
            queue_name: key.queue_name.clone(),
            packet_id,
        }
        .encode()
    }

    /// `reload`: a record from the journal.
    pub fn reload(&self, data: &[u8]) -> Result<(), String> {
        use saranga_storage::codec::{MqttPacketIdCorrelation, RecordCodec};
        let rec = MqttPacketIdCorrelation::decode(data).map_err(|e| e.to_string())?;
        let client_id = rec.client_id.to_string_lossy();
        lock(&self.maps).add(
            &client_id,
            CorrelationKey {
                message_id: rec.core_message_id,
                queue_name: rec.queue_name,
            },
            MapRecord {
                id: rec.id,
                packet_id: rec.packet_id,
            },
        );
        Ok(())
    }

    /// The packet IDs an in-flight message already has for this key, newest
    /// last. A redelivery reuses one of these whose delivery is not already
    /// in flight, so each of a message's overlapping-subscription exchanges
    /// keeps its own ID.
    pub fn packet_ids(&self, client_id: &str, key: &CorrelationKey) -> Vec<i32> {
        lock(&self.maps)
            .by_key
            .get(client_id)
            .and_then(|m| m.get(key))
            .map(|v| v.iter().map(|r| r.packet_id).collect())
            .unwrap_or_default()
    }

    /// `put`: journals a new record (synced; the delivery waits for it) and
    /// adds it to the key's list, keeping any record already there.
    pub fn put(
        &self,
        broker: &Broker,
        client_id: &str,
        key: CorrelationKey,
        packet_id: i32,
    ) -> Option<Pending> {
        let id = broker.post_office().ids().next();
        let mut pending = None;
        if let Some(s) = broker.storage() {
            match s.add_record(
                id,
                MQTT_PACKET_ID_CORRELATION,
                Self::encode(id, client_id, &key, packet_id),
                true,
            ) {
                Ok(p) => pending = Some(p),
                Err(e) => tracing::warn!("{e}"),
            }
        }
        lock(&self.maps).add(client_id, key, MapRecord { id, packet_id });
        pending
    }

    /// `remove(key, txID)`: the one record for this key's `packet_id` is gone
    /// from the map at once; its delete is part of `tx`. A sibling exchange of
    /// the same message on another subscription keeps its own record.
    pub fn remove_in(
        &self,
        session: &ServerSession,
        client_id: &str,
        key: &CorrelationKey,
        packet_id: i32,
        tx: &TxRef,
    ) -> Result<Option<i32>, BrokerError> {
        let removed = {
            let mut maps = lock(&self.maps);
            let Some(records) = maps.by_key.get_mut(client_id).and_then(|m| m.get_mut(key)) else {
                return Ok(None);
            };
            let Some(pos) = records.iter().position(|r| r.packet_id == packet_id) else {
                return Ok(None);
            };
            let r = records.remove(pos);
            if records.is_empty()
                && let Some(m) = maps.by_key.get_mut(client_id)
            {
                m.remove(key);
                if m.is_empty() {
                    maps.by_key.remove(client_id);
                }
            }
            maps.released(client_id, r.packet_id);
            r
        };
        session.delete_record_in(tx, removed.id)?;
        Ok(Some(removed.packet_id))
    }

    /// `removePacketIdCorrelations`: removes every correlation for `client_id`
    /// on `queue_name` and deletes its journal records.
    pub fn remove_for_queue(&self, broker: &Broker, client_id: &str, queue_name: &str) -> usize {
        let target = SimpleString::from(queue_name);
        let removed: Vec<MapRecord> = {
            let mut maps = lock(&self.maps);
            let Some(client_map) = maps.by_key.get_mut(client_id) else {
                return 0;
            };
            let keys: Vec<CorrelationKey> = client_map
                .keys()
                .filter(|k| k.queue_name == target)
                .cloned()
                .collect();
            let mut records = Vec::new();
            for key in keys {
                if let Some(recs) = client_map.remove(&key) {
                    records.extend(recs);
                }
            }
            if client_map.is_empty() {
                maps.by_key.remove(client_id);
            }
            for r in &records {
                maps.released(client_id, r.packet_id);
            }
            records
        };
        let released = removed.len();
        if let Some(s) = broker.storage() {
            for r in removed {
                if let Err(e) = s.delete_record(r.id) {
                    tracing::warn!("{e}");
                }
            }
        }
        if released > 0 {
            tracing::debug!(
                "Released {released} packet ID correlation(s) for client {client_id} on queue {queue_name}"
            );
        }
        released
    }

    /// `clear`: the client's map is removed and its records deleted.
    pub fn clear(&self, broker: &Broker, client_id: &str) {
        let removed = {
            let mut maps = lock(&self.maps);
            maps.in_use.remove(client_id);
            maps.by_key.remove(client_id).unwrap_or_default()
        };
        if let Some(s) = broker.storage() {
            for r in removed.into_values().flatten() {
                if let Err(e) = s.delete_record(r.id) {
                    tracing::warn!("{e}");
                }
            }
        }
    }

    /// The client's records that hold one of `packet_ids`, as (key, packet
    /// ID).
    pub fn holding(
        &self,
        client_id: &str,
        packet_ids: &HashSet<i32>,
    ) -> Vec<(CorrelationKey, i32)> {
        lock(&self.maps)
            .by_key
            .get(client_id)
            .map(|m| {
                m.iter()
                    .flat_map(|(key, records)| {
                        records
                            .iter()
                            .filter(|r| packet_ids.contains(&r.packet_id))
                            .map(move |r| (key.clone(), r.packet_id))
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Removes the record for this key's `packet_id`, its delete on its own
    /// (not in a transaction): its message can no longer come back to the
    /// client.
    pub fn forget(
        &self,
        broker: &Broker,
        client_id: &str,
        key: &CorrelationKey,
        packet_id: i32,
    ) -> bool {
        let removed = {
            let mut maps = lock(&self.maps);
            let Some(records) = maps.by_key.get_mut(client_id).and_then(|m| m.get_mut(key)) else {
                return false;
            };
            let Some(pos) = records.iter().position(|r| r.packet_id == packet_id) else {
                return false;
            };
            let r = records.remove(pos);
            if records.is_empty()
                && let Some(m) = maps.by_key.get_mut(client_id)
            {
                m.remove(key);
                if m.is_empty() {
                    maps.by_key.remove(client_id);
                }
            }
            maps.released(client_id, r.packet_id);
            r
        };
        if let Some(s) = broker.storage()
            && let Err(e) = s.delete_record(removed.id)
        {
            tracing::warn!("{e}");
        }
        true
    }

    /// `containsValue`.
    pub fn contains_value(&self, client_id: &str, packet_id: i32) -> bool {
        lock(&self.maps)
            .in_use
            .get(client_id)
            .is_some_and(|ids| ids.contains_key(&packet_id))
    }
}

/// What another connection can ask of a connected client's connection.
pub enum Control {
    /// Another connection took the client ID (`handleLinkStealing`): the
    /// connection stops its session, then answers.
    TakeOver { done: oneshot::Sender<()> },
    /// A client with the same ID connected to another node of the cluster
    /// (`MQTTConnection.destroy`): the connection is closed as if it
    /// failed.
    Destroy,
}

/// A connected client, as `connectedClients` holds it.
#[derive(Clone)]
pub struct ConnectedClient {
    /// Which connection: `isClientConnected(clientId, connection)`.
    pub connection: u64,
    pub control: mpsc::UnboundedSender<Control>,
}

/// What [`StateManager::claim_connected_client`] found.
pub enum Claim {
    /// No client held the ID; this one does now.
    Free,
    /// This one holds the ID now, in place of the client given, to take over.
    Replaced(ConnectedClient),
    /// Another client holds the ID and link stealing is off.
    Denied,
}

/// `MQTTStateManager`: the broker's MQTT session states and connected
/// clients.
pub struct StateManager {
    broker: Weak<Broker>,
    states: Mutex<HashMap<String, StateRef>>,
    /// Clients whose expired session is being cleaned up: a connect waits
    /// for the sender to go before it attaches, so the cleanup cannot
    /// delete what the new session makes. Locked after `states`.
    expiring: Mutex<HashMap<String, tokio::sync::watch::Sender<()>>>,
    connected: Mutex<HashMap<String, ConnectedClient>>,
    store: Mutex<Option<Queue>>,
    persistence_enabled: bool,
    pub correlations: Correlations,
    /// `getInternalNamingPrefix`.
    pub internal_prefix: String,
}

impl StateManager {
    pub fn new(broker: &Arc<Broker>, persistence_enabled: bool, internal_prefix: String) -> Self {
        Self {
            broker: Arc::downgrade(broker),
            states: Mutex::default(),
            expiring: Mutex::default(),
            connected: Mutex::default(),
            store: Mutex::default(),
            persistence_enabled,
            correlations: Correlations::default(),
            internal_prefix,
        }
    }

    pub fn broker(&self) -> Option<Arc<Broker>> {
        self.broker.upgrade()
    }

    /// `init`: creates the session store and loads the states in it.
    pub async fn init(&self) {
        if !self.persistence_enabled {
            return;
        }
        let Some(broker) = self.broker() else { return };
        let mut spec =
            saranga_server::postoffice::QueueSpec::new(MQTT_SESSION_STORE, MQTT_SESSION_STORE);
        spec.routing_type = Some(saranga_server::RoutingType::Anycast);
        spec.last_value = Some(true);
        spec.durable = true;
        spec.internal = true;
        spec.auto_create_address = Some(true);
        let queue = match broker.post_office().create_queue(spec, true) {
            Ok(q) => q,
            Err(e) => {
                tracing::error!("unable to create {MQTT_SESSION_STORE}: {e}");
                return;
            }
        };
        // Every record, those in pages too, as Artemis's `browserIterator`
        // reads them.
        for r in queue.browse_matching(None, usize::MAX).await {
            let message = r.message.core();
            let client_id = message
                .properties
                .get_str(util::HDR_LAST_VALUE_NAME)
                .map(property_string);
            let Some(client_id) = client_id.filter(|c| !c.is_empty()) else {
                tracing::warn!(
                    "AMQ834012: Invalid MQTT session state message. Client ID is empty or null. Will not load this state into memory."
                );
                continue;
            };
            match SessionState::decode(message) {
                Ok(state) => {
                    lock(&self.states).insert(client_id, Arc::new(Mutex::new(state)));
                }
                Err(e) => tracing::warn!(
                    "AMQ834013: Invalid MQTT session state message. Will not load this state into memory. {e}"
                ),
            }
        }
        *lock(&self.store) = Some(queue);
        // Clean out any zero-expiry or already-expired sessions left over from
        // an ungraceful broker shutdown.
        self.scan_sessions().await;
    }

    /// `getSessionState`: the client's state, made if it has none
    /// ([MQTT-3.1.2-4]).
    pub fn session_state(&self, client_id: &str) -> StateRef {
        lock(&self.states)
            .entry(client_id.to_owned())
            .or_insert_with(|| {
                tracing::debug!("Adding MQTT session state for: {client_id}");
                Arc::new(Mutex::new(SessionState::new(client_id)))
            })
            .clone()
    }

    pub fn has_session_state(&self, client_id: &str) -> bool {
        lock(&self.states).contains_key(client_id)
    }

    /// Removes `client_id` from `states` only if it is still mapped to `state`.
    pub fn remove_session_state(&self, client_id: &str, state: &StateRef) -> Option<StateRef> {
        let mut states = lock(&self.states);
        if states.get(client_id).is_some_and(|s| Arc::ptr_eq(s, state)) {
            tracing::debug!("Removing MQTT session state for: {client_id}");
            states.remove(client_id)
        } else {
            None
        }
    }

    /// Detaches `state` during [`crate::connection::Core::stop`]. If the
    /// session is ending on disconnect, registers `client_id` in `expiring`
    /// under the `states` lock so `attach_session` and `scan_sessions`
    /// serialize behind teardown.
    pub fn detach_for_stop(
        self: &Arc<Self>,
        client_id: &str,
        state: &StateRef,
        v5: bool,
        clean: bool,
    ) -> (i32, bool, i64, Option<CleanupGuard>) {
        let states = lock(&self.states);
        let mut expiring = lock(&self.expiring);
        let mut s = lock(state);
        s.attached = false;
        s.disconnected_time = now_millis();
        s.clear_topic_aliases();
        s.send_quota = 0;
        s.reserved.clear();
        s.clear_core_delivery_info();
        let expiry = s.client_session_expiry_interval;
        let is_will = s.is_will;
        let will_delay = s.will.delay_interval;
        drop(s);
        let will_clean = if v5 {
            expiry == 0
        } else {
            clean || expiry == 0
        };
        let guard = if will_clean
            && states
                .get(client_id)
                .is_some_and(|cur| Arc::ptr_eq(cur, state))
            && !expiring.contains_key(client_id)
        {
            let (cleaning, _) = tokio::sync::watch::channel(());
            expiring.insert(client_id.to_owned(), cleaning);
            Some(CleanupGuard {
                manager: self.clone(),
                client_id: client_id.to_owned(),
            })
        } else {
            None
        };
        (expiry, is_will, will_delay, guard)
    }

    /// Attaches a connecting client to its session ([MQTT-3.1.2-4]), marking
    /// the state attached under the states-map lock so the session scan cannot
    /// expire it between the lookup and the attach. Returns the state, whether
    /// a session already existed (for Session Present), and the previous
    /// connection's kept session to drop; or, while the client's expired
    /// session is still being cleaned up, what to wait on before trying again.
    #[allow(clippy::type_complexity)]
    pub fn attach_session(
        &self,
        client_id: &str,
    ) -> Result<
        (StateRef, bool, Option<Box<crate::connection::Core>>),
        tokio::sync::watch::Receiver<()>,
    > {
        let mut states = lock(&self.states);
        if let Some(cleaning) = lock(&self.expiring).get(client_id) {
            return Err(cleaning.subscribe());
        }
        let present = states.contains_key(client_id);
        let state = states
            .entry(client_id.to_owned())
            .or_insert_with(|| {
                tracing::debug!("Adding MQTT session state for: {client_id}");
                Arc::new(Mutex::new(SessionState::new(client_id)))
            })
            .clone();
        let previous = {
            let mut s = lock(&state);
            s.attached = true;
            s.disconnected_time = 0;
            s.failed = false;
            // A check the last connection was asked for went with it, and so
            // did its stalled deliveries (back to their queues).
            s.reclaim.clear();
            s.reclaim_asked = false;
            s.stalled.clear();
            s.stall_retry_ms = 0;
            s.session.take()
        };
        Ok((state, present, previous))
    }

    /// Removes an expired session only if it is still detached and expired,
    /// checked and removed under the states-map lock so a client that has
    /// reconnected (and marked its state attached via [`Self::attach_session`])
    /// since the scan chose it keeps its session.
    pub fn claim_expired(&self, client_id: &str, now: i64) -> Option<StateRef> {
        let mut states = lock(&self.states);
        if lock(&self.expiring).contains_key(client_id) {
            return None;
        }
        let state = states.get(client_id)?.clone();
        let expired = {
            let s = lock(&state);
            let raw = s.client_session_expiry_interval;
            let expiry = i64::from(raw as u32);
            !s.attached && (raw == 0 || (raw != -1 && s.disconnected_time + expiry * 1000 < now))
        };
        if expired {
            tracing::debug!("Removing MQTT session state for: {client_id}");
            states.remove(client_id);
            let (cleaning, _) = tokio::sync::watch::channel(());
            lock(&self.expiring).insert(client_id.to_owned(), cleaning);
            Some(state)
        } else {
            None
        }
    }

    /// The cleanup of a session [`claim_expired`](Self::claim_expired) took
    /// is done: the client can connect again.
    pub fn expired(&self, client_id: &str) {
        let _states = lock(&self.states);
        lock(&self.expiring).remove(client_id);
    }

    pub fn session_states(&self) -> Vec<(String, StateRef)> {
        lock(&self.states)
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }

    /// `storeDurableState`: the state goes to the session store, replacing
    /// the client's last one, in its own transaction.
    pub fn store_durable_state(
        &self,
        session: &mut ServerSession,
        state: &SessionState,
    ) -> Result<(), BrokerError> {
        if !self.persistence_enabled {
            return Ok(());
        }
        let Some(queue) = lock(&self.store).clone() else {
            return Ok(());
        };
        tracing::debug!("Adding durable MQTT record for: {}", state.client_id);
        let message = state.encode(session.broker().post_office().ids().next());
        let tx = session.new_transaction();
        session.send_to_queue(message, None, &queue, Some(tx.clone()))?;
        session.commit_tx(&tx)
    }

    /// `removeDurableSubscriptionState`.
    pub async fn remove_durable_state(&self, client_id: &str) {
        if !self.persistence_enabled {
            return;
        }
        let Some(queue) = lock(&self.store).clone() else {
            return;
        };
        let Some(broker) = self.broker() else { return };
        let filter = format!(
            "{} = '{}'",
            util::HDR_LAST_VALUE_NAME,
            client_id.replace('\'', "''")
        );
        match broker.post_office().filters().create(Some(&filter)) {
            Ok(filter) => {
                let n = queue.delete_matching(filter).await;
                tracing::debug!("Removed {n} durable MQTT subscription record(s) for: {client_id}");
            }
            Err(e) => tracing::warn!("{e}"),
        }
    }

    pub fn connected_client(&self, client_id: &str) -> Option<ConnectedClient> {
        lock(&self.connected).get(client_id).cloned()
    }

    /// `handleLinkStealing` and `addConnectedClient` as one step, so two
    /// connects with one client ID cannot both find (and both take over)
    /// the same connection, or both find none.
    pub fn claim_connected_client(
        &self,
        client_id: &str,
        client: ConnectedClient,
        steal: bool,
    ) -> Claim {
        let mut connected = lock(&self.connected);
        if !steal && connected.contains_key(client_id) {
            return Claim::Denied;
        }
        match connected.insert(client_id.to_owned(), client) {
            Some(previous) => Claim::Replaced(previous),
            None => Claim::Free,
        }
    }

    /// Whether `connection` still holds the client ID:
    /// `isClientConnected(clientId, connection)`.
    pub fn is_client_connected(&self, client_id: &str, connection: u64) -> bool {
        lock(&self.connected)
            .get(client_id)
            .is_some_and(|c| c.connection == connection)
    }

    /// Removes the client if `connection` is still the one connected with
    /// its ID; one that stole the ID stays.
    pub fn remove_connected_client(&self, client_id: &str, connection: u64) {
        let mut connected = lock(&self.connected);
        if connected
            .get(client_id)
            .is_some_and(|c| c.connection == connection)
        {
            connected.remove(client_id);
        }
    }

    /// `scanSessions`: expired sessions go; delayed wills go out.
    pub async fn scan_sessions(&self) {
        let now = now_millis();
        let mut to_remove = Vec::new();
        let mut wills = Vec::new();
        for (client_id, state) in self.session_states() {
            let s = lock(&state);
            // The interval is an unsigned four-byte count of seconds; -1
            // (0xFFFFFFFF) means never expire, as does the broker default.
            let raw = s.client_session_expiry_interval;
            let expiry = i64::from(raw as u32);
            if !s.attached && (raw == 0 || (raw != -1 && s.disconnected_time + expiry * 1000 < now))
            {
                to_remove.push(client_id.clone());
            }
            if s.will_due(now) {
                wills.push((state.clone(), s.will_generation));
            }
        }
        for (state, generation) in wills {
            crate::connection::send_detached_will(&state, generation).await;
        }
        for client_id in to_remove {
            // Re-validate and remove atomically: a client that reconnected
            // during the awaits above has marked its state attached, and must
            // keep its session and queues.
            let Some(state) = self.claim_expired(&client_id, now) else {
                continue;
            };
            crate::connection::expire_detached(self, &state).await;
            self.expired(&client_id);
        }
    }
}

/// Holds a `client_id` in [`StateManager::expiring`] while a disconnecting
/// session cleans up, releasing and notifying waiters on drop.
pub struct CleanupGuard {
    manager: Arc<StateManager>,
    client_id: String,
}

impl Drop for CleanupGuard {
    fn drop(&mut self) {
        self.manager.expired(&self.client_id);
    }
}

/// Waits for what a detached session lined up.
pub async fn wait(completion: Completion) {
    if let Err(e) = completion.wait().await {
        tracing::error!("AMQ834016: Storage operation failed. Error code: 0; message: {e}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(message_id: i64) -> CorrelationKey {
        CorrelationKey {
            message_id,
            queue_name: SimpleString::from("c.a"),
        }
    }

    /// The packet IDs in use follow the records: two records may share an
    /// ID (overlapping subscriptions), which stays in use until both go.
    #[test]
    fn packet_ids_in_use_follow_the_records() {
        let c = Correlations::default();
        {
            let mut maps = lock(&c.maps);
            maps.add(
                "c",
                key(1),
                MapRecord {
                    id: 10,
                    packet_id: 7,
                },
            );
            maps.add(
                "c",
                key(2),
                MapRecord {
                    id: 11,
                    packet_id: 7,
                },
            );
            maps.add(
                "c",
                key(3),
                MapRecord {
                    id: 12,
                    packet_id: 8,
                },
            );
        }
        assert!(c.contains_value("c", 7) && c.contains_value("c", 8));
        assert!(!c.contains_value("c", 9) && !c.contains_value("other", 7));
        lock(&c.maps).released("c", 7);
        assert!(c.contains_value("c", 7), "another record holds 7");
        lock(&c.maps).released("c", 7);
        assert!(!c.contains_value("c", 7));
        let mut maps = lock(&c.maps);
        maps.in_use.remove("c");
        drop(maps);
        assert!(!c.contains_value("c", 8));
    }

    #[test]
    fn correlation_encode_reload_uses_queue_name() {
        let k = CorrelationKey {
            message_id: 42,
            queue_name: SimpleString::from("client.a.b"),
        };
        let bytes = Correlations::encode(99, "client", &k, 7);
        let c = Correlations::default();
        c.reload(&bytes).unwrap();
        assert_eq!(c.packet_ids("client", &k), vec![7]);
        assert!(c.contains_value("client", 7));
    }

    #[test]
    fn remove_core_delivery_infos_filters_by_queue_and_updates_quota() {
        let mut s = SessionState::new("c");
        s.send_quota = 3;
        s.put_core_delivery_info(
            1,
            CoreDeliveryInfo {
                consumer_id: 10,
                key: CorrelationKey {
                    message_id: 100,
                    queue_name: SimpleString::from("c.q1"),
                },
            },
        );
        s.put_core_delivery_info(
            2,
            CoreDeliveryInfo {
                consumer_id: 10,
                key: CorrelationKey {
                    message_id: 101,
                    queue_name: SimpleString::from("c.q1"),
                },
            },
        );
        s.put_core_delivery_info(
            3,
            CoreDeliveryInfo {
                consumer_id: 11,
                key: CorrelationKey {
                    message_id: 102,
                    queue_name: SimpleString::from("c.q2"),
                },
            },
        );
        assert_eq!(s.remove_core_delivery_infos("c.q1"), 2);
        assert_eq!(s.send_quota, 1);
        assert!(!s.core_delivery_info_exists(1));
        assert!(!s.core_delivery_info_exists(2));
        assert!(s.core_delivery_info_exists(3));
    }

    #[tokio::test]
    async fn correlations_do_not_leak_empty_client_maps() {
        let broker = Broker::start(saranga_server::BrokerConfig::new(Arc::new(
            saranga_server::postoffice::SelectorFilters,
        )))
        .await
        .unwrap();
        let c = Correlations::default();
        let k1 = CorrelationKey {
            message_id: 1,
            queue_name: SimpleString::from("c1.q1"),
        };
        let k2 = CorrelationKey {
            message_id: 2,
            queue_name: SimpleString::from("c1.q2"),
        };
        c.put(&broker, "c1", k1.clone(), 1);
        c.put(&broker, "c1", k2.clone(), 2);
        c.put(&broker, "c2", k1.clone(), 1);

        assert_eq!(c.remove_for_queue(&broker, "c1", "c1.q1"), 1);
        assert!(!c.contains_value("c1", 1));
        assert!(c.contains_value("c1", 2));
        assert!(lock(&c.maps).by_key.contains_key("c1"));

        assert_eq!(c.remove_for_queue(&broker, "c1", "c1.q2"), 1);
        assert!(!lock(&c.maps).by_key.contains_key("c1"));
        assert!(!lock(&c.maps).in_use.contains_key("c1"));

        c.clear(&broker, "c2");
        assert!(!lock(&c.maps).by_key.contains_key("c2"));
        assert!(!lock(&c.maps).in_use.contains_key("c2"));

        c.put(&broker, "c3", k1.clone(), 5);
        assert!(c.forget(&broker, "c3", &k1, 5));
        assert!(!lock(&c.maps).by_key.contains_key("c3"));
        assert!(!lock(&c.maps).in_use.contains_key("c3"));

        broker.stop().unwrap();
    }
}
