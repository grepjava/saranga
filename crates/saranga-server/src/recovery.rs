//! Binding records and restart. Ported from the binding encodings'
//! constructors (`PersistentQueueBindingEncoding(QueueConfiguration)`,
//! `PersistentAddressBindingEncoding`), and from the journal loading of
//! `ActiveMQServerImpl.loadJournals` with `PostOfficeJournalLoader`.

use std::collections::HashMap;
use std::sync::Arc;

use saranga_buffer::SimpleString;
use saranga_storage::RecordCodec;
use saranga_storage::codec::{PersistentAddressBindingEncoding, PersistentQueueBindingEncoding};

use crate::large::LargeMessageStore;
use crate::message::{self, MessageDecoders, MessageRef, ServerMessage};
use crate::postoffice::{AddressInfo, PostOffice, RoutingTypes};
use crate::queue::{Queue, QueueConfig};
use crate::storage::{RecoveredMessages, Storage, StoreResult, StoredMessage, ids};
use crate::transaction::{ResourceManager, Transaction, TxState};
use crate::{BrokerError, Result, RoutingType};

/// Duplicate IDs with their journal records.
type DuplicateIds = Vec<(Vec<u8>, i64)>;

fn ss(s: &str) -> SimpleString {
    SimpleString::from(s)
}

fn text(s: &SimpleString) -> String {
    s.to_string_lossy()
}

/// The `QUEUE_BINDING_RECORD` body for a queue, every field written as
/// Artemis 2.57 writes it.
pub fn queue_binding(c: &QueueConfig) -> Vec<u8> {
    PersistentQueueBindingEncoding {
        name: ss(&c.name),
        address: ss(&c.address),
        filter_string: c.filter_string.as_deref().map(ss),
        metadata: Some(PersistentQueueBindingEncoding::metadata_for(
            c.user.as_deref(),
        )),
        auto_created: c.auto_created,
        consumers: Some((
            c.max_consumers,
            c.purge_on_no_consumers,
            c.routing_type.to_byte() as u8,
        )),
        exclusive: Some(c.exclusive),
        last_value: Some(c.last_value),
        configuration_managed: Some(c.configuration_managed),
        consumers_before_dispatch: Some(c.consumers_before_dispatch),
        delay_before_dispatch: Some(c.delay_before_dispatch),
        last_value_key: Some(c.last_value_key.as_deref().map(ss)),
        non_destructive: Some(c.non_destructive),
        group_rebalance: Some(c.group_rebalance),
        group_buckets: Some(c.group_buckets),
        auto_delete: Some(c.auto_delete),
        auto_delete_delay: Some(c.auto_delete_delay),
        auto_delete_message_count: Some(c.auto_delete_message_count),
        group_first_key: Some(c.group_first_key.as_deref().map(ss)),
        ring_size: Some(c.ring_size),
        enabled: Some(c.enabled),
        group_rebalance_pause_dispatch: Some(c.group_rebalance_pause_dispatch),
        internal: Some(c.internal),
    }
    .encode()
}

/// A queue's configuration from its binding record. Fields an older broker
/// did not write take the defaults `PersistentQueueBindingEncoding.decode`
/// gives them.
pub fn queue_config(b: &PersistentQueueBindingEncoding) -> QueueConfig {
    let (max_consumers, purge_on_no_consumers, routing_type) =
        b.consumers.unwrap_or((-1, false, 0));
    QueueConfig {
        name: text(&b.name).into(),
        address: text(&b.address).into(),
        routing_type: RoutingType::from_byte(routing_type as i8).unwrap_or(RoutingType::Multicast),
        filter_string: b
            .filter_string
            .as_ref()
            .map(text)
            .filter(|f| !f.trim().is_empty()),
        durable: true,
        temporary: false,
        transient: false,
        auto_created: b.auto_created,
        max_consumers,
        purge_on_no_consumers,
        exclusive: b.exclusive.unwrap_or(false),
        last_value: b.last_value.unwrap_or(false),
        last_value_key: b.last_value_key.clone().flatten().as_ref().map(text),
        non_destructive: b.non_destructive.unwrap_or(false),
        consumers_before_dispatch: b.consumers_before_dispatch.unwrap_or(0),
        delay_before_dispatch: b.delay_before_dispatch.unwrap_or(-1),
        group_rebalance: b.group_rebalance.unwrap_or(false),
        group_rebalance_pause_dispatch: b.group_rebalance_pause_dispatch.unwrap_or(false),
        group_buckets: b.group_buckets.unwrap_or(-1),
        group_first_key: b.group_first_key.clone().flatten().as_ref().map(text),
        // A record older than the field: `getDefaultQueueAutoDelete(autoCreated)`.
        auto_delete: b.auto_delete.unwrap_or(b.auto_created),
        auto_delete_delay: b.auto_delete_delay.unwrap_or(0),
        auto_delete_message_count: b.auto_delete_message_count.unwrap_or(0),
        ring_size: b.ring_size.unwrap_or(-1),
        enabled: b.enabled.unwrap_or(true),
        configuration_managed: b.configuration_managed.unwrap_or(false),
        user: b.user(),
        internal: b.internal.unwrap_or(false),
    }
}

/// The `ADDRESS_BINDING_RECORD` body: routing types in `EnumSet` order.
pub fn address_binding(info: &AddressInfo) -> Vec<u8> {
    let mut routing_types = Vec::new();
    if info.routing_types.multicast {
        routing_types.push(RoutingType::Multicast.to_byte() as u8);
    }
    if info.routing_types.anycast {
        routing_types.push(RoutingType::Anycast.to_byte() as u8);
    }
    PersistentAddressBindingEncoding {
        name: ss(&info.name),
        routing_types,
        auto_created: info.auto_created,
        internal: Some(info.internal),
    }
    .encode()
}

fn address_info(id: i64, b: &PersistentAddressBindingEncoding) -> AddressInfo {
    let mut routing_types = RoutingTypes::default();
    for &t in &b.routing_types {
        if let Some(t) = RoutingType::from_byte(t as i8) {
            routing_types.add(t);
        }
    }
    AddressInfo {
        id,
        name: text(&b.name).into(),
        routing_types,
        auto_created: b.auto_created,
        temporary: false,
        internal: b.internal.unwrap_or(false),
    }
}

fn corrupt(what: &str, e: impl std::fmt::Display) -> BrokerError {
    BrokerError::internal(format!("{what}: {e}"))
}

/// `loadBindingJournal` with `initAddresses` and `initQueues`: addresses
/// first, then their queues, each with its persisted ID.
pub fn load_bindings(
    storage: &Storage,
    post_office: &PostOffice,
    users: Option<&crate::users::Users>,
    key_values: &crate::routing::store::KeyValuePairs,
) -> Result<RecoveredBindings> {
    let records = storage
        .load_bindings()
        .map_err(|e| corrupt("loading the bindings journal", e))?;
    let mut queues = Vec::new();
    let mut out = RecoveredBindings::default();
    let mut queue_status = Vec::new();
    let mut address_status = Vec::new();
    for r in records {
        match r.user_record_type {
            ids::ADDRESS_SETTING_RECORD_JSON => {
                let s = saranga_storage::codec::PersistedAddressSettingJson::decode(&r.data)
                    .map_err(|e| corrupt("address setting", e))?;
                post_office.reload_address_settings(r.id, &text(&s.address_match), &text(&s.json));
            }
            ids::DIVERT_RECORD => {
                let d = saranga_storage::codec::PersistedDivertConfiguration::decode(&r.data)
                    .map_err(|e| corrupt("divert", e))?;
                let d = crate::postoffice::DivertDeployment::from_record(&d);
                post_office.reload_divert_record(r.id, &d);
                out.diverts.push(d);
            }
            ids::BRIDGE_RECORD => {
                let b = saranga_storage::codec::PersistedBridgeConfiguration::decode(&r.data)
                    .map_err(|e| corrupt("bridge", e))?;
                out.bridges.push((r.id, crate::bridge::from_record(&b)));
            }
            ids::GROUP_RECORD => {
                let g = saranga_storage::codec::GroupingEncoding::decode(&r.data)
                    .map_err(|e| corrupt("grouping", e))?;
                // handleGroupingBindings
                if let Some(h) = post_office.grouping() {
                    h.add_group_binding(r.id, &text(&g.group_id), &text(&g.cluster_name));
                }
            }
            ids::QUEUE_STATUS_RECORD => {
                let s = saranga_storage::codec::QueueStatusEncoding::decode(&r.data)
                    .map_err(|e| corrupt("queue status", e))?;
                queue_status.push((r.id, s));
            }
            ids::ADDRESS_STATUS_RECORD => {
                let s = saranga_storage::codec::AddressStatusEncoding::decode(&r.data)
                    .map_err(|e| corrupt("address status", e))?;
                address_status.push((r.id, s));
            }
            ids::ADDRESS_BINDING_RECORD => {
                let b = PersistentAddressBindingEncoding::decode(&r.data)
                    .map_err(|e| corrupt("address binding", e))?;
                post_office.reload_address(address_info(r.id, &b));
            }
            ids::QUEUE_BINDING_RECORD => {
                let b = PersistentQueueBindingEncoding::decode(&r.data)
                    .map_err(|e| corrupt("queue binding", e))?;
                // An update record (`updateQueueBinding`) replaces the
                // binding it updates, as `mapBindings.put` does.
                let config = queue_config(&b);
                match queues.iter_mut().find(|(id, _)| *id == r.id) {
                    Some(q) => q.1 = config,
                    None => queues.push((r.id, config)),
                }
            }
            ids::USER_RECORD | ids::ROLE_RECORD => {
                if let Some(users) = users {
                    users
                        .load(r.id, r.user_record_type, &r.data)
                        .map_err(|e| corrupt("user record", e))?;
                }
            }
            ids::KEY_VALUE_PAIR_RECORD => key_values
                .load(r.id, &r.data)
                .map_err(|e| corrupt("key-value pair", e))?,
            ids::SECURITY_SETTING_RECORD => {
                let s = saranga_storage::codec::PersistedSecuritySetting::decode(&r.data)
                    .map_err(|e| corrupt("security setting", e))?;
                out.security_settings.push((r.id, s));
            }
            other => tracing::debug!("bindings record type {other} is not used yet"),
        }
    }
    for (id, config) in queues {
        if let Err(e) = post_office.reload_queue(id, config) {
            tracing::warn!("{e}");
        }
    }
    // A pause persisted for a queue or address that is gone is dropped.
    let by_id: HashMap<i64, Queue> = post_office
        .queues()
        .into_iter()
        .map(|q| (q.id(), q))
        .collect();
    for (record, s) in queue_status {
        match by_id.get(&s.queue_id) {
            Some(q) if s.status == 0 => q.reload_pause(record),
            _ => {
                let _ = storage.delete_binding_record(record);
            }
        }
    }
    for (record, s) in address_status {
        if s.status != 0 || !post_office.reload_address_pause(s.address_id, record) {
            let _ = storage.delete_binding_record(record);
        }
    }
    Ok(out)
}

/// What the bindings journal holds besides addresses, queues and users,
/// for the broker to apply once its configuration is deployed.
#[derive(Debug, Default)]
pub struct RecoveredBindings {
    /// Diverts journaled by `storeDivertConfiguration`.
    pub diverts: Vec<crate::postoffice::DivertDeployment>,
    /// Bridges journaled by `storeBridgeConfiguration`, with their records.
    pub bridges: Vec<(i64, saranga_config::BridgeConfig)>,
    /// Security settings journaled by `storeSecuritySetting`, with their
    /// records.
    pub security_settings: Vec<(i64, saranga_storage::codec::PersistedSecuritySetting)>,
}

/// `loadMessageJournal` with `handleAddMessage` and the prepared
/// transactions: references go back to their queues in journal order with
/// their delivery counts; prepared XA branches go to the resource manager
/// holding their sends and acknowledgements.
///
/// `stored` holds the large-message files found before loading
/// (`recoverLargeMessagesOnFolder`); the IDs of large messages in the
/// journal leave it, and what remains is for the caller to delete once the
/// pages have been looked at.
pub async fn load_messages(
    storage: &Storage,
    post_office: &PostOffice,
    resource_manager: &ResourceManager,
    large_store: &Arc<LargeMessageStore>,
    stored: &mut std::collections::HashSet<i64>,
    decoders: &MessageDecoders,
) -> Result<Vec<crate::storage::ExtraRecord>> {
    let RecoveredMessages {
        messages,
        large,
        queues,
        prepared,
        mut failed_prepared,
        duplicates,
        cursor_acks,
        page_completes,
        page_txs,
        extra,
        heuristics,
        paged,
    } = storage
        .load_messages()
        .map_err(|e| corrupt("loading the message journal", e))?;
    let by_id: HashMap<i64, Queue> = post_office
        .queues()
        .into_iter()
        .map(|q| (q.id(), q))
        .collect();
    let mut decoded: HashMap<i64, Arc<ServerMessage>> = HashMap::with_capacity(messages.len());
    for (id, m) in messages {
        let message = match m {
            StoredMessage::Core(m) if !large.contains(&id) => ServerMessage::new(m),
            StoredMessage::Core(m) => {
                stored.remove(&m.message_id);
                let body = large_store.existing(m.message_id);
                // parseLargeMessage: a copy written by an older broker may
                // still share its original's file.
                let body = match (body.path(), message::orig_message_id(&m)) {
                    (Some(p), Some(orig)) if !p.exists() => {
                        let original = large_store.existing(orig);
                        original.set_keep(true);
                        original.copy(m.message_id, true).unwrap_or(body)
                    }
                    _ => body,
                };
                ServerMessage::new_large(m, body)
            }
            StoredMessage::Native(record) if record.is_large() => {
                stored.remove(&record.message_id());
                let body = large_store.existing(record.message_id());
                decoders
                    .decode_large(&record, body)
                    .map_err(|e| corrupt("loading the message journal", e))?
            }
            StoredMessage::Native(record) => decoders
                .decode(&record)
                .map_err(|e| corrupt("loading the message journal", e))?,
        };
        decoded.insert(id, message);
    }
    let messages = decoded;
    let paging = post_office.paging();
    paging.load_records(cursor_acks, page_completes, page_txs);
    // The duplicate-ID caches, per address in journal order.
    let mut by_address: Vec<(String, DuplicateIds)> = Vec::new();
    for d in duplicates {
        match by_address.iter_mut().find(|(a, _)| *a == d.address) {
            Some((_, ids)) => ids.push((d.id, d.record)),
            None => by_address.push((d.address, vec![(d.id, d.record)])),
        }
    }
    for (address, ids) in by_address {
        let cache = post_office.duplicate_cache(&address);
        let mut c = crate::duplicate::lock(&cache);
        if c.has_storage() {
            c.load(ids, || post_office.ids().next())
                .map_err(|e| corrupt("duplicate IDs", e))?;
        } else {
            // `persist-id-cache` off: what an earlier start stored goes
            // (`removeOldDuplicates`).
            for (_, record) in ids {
                if let Err(e) = storage.delete_record(record) {
                    tracing::warn!("{e}");
                }
            }
        }
    }
    let now = message::now_millis();
    // References to queues that no longer exist: their messages go once
    // nothing else holds them.
    let mut orphans: Vec<(i64, i64)> = Vec::new();
    for (queue_id, refs) in queues {
        let Some(queue) = by_id.get(&queue_id) else {
            if !refs.is_empty() {
                tracing::warn!(
                    "AMQ222043: Message for queue {queue_id} which does not exist. This message will be ignored."
                );
            }
            orphans.extend(refs.iter().map(|r| (queue_id, r.message_id)));
            continue;
        };
        for r in refs {
            let Some(m) = messages.get(&r.message_id) else {
                continue;
            };
            m.durable_up();
            // A journaled delivery time already past is dropped; without
            // one the message's own property counts (`PostOfficeJournalLoader`
            // then `reload`).
            let scheduled_time = match r.scheduled_time {
                0 => message::scheduled_delivery_time(m.core()),
                t if t <= now => 0,
                t => t,
            };
            // setDeliveryCount also sets the persisted count.
            let mut delivery_count = r.delivery_count;
            if !queue.config().internal
                && queue.settings().preserve_delivery_count_on_redistribution
            {
                delivery_count =
                    delivery_count.max(message::redistribution_delivery_count(m.core()));
            }
            queue.add(MessageRef {
                message: m.clone(),
                delivery_count,
                persisted_count: r.delivery_count,
                scheduled_time,
                paged: None,
                stored: storage.pages_in_store(),
                rejected_consumers: Vec::new(),
                sequence: 0,
                copy_for: None,
                scanned: false,
            });
        }
    }
    for (queue_id, (count, size)) in paged {
        if let Some(sub) = by_id.get(&queue_id).and_then(Queue::page_subscription) {
            sub.stored_found(count, size);
        }
    }
    for p in prepared {
        // A send whose message is gone: the transaction cannot commit
        // whole, and is rolled back (`Cannot find message with id`).
        if let Some((_, m)) = p
            .sends
            .iter()
            .chain(&p.paged_sends)
            .find(|(_, m)| !messages.contains_key(m))
        {
            failed_prepared.push((p.id, format!("Cannot find message with id {m}")));
            continue;
        }
        let mut tx = Transaction::new(p.id, Some(p.xid.clone()));
        tx.persistent = true;
        for (queue_id, message_id) in p.sends {
            let (Some(q), Some(m)) = (by_id.get(&queue_id), messages.get(&message_id)) else {
                tracing::warn!(
                    "AMQ222045: Message in prepared tx for queue {queue_id} which does not exist. This message will be ignored."
                );
                continue;
            };
            m.durable_up();
            let mut r = MessageRef::new(m.clone());
            r.scheduled_time = message::scheduled_delivery_time(m.core());
            message::apply_redistribution_delivery_count(q, &mut r);
            // In the store whatever its durability, as the references
            // loaded above: its acknowledgement deletes it there.
            r.stored = storage.pages_in_store();
            // Counted as a routed reference is, until the branch ends.
            q.ref_up(&r);
            tx.sends.push((q.clone(), r));
        }
        // Paged in the store: counted, and their queues told, once the
        // branch commits, as a live transaction's paged sends are.
        for (queue_id, message_id) in p.paged_sends {
            let (Some(q), Some(m)) = (by_id.get(&queue_id), messages.get(&message_id)) else {
                continue;
            };
            if let Some(sub) = q.page_subscription() {
                tx.paging
                    .stored
                    .push((sub.clone(), crate::paging::persistent_size(m)));
            }
            if !tx.paging.waiting.iter().any(|w| w.id() == q.id()) {
                tx.paging.waiting.push(q.clone());
            }
        }
        for (queue_id, message_id) in p.acks {
            let Some(q) = by_id.get(&queue_id) else {
                tracing::warn!(
                    "AMQ222702: Message ack in prepared tx for queue {queue_id} which does not exist. This ack will be ignored."
                );
                continue;
            };
            match q.remove_reference(message_id).await {
                Some(mut r) => {
                    // It was delivered to be acknowledged: that delivery
                    // counts if the branch rolls back, as it would have
                    // before the restart. Artemis restores the journaled
                    // count, which has it only if it was journaled before
                    // delivery.
                    let journaled_on_delivery = post_office.strict_delivery_count()
                        && !q.config().internal
                        && q.is_durable_ref(&r);
                    if !journaled_on_delivery {
                        r.delivery_count += 1;
                    }
                    tx.acks.push((q.clone(), r));
                }
                None => tracing::warn!("AMQ222046: Failed to remove reference for {message_id}"),
            }
        }
        // Its duplicate IDs are held until it ends, as they were from its
        // prepare: another send of one is a duplicate meanwhile.
        for d in p.duplicates {
            let pending = crate::duplicate::PendingId {
                cache: post_office.duplicate_cache(&d.address),
                id: d.id,
                record: d.record,
            };
            tx.held.push(pending.reserve());
            tx.duplicates.push(pending);
        }
        // Paged messages the transaction sent wait for it; those it
        // acknowledged are not delivered meanwhile.
        for pt in &p.page_txs {
            tx.paging.page_txs.push(paging.reload_prepared(pt));
        }
        for a in &p.cursor_acks {
            let (Some(q), Some(sub)) = (by_id.get(&a.queue_id), paging.subscription(a.queue_id))
            else {
                tracing::warn!(
                    "AMQ222702: Message ack in prepared tx for queue {} which does not exist. This ack will be ignored.",
                    a.queue_id
                );
                continue;
            };
            sub.reload_prepared_ack(a.page, a.message_nr);
            if let Some(pr) = sub.paged_ref(a.page, a.message_nr) {
                sub.read_in(pr.position.size);
                let mut r = MessageRef::new(pr.message);
                r.paged = Some(crate::message::PagePosition {
                    ack_record: a.record,
                    ..pr.position
                });
                tx.acks.push((q.clone(), r));
            }
        }
        tx.paging.updates = p.page_tx_updates.clone();
        tx.paging.recovered(paging.clone());
        tx.state = TxState::Prepared;
        resource_manager.put(p.xid, Arc::new(std::sync::Mutex::new(tx)));
    }
    for (record, xid, commit) in heuristics {
        resource_manager.put_heuristic(record, xid, commit);
    }
    // `handleNoMessageReferences`: a message whose references were all on
    // queues that are gone is deleted, a large one with its file. In the
    // database those references are rows of their own, deleted first.
    let in_store = storage.pages_in_store();
    let mut gone = std::collections::HashSet::new();
    for (queue_id, message_id) in orphans {
        if in_store && let Err(e) = storage.store_acknowledge(queue_id, message_id) {
            tracing::warn!("{e}");
        }
        let Some(m) = messages.get(&message_id) else {
            continue;
        };
        if m.durable_refs() > 0 || !gone.insert(message_id) {
            continue;
        }
        crate::storage::log_unreferenced(message_id, m.is_large());
        if m.is_large() {
            stored.insert(message_id);
        }
        if let Err(e) = storage.delete_message(message_id) {
            tracing::warn!("{e}");
        }
    }
    // `failedToPrepareException`.
    for (id, why) in failed_prepared {
        tracing::warn!(
            "AMQ222306: Failed to load prepared TX and it will be rolled back: {id}: {why}"
        );
        if let Err(e) = storage.rollback(id) {
            tracing::warn!("rolling back prepared transaction {id}: {e}");
        }
    }
    Ok(extra)
}

/// Persists a new address (`addAddressInfo` → `addAddressBinding`).
pub fn store_address(storage: &Storage, info: &AddressInfo) -> StoreResult<()> {
    storage.add_binding(info.id, ids::ADDRESS_BINDING_RECORD, address_binding(info))
}

#[cfg(test)]
mod legacy_binding_tests {
    use super::*;

    /// A binding written before `autoDelete` was recorded:
    /// `applyStaticDefaults` makes an auto-created queue auto-delete.
    #[test]
    fn a_legacy_auto_created_queue_is_auto_delete() {
        let mut b = PersistentQueueBindingEncoding {
            name: SimpleString::from("q"),
            address: SimpleString::from("q"),
            auto_created: true,
            ..Default::default()
        };
        assert!(queue_config(&b).auto_delete);
        b.auto_created = false;
        assert!(!queue_config(&b).auto_delete);
        b.auto_delete = Some(true);
        assert!(queue_config(&b).auto_delete);
    }
}
