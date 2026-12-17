//! Addresses, queue bindings and routing. Ported from `PostOfficeImpl`,
//! `SimpleAddressManager` / `WildcardAddressManager`, `BindingsImpl`, and
//! the address and queue management of `ActiveMQServerImpl` and
//! `ServerSessionImpl` (`createQueue`, `checkAutoCreate`, the queries).

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};

use crate::error::{BrokerError, Result};
use crate::message::{MessageRef, routing_type};
use crate::queue::{FilterRef, Queue, QueueConfig};
use crate::remote_binding::RemoteBinding;
use crate::settings::{AddressSettings, SettingsRepository};
use crate::wildcard::WildcardConfig;
use crate::{IdGenerator, Name, RoutingType};
use saranga_config::MessageLoadBalancing;
use tokio::sync::oneshot;

/// What [`PostOffice::remove_queue`] runs once the queue's messages are
/// dropped, given the queue's address and whether journaled messages were
/// among them.
type AfterDelete = Box<dyn FnOnce(&PostOffice, &str, bool) + Send>;

/// `CompositeAddress.SEPARATOR`: `address::queue` is a fully qualified
/// queue name (FQQN).
pub const FQQN_SEPARATOR: &str = "::";

/// Splits an FQQN into its address and queue (`CompositeAddress`).
pub fn split_fqqn(name: &str) -> (&str, Option<&str>) {
    // A byte scan: this runs for every message sent.
    let bytes = name.as_bytes();
    match bytes.windows(2).position(|w| w == b"::") {
        Some(i) => (&name[..i], Some(&name[i + 2..])),
        None => (name, None),
    }
}

/// Who routing auto-creates addresses and queues for: the sending
/// session's security checks (`ServerSessionImpl.createAddress` and
/// `createQueue` check `CREATE_ADDRESS` and `CREATE_DURABLE_QUEUE`) and the
/// user its queues are created for.
#[derive(Clone, Copy, Default)]
pub struct Creator<'a> {
    pub security: Option<(
        &'a saranga_security::SecurityStore,
        &'a saranga_security::SecurityAuth,
    )>,
    pub user: Option<&'a str>,
}

impl Creator<'_> {
    pub fn check(
        &self,
        address: &str,
        queue: Option<&str>,
        check: saranga_config::CheckType,
    ) -> Result<()> {
        match self.security {
            Some((store, auth)) => store
                .check(address, queue, check, auth)
                .map_err(BrokerError::security),
            None => Ok(()),
        }
    }
}

/// `CompositeAddress.extractQueueName`.
pub fn queue_name_of(name: &str) -> &str {
    split_fqqn(name).1.unwrap_or(name)
}

/// Parses filter strings (`FilterImpl.createFilter`).
pub trait FilterFactory: Send + Sync {
    /// `None` or a blank string means no filter.
    fn create(&self, text: Option<&str>) -> Result<Option<FilterRef>>;
}

/// A filter factory that accepts only "no filter", for brokers built
/// without the selector engine.
pub struct NoFilters;

impl FilterFactory for NoFilters {
    fn create(&self, text: Option<&str>) -> Result<Option<FilterRef>> {
        match text.map(str::trim) {
            None | Some("") => Ok(None),
            Some(t) => Err(BrokerError::invalid_filter(t)),
        }
    }
}

/// The routing types an address supports.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RoutingTypes {
    pub multicast: bool,
    pub anycast: bool,
}

impl RoutingTypes {
    pub fn of(routing_type: RoutingType) -> Self {
        let mut t = Self::default();
        t.add(routing_type);
        t
    }

    pub fn contains(self, routing_type: RoutingType) -> bool {
        match routing_type {
            RoutingType::Multicast => self.multicast,
            RoutingType::Anycast => self.anycast,
        }
    }

    pub fn add(&mut self, routing_type: RoutingType) {
        match routing_type {
            RoutingType::Multicast => self.multicast = true,
            RoutingType::Anycast => self.anycast = true,
        }
    }

    /// `EnumSet<RoutingType>.toString()`, for error messages.
    pub fn describe(self) -> String {
        let mut names = Vec::new();
        if self.multicast {
            names.push("MULTICAST");
        }
        if self.anycast {
            names.push("ANYCAST");
        }
        format!("[{}]", names.join(", "))
    }
}

/// `AddressInfo`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AddressInfo {
    pub id: i64,
    pub name: Name,
    pub routing_types: RoutingTypes,
    pub auto_created: bool,
    pub temporary: bool,
    /// An address the broker keeps for itself.
    pub internal: bool,
}

/// A request to create a queue (`QueueConfiguration` before defaults).
/// `None` fields take the address settings' defaults.
#[derive(Debug, Clone, PartialEq)]
pub struct QueueSpec {
    pub name: Name,
    pub address: Name,
    pub routing_type: Option<RoutingType>,
    pub filter_string: Option<String>,
    pub durable: bool,
    pub temporary: bool,
    /// `setTransient`: deleted once its last consumer goes (a shared
    /// non-durable subscription's queue).
    pub transient: bool,
    pub auto_created: bool,
    pub configuration_managed: bool,
    pub auto_create_address: Option<bool>,
    pub max_consumers: Option<i32>,
    pub purge_on_no_consumers: Option<bool>,
    pub exclusive: Option<bool>,
    pub last_value: Option<bool>,
    pub last_value_key: Option<String>,
    pub non_destructive: Option<bool>,
    pub consumers_before_dispatch: Option<i32>,
    pub delay_before_dispatch: Option<i64>,
    pub group_rebalance: Option<bool>,
    pub group_rebalance_pause_dispatch: Option<bool>,
    pub group_buckets: Option<i32>,
    pub group_first_key: Option<String>,
    pub auto_delete: Option<bool>,
    pub auto_delete_delay: Option<i64>,
    pub auto_delete_message_count: Option<i64>,
    pub ring_size: Option<i64>,
    pub enabled: Option<bool>,
    pub user: Option<String>,
    /// `setInternal`: a queue (and auto-created address) the broker keeps
    /// for itself.
    pub internal: bool,
}

impl QueueSpec {
    /// `QueueConfiguration.of(name).setAddress(address)`: durable, and
    /// everything else unset.
    pub fn new(name: impl Into<Name>, address: impl Into<Name>) -> Self {
        Self {
            name: name.into(),
            address: address.into(),
            routing_type: None,
            filter_string: None,
            durable: true,
            temporary: false,
            transient: false,
            auto_created: false,
            configuration_managed: false,
            auto_create_address: None,
            max_consumers: None,
            purge_on_no_consumers: None,
            exclusive: None,
            last_value: None,
            last_value_key: None,
            non_destructive: None,
            consumers_before_dispatch: None,
            delay_before_dispatch: None,
            group_rebalance: None,
            group_rebalance_pause_dispatch: None,
            group_buckets: None,
            group_first_key: None,
            auto_delete: None,
            auto_delete_delay: None,
            auto_delete_message_count: None,
            ring_size: None,
            enabled: None,
            user: None,
            internal: false,
        }
    }

    /// `QueueConfigurationUtils.applyDynamicDefaults`.
    pub fn apply_dynamic_defaults(&mut self, s: &AddressSettings) {
        self.max_consumers.get_or_insert(s.default_max_consumers);
        self.exclusive.get_or_insert(s.default_exclusive_queue);
        self.group_rebalance
            .get_or_insert(s.default_group_rebalance);
        self.group_rebalance_pause_dispatch
            .get_or_insert(s.default_group_rebalance_pause_dispatch);
        self.group_buckets.get_or_insert(s.default_group_buckets);
        if self.group_first_key.is_none() {
            self.group_first_key = s.default_group_first_key.clone();
        }
        self.last_value.get_or_insert(s.default_last_value_queue);
        if self.last_value_key.is_none() {
            self.last_value_key = s.default_last_value_key.clone();
        }
        self.non_destructive
            .get_or_insert(s.default_non_destructive);
        self.consumers_before_dispatch
            .get_or_insert(s.default_consumers_before_dispatch);
        self.delay_before_dispatch
            .get_or_insert(s.default_delay_before_dispatch);
        self.ring_size.get_or_insert(s.default_ring_size);
        self.routing_type
            .get_or_insert(s.default_queue_routing_type);
        self.purge_on_no_consumers
            .get_or_insert(s.default_purge_on_no_consumers);
        self.auto_create_address
            .get_or_insert(s.auto_create_addresses);
        self.auto_delete.get_or_insert(
            !self.configuration_managed
                && ((self.auto_created && s.auto_delete_queues)
                    || (!self.auto_created && s.auto_delete_created_queues)),
        );
        self.auto_delete_delay
            .get_or_insert(s.auto_delete_queues_delay);
        self.auto_delete_message_count
            .get_or_insert(s.auto_delete_queues_message_count);
    }

    /// `QueueConfigurationUtils.applyStaticDefaults`: what is still unset
    /// takes Artemis's default.
    pub fn apply_static_defaults(&mut self) {
        self.max_consumers.get_or_insert(-1);
        self.routing_type.get_or_insert(RoutingType::Multicast);
        self.exclusive.get_or_insert(false);
        self.non_destructive.get_or_insert(false);
        self.purge_on_no_consumers.get_or_insert(false);
        self.enabled.get_or_insert(true);
        self.consumers_before_dispatch.get_or_insert(0);
        self.delay_before_dispatch.get_or_insert(-1);
        self.group_rebalance.get_or_insert(false);
        self.group_rebalance_pause_dispatch.get_or_insert(false);
        self.group_buckets.get_or_insert(-1);
        // An auto-created queue is deleted when unused by default, a
        // created one is not.
        self.auto_delete.get_or_insert(self.auto_created);
        self.auto_delete_delay.get_or_insert(0);
        self.auto_delete_message_count.get_or_insert(0);
        self.ring_size.get_or_insert(-1);
        self.last_value.get_or_insert(false);
    }

    /// Dynamic then static defaults (`applyStaticDefaults`), giving the
    /// queue's final configuration.
    fn resolve(mut self, s: &AddressSettings) -> QueueConfig {
        self.apply_dynamic_defaults(s);
        QueueConfig {
            name: self.name,
            address: self.address,
            routing_type: self.routing_type.unwrap_or(RoutingType::Multicast),
            filter_string: self.filter_string,
            durable: self.durable,
            temporary: self.temporary,
            transient: self.transient,
            auto_created: self.auto_created,
            max_consumers: self.max_consumers.unwrap_or(-1),
            purge_on_no_consumers: self.purge_on_no_consumers.unwrap_or(false),
            exclusive: self.exclusive.unwrap_or(false),
            last_value: self.last_value.unwrap_or(false),
            last_value_key: self.last_value_key,
            non_destructive: self.non_destructive.unwrap_or(false),
            consumers_before_dispatch: self.consumers_before_dispatch.unwrap_or(0),
            delay_before_dispatch: self.delay_before_dispatch.unwrap_or(-1),
            group_rebalance: self.group_rebalance.unwrap_or(false),
            group_rebalance_pause_dispatch: self.group_rebalance_pause_dispatch.unwrap_or(false),
            group_buckets: self.group_buckets.unwrap_or(-1),
            group_first_key: self.group_first_key,
            auto_delete: self.auto_delete.unwrap_or(false),
            auto_delete_delay: self.auto_delete_delay.unwrap_or(0),
            auto_delete_message_count: self.auto_delete_message_count.unwrap_or(0),
            ring_size: self.ring_size.unwrap_or(-1),
            enabled: self.enabled.unwrap_or(true),
            configuration_managed: self.configuration_managed,
            user: self.user,
            internal: self.internal,
        }
    }
}

/// `QueueQueryResult`. The optional fields are null in Java for a queue
/// that does not exist (only dynamic defaults are applied to it).
#[derive(Debug, Clone, PartialEq)]
pub struct QueueQueryResult {
    pub name: Name,
    pub address: Name,
    pub durable: bool,
    pub temporary: bool,
    pub filter_string: Option<String>,
    pub consumer_count: i32,
    pub message_count: i64,
    pub exists: bool,
    pub auto_create_queues: bool,
    pub auto_created: bool,
    pub purge_on_no_consumers: bool,
    pub routing_type: RoutingType,
    pub max_consumers: i32,
    pub exclusive: Option<bool>,
    pub group_rebalance: Option<bool>,
    pub group_rebalance_pause_dispatch: Option<bool>,
    pub group_buckets: Option<i32>,
    pub group_first_key: Option<String>,
    pub last_value: Option<bool>,
    pub last_value_key: Option<String>,
    pub non_destructive: Option<bool>,
    pub consumers_before_dispatch: Option<i32>,
    pub delay_before_dispatch: Option<i64>,
    pub auto_delete: Option<bool>,
    pub auto_delete_delay: Option<i64>,
    pub auto_delete_message_count: Option<i64>,
    pub default_consumer_window_size: Option<i32>,
    pub ring_size: Option<i64>,
    pub enabled: Option<bool>,
    pub configuration_managed: Option<bool>,
}

/// `BindingQueryResult`.
#[derive(Debug, Clone, PartialEq)]
pub struct BindingQueryResult {
    pub exists: bool,
    pub routing_types: Option<RoutingTypes>,
    pub queue_names: Vec<Name>,
    pub auto_create_queues: bool,
    pub auto_create_addresses: bool,
    pub default_purge_on_no_consumers: bool,
    pub default_max_consumers: i32,
    pub default_exclusive: bool,
    pub default_last_value: bool,
    pub default_last_value_key: Option<String>,
    pub default_non_destructive: bool,
    pub default_consumers_before_dispatch: i32,
    pub default_delay_before_dispatch: i64,
}

/// What a queue configuration given to `checkAutoCreate` adds to the
/// address and routing type.
#[derive(Debug, Clone, Default)]
pub struct AutoCreateOptions {
    /// Temporary: created whatever the address settings say.
    pub temporary: bool,
    /// The queue's durability; by default durable unless temporary.
    pub durable: Option<bool>,
    pub filter: Option<String>,
}

/// `checkAutoCreate`'s outcome (`AutoCreateResult`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AutoCreate {
    Existed,
    Created,
    Updated,
    NotFound,
}

struct AddressEntry {
    info: AddressInfo,
    /// When the address was created, in epoch milliseconds.
    created_at: i64,
    /// When a queue or divert last left it (`bindingRemovedTimestamp`); -1
    /// never.
    binding_removed_at: i64,
    /// Found removable by the last reaper pass.
    swept: bool,
    /// Bound queues, in binding order.
    queues: Vec<Queue>,
    diverts: Vec<Arc<Divert>>,
    /// `routedMessageCount` and `unRoutedMessageCount`.
    routed: AtomicI64,
    unrouted: AtomicI64,
    /// `AddressInfo.isPaused`: none of its queues deliver.
    paused: bool,
    /// Whether its name has wildcards, once routing asked.
    wild: std::sync::OnceLock<bool>,
    /// The `ADDRESS_STATUS_RECORD` of a persisted pause; -1 for none.
    pause_record: i64,
}

impl State {
    /// `getDirectBindings(address)` not empty.
    fn direct_bindings(&self, address: &str) -> bool {
        self.free_diverts.contains_key(address)
            || self.remote.get(address).is_some_and(|r| !r.is_empty())
            || self
                .addresses
                .get(address)
                .is_some_and(|e| !e.queues.is_empty() || !e.diverts.is_empty())
    }
}

impl AddressEntry {
    fn new(info: AddressInfo) -> Self {
        Self {
            info,
            created_at: crate::message::now_millis(),
            binding_removed_at: -1,
            swept: false,
            queues: Vec::new(),
            diverts: Vec::new(),
            routed: AtomicI64::new(0),
            unrouted: AtomicI64::new(0),
            paused: false,
            pause_record: -1,
            wild: std::sync::OnceLock::new(),
        }
    }
}

/// An address's statistics and state for management (`AddressControl`).
#[derive(Clone)]
pub struct AddressStatus {
    pub info: AddressInfo,
    pub created_at: i64,
    pub routed: i64,
    pub unrouted: i64,
    pub paused: bool,
    pub persisted_pause: bool,
    pub queues: Vec<Queue>,
    pub diverts: Vec<Arc<Divert>>,
}

#[derive(Default)]
struct State {
    addresses: HashMap<Name, AddressEntry>,
    /// Diverts bound to an address that does not exist (a `DivertBinding`
    /// needs no `AddressInfo`): routed through as an address's are, once
    /// a send reaches the address, or one its wildcard matches. The entry's
    /// address information is a placeholder.
    free_diverts: HashMap<Name, AddressEntry>,
    queues: HashMap<Name, Queue>,
    /// Remote queue bindings by address, in the order they came; an
    /// address need not exist here for the other broker's queues to.
    remote: HashMap<Name, Vec<Arc<crate::remote_binding::RemoteBinding>>>,
    /// How many of `remote`'s addresses are wildcard addresses: only then
    /// are they looked through for an address they match.
    wild_remote: usize,
    /// `BindingsImpl.messageLoadBalancingType` by address: `OFF` until a
    /// remote binding brings its cluster connection's.
    load_balancing: HashMap<Name, saranga_config::MessageLoadBalancing>,
}

/// A notification listener: the notification's type and properties.
pub type NotificationListener = Arc<
    dyn Fn(crate::notifications::NotificationType, &[(&'static str, saranga_buffer::PropertyValue)])
        + Send
        + Sync,
>;

pub struct PostOffice {
    /// Handed to queues, which route through the post office when they
    /// move messages.
    me: Weak<PostOffice>,
    state: RwLock<State>,
    settings: Arc<dyn SettingsRepository>,
    filters: Arc<dyn FilterFactory>,
    ids: Arc<IdGenerator>,
    wildcard: WildcardConfig,
    duplicates: crate::duplicate::DuplicateIdCaches,
    paging: Arc<crate::paging::PagingManager>,
    /// The bindings-journal records of persisted configurations, by key
    /// (`mapPersistedAddressSettings`, `mapPersistedDivertConfigurations`).
    persisted: Mutex<Persisted>,
    /// Management notifications, once the broker is active.
    notifier: RwLock<Option<crate::notifications::Notifier>>,
    /// `ManagementService.addNotificationListener`: told of each
    /// notification as it is sent.
    listeners: RwLock<Vec<NotificationListener>>,
    /// The broker's plugins.
    plugins: Arc<crate::plugin::Plugins>,
    /// `CopyOnWriteBindings.BindingIndex`: the next binding to try of each
    /// routing name of each address.
    positions: Mutex<HashMap<(Name, Name), usize>>,
    /// Some position in `positions` is not 0.
    balanced: AtomicBool,
    /// Whether `has_wild` reflects the current `state.addresses`.
    wild_checked: AtomicBool,
    /// Whether any address in `state.addresses` is a wildcard pattern.
    has_wild: AtomicBool,
    /// The broker's grouping handler, when it has one.
    grouping: std::sync::OnceLock<Arc<crate::grouping::GroupingHandler>>,
    /// The large-message store and the journal's record size, for a
    /// divert's transformed copy (`checkLargeMessage`).
    large: std::sync::OnceLock<(Arc<crate::large::LargeMessageStore>, usize)>,
    /// Set when the broker stops: its reapers end.
    stopped: AtomicBool,
    /// `getInternalNamingPrefix`.
    internal_prefix: std::sync::OnceLock<String>,
    /// `persist-delivery-count-before-delivery` (`strictUpdateDeliveryCount`).
    strict_delivery_count: AtomicBool,
    /// The mirror sources installed.
    mirrors: crate::mirror::Mirrors,
    /// What the last deployment of the configured addresses wrote into
    /// their queues' configurations.
    deployed: Mutex<Vec<crate::reload::DeployedQueue>>,
    /// Addresses removed whose paging store, duplicate-ID cache and
    /// retroactive resources are still being cleaned up, by name: an
    /// address of the same name is not made until they are, or the
    /// clean-up would take what the new one has just made.
    retiring: (Mutex<HashSet<Name>>, std::sync::Condvar),
}

/// An address name being cleaned up after its removal; dropping it lets an
/// address of that name be made again, whatever ended the clean-up.
struct Retiring<'a> {
    post_office: &'a PostOffice,
    name: Name,
}

impl Drop for Retiring<'_> {
    fn drop(&mut self) {
        let (set, cleaned) = &self.post_office.retiring;
        set.lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&*self.name);
        cleaned.notify_all();
    }
}

#[derive(Default)]
struct Persisted {
    address_settings: HashMap<String, i64>,
    /// Each journaled divert's record and configuration
    /// (`mapPersistedDivertConfigurations`).
    diverts: HashMap<String, (i64, DivertDeployment)>,
}

impl PostOffice {
    pub fn new(
        settings: Arc<dyn SettingsRepository>,
        filters: Arc<dyn FilterFactory>,
        ids: Arc<IdGenerator>,
        wildcard: WildcardConfig,
        duplicates: crate::duplicate::DuplicateIdCaches,
        paging: Arc<crate::paging::PagingManager>,
    ) -> Arc<Self> {
        Arc::new_cyclic(|me| Self {
            me: me.clone(),
            state: RwLock::default(),
            settings,
            filters,
            ids,
            wildcard,
            duplicates,
            paging,
            persisted: Mutex::default(),
            notifier: RwLock::default(),
            listeners: RwLock::default(),
            plugins: Arc::default(),
            positions: Mutex::default(),
            balanced: AtomicBool::new(false),
            wild_checked: AtomicBool::new(true),
            has_wild: AtomicBool::new(false),
            grouping: std::sync::OnceLock::new(),
            large: std::sync::OnceLock::new(),
            stopped: AtomicBool::new(false),
            internal_prefix: std::sync::OnceLock::new(),
            strict_delivery_count: AtomicBool::new(false),
            mirrors: crate::mirror::Mirrors::default(),
            deployed: Mutex::default(),
            retiring: Default::default(),
        })
    }

    /// What the last deployment of the configured addresses wrote into
    /// their queues' configurations, as Artemis's deployment writes into
    /// the `QueueConfiguration`s of the configuration it runs on.
    pub fn deployed_queues(&self) -> Vec<crate::reload::DeployedQueue> {
        self.deployed
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub(crate) fn set_deployed_queues(&self, deployed: Vec<crate::reload::DeployedQueue>) {
        *self.deployed.lock().unwrap_or_else(|e| e.into_inner()) = deployed;
    }

    /// `internal-naming-prefix`, set once at start.
    pub fn set_internal_prefix(&self, prefix: String) {
        let _ = self.internal_prefix.set(prefix);
    }

    /// `persist-delivery-count-before-delivery`, set at start: a durable
    /// message's delivery count is journaled as it is delivered, not when
    /// it comes back.
    pub fn set_strict_delivery_count(&self, on: bool) {
        self.strict_delivery_count.store(on, Ordering::Relaxed);
    }

    pub fn strict_delivery_count(&self) -> bool {
        self.strict_delivery_count.load(Ordering::Relaxed)
    }

    /// `getInternalNamingPrefix`.
    pub fn internal_prefix(&self) -> &str {
        self.internal_prefix
            .get()
            .map_or("$.artemis.internal.", String::as_str)
    }

    /// The broker stopped: the reapers end.
    pub fn mark_stopped(&self) {
        self.stopped.store(true, Ordering::Release);
    }

    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::Acquire)
    }

    /// The store a divert's transformed copy too large for one journal
    /// record goes to, and that record size.
    pub fn set_large_messages(&self, store: Arc<crate::large::LargeMessageStore>, max: usize) {
        let _ = self.large.set((store, max));
    }

    /// `setGroupingHandler`.
    pub fn set_grouping(&self, handler: Arc<crate::grouping::GroupingHandler>) {
        let _ = self.grouping.set(handler);
    }

    /// `getGroupingHandler`.
    pub fn grouping(&self) -> Option<&Arc<crate::grouping::GroupingHandler>> {
        self.grouping.get()
    }

    /// The node ID local cluster names end with, once the broker is
    /// active.
    fn node_id(&self) -> Option<String> {
        self.notifier_guard()
            .as_ref()
            .map(|n| n.node_id().to_owned())
    }

    /// The broker's plugins (`getBrokerPlugins`).
    pub fn plugins(&self) -> &Arc<crate::plugin::Plugins> {
        &self.plugins
    }

    /// Notifications are sent from now on (the broker is active).
    pub fn set_notifier(&self, notifier: crate::notifications::Notifier) {
        *self.notifier.write().unwrap_or_else(|e| e.into_inner()) = Some(notifier);
    }

    /// `ManagementService.sendNotification`; nothing before the broker is
    /// active. `props` builds the properties from the notifier (for the
    /// notification address and cluster names).
    pub fn notify(
        &self,
        kind: crate::notifications::NotificationType,
        props: impl FnOnce(
            &crate::notifications::Notifier,
        ) -> Vec<(&'static str, saranga_buffer::PropertyValue)>,
    ) {
        let guard = self.notifier.read().unwrap_or_else(|e| e.into_inner());
        if let Some(n) = guard.as_ref() {
            let props = props(n);
            for l in self
                .listeners
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
            {
                l(kind, &props);
            }
            n.send(kind, props, self.ids.next());
        }
    }

    /// `ManagementService.addNotificationListener`.
    pub fn add_notification_listener(&self, listener: NotificationListener) {
        self.listeners
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .push(listener);
    }

    pub(crate) fn notifier_guard(
        &self,
    ) -> std::sync::RwLockReadGuard<'_, Option<crate::notifications::Notifier>> {
        self.notifier.read().unwrap_or_else(|e| e.into_inner())
    }

    /// `BINDING_ADDED`, `BINDING_REMOVED` and `BINDING_UPDATED` of a queue.
    fn notify_queue_binding(&self, kind: crate::notifications::NotificationType, q: &Queue) {
        use crate::notifications::{NotificationType as T, hdr, string};
        use saranga_buffer::PropertyValue as V;
        let c = q.config();
        let filter = q.filter_string();
        let (name, address, id) = (c.name.to_string(), c.address.to_string(), q.id());
        let routing_name = routing_name(q);
        self.notify(kind, move |n| {
            let cluster = n.cluster_name(&name);
            match kind {
                T::BindingAdded => {
                    let mut p = vec![
                        (hdr::BINDING_TYPE, V::Int(0)),
                        (hdr::ADDRESS, string(Some(&address))),
                        (hdr::CLUSTER_NAME, string(Some(&cluster))),
                        (hdr::ROUTING_NAME, string(Some(&routing_name))),
                        (hdr::BINDING_ID, V::Long(id)),
                        (hdr::DISTANCE, V::Int(0)),
                    ];
                    if let Some(f) = &filter {
                        p.push((hdr::FILTERSTRING, string(Some(f))));
                    }
                    p
                }
                T::BindingRemoved => vec![
                    (hdr::ADDRESS, string(Some(&address))),
                    (hdr::CLUSTER_NAME, string(Some(&cluster))),
                    (hdr::ROUTING_NAME, string(Some(&routing_name))),
                    (hdr::DISTANCE, V::Int(0)),
                    (hdr::BINDING_ID, V::Long(id)),
                    (hdr::FILTERSTRING, string(filter.as_deref())),
                ],
                _ => {
                    let mut p = vec![(hdr::CLUSTER_NAME, string(Some(&cluster)))];
                    if let Some(f) = &filter {
                        p.push((hdr::FILTERSTRING, string(Some(f))));
                    }
                    p.push((hdr::DISTANCE, V::Int(0)));
                    p.push((hdr::ADDRESS, string(Some(&address))));
                    p
                }
            }
        });
    }

    /// `PostOfficeImpl.addBinding` of a remote queue: routed to from now
    /// on, and told as `BINDING_ADDED`. Its address balances messages as
    /// its cluster connection says.
    pub fn add_remote_binding(&self, binding: Arc<RemoteBinding>) {
        {
            let mut state = self.write();
            state
                .load_balancing
                .insert(binding.address().clone(), binding.load_balancing());
            let address = binding.address().clone();
            if !state.remote.contains_key(&address) && self.wildcard.is_wild(&address) {
                state.wild_remote += 1;
            }
            state
                .remote
                .entry(address)
                .or_default()
                .push(binding.clone());
        }
        use crate::notifications::{NotificationType as T, hdr, string};
        use saranga_buffer::PropertyValue as V;
        self.notify(T::BindingAdded, move |_| {
            let mut p = vec![
                (
                    hdr::BINDING_TYPE,
                    V::Int(crate::remote_binding::BINDING_TYPE_REMOTE_QUEUE),
                ),
                (hdr::ADDRESS, string(Some(binding.address()))),
                (hdr::CLUSTER_NAME, string(Some(binding.unique_name()))),
                (hdr::ROUTING_NAME, string(Some(binding.routing_name()))),
                (hdr::BINDING_ID, V::Long(binding.id())),
                (hdr::DISTANCE, V::Int(binding.distance())),
            ];
            if let Some(f) = binding.filter() {
                p.push((hdr::FILTERSTRING, string(Some(f.text()))));
            }
            p
        });
    }

    /// `PostOfficeImpl.removeBinding` of a remote queue, told as
    /// `BINDING_REMOVED`.
    pub fn remove_remote_binding(&self, unique_name: &str) -> Option<Arc<RemoteBinding>> {
        let binding = {
            let mut state = self.write();
            let (address, i) = state.remote.iter().find_map(|(a, bs)| {
                bs.iter()
                    .position(|b| &**b.unique_name() == unique_name)
                    .map(|i| (a.clone(), i))
            })?;
            let bindings = state.remote.get_mut(&address).expect("found");
            let b = bindings.remove(i);
            if bindings.is_empty() {
                state.remote.remove(&address);
                if self.wildcard.is_wild(&address) {
                    state.wild_remote -= 1;
                }
            }
            b
        };
        if let Some(e) = self.write().addresses.get_mut(binding.address()) {
            e.binding_removed_at = crate::message::now_millis();
        }
        use crate::notifications::{NotificationType as T, hdr, string};
        use saranga_buffer::PropertyValue as V;
        let b = binding.clone();
        self.notify(T::BindingRemoved, move |_| {
            vec![
                (hdr::ADDRESS, string(Some(b.address()))),
                (hdr::CLUSTER_NAME, string(Some(b.unique_name()))),
                (hdr::ROUTING_NAME, string(Some(b.routing_name()))),
                (hdr::DISTANCE, V::Int(b.distance())),
                (hdr::BINDING_ID, V::Long(b.id())),
                (
                    hdr::FILTERSTRING,
                    string(b.filter().as_ref().map(|f| f.text())),
                ),
            ]
        });
        Some(binding)
    }

    /// The remote binding with this unique (cluster) name.
    pub fn remote_binding(&self, unique_name: &str) -> Option<Arc<RemoteBinding>> {
        self.read()
            .remote
            .values()
            .flatten()
            .find(|b| &**b.unique_name() == unique_name)
            .cloned()
    }

    /// Every remote binding, by address.
    pub fn remote_bindings(&self, address: &str) -> Vec<Arc<RemoteBinding>> {
        self.read().remote.get(address).cloned().unwrap_or_default()
    }

    fn persisted(&self) -> std::sync::MutexGuard<'_, Persisted> {
        self.persisted.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The configured settings for an address, merged over its matches,
    /// for `getAddressSettingsAsJSON`.
    pub fn settings_configured(&self, address: &str) -> Option<saranga_config::AddressSettings> {
        self.settings.configured(address)
    }

    /// Every address-settings match with its settings as configured, and
    /// whether management added it.
    pub fn settings_entries(&self) -> Vec<(String, saranga_config::AddressSettings, bool)> {
        self.settings.entries()
    }

    /// The address-settings matches that apply to an address, most specific
    /// first, with their settings as configured.
    pub fn settings_matching(
        &self,
        address: &str,
    ) -> Vec<(String, saranga_config::AddressSettings)> {
        self.settings.matching(address)
    }

    /// Gives every page store its settings again.
    fn settings_changed(&self) {
        for store in self.paging.stores() {
            store.apply_settings(self.settings(store.address()));
        }
        self.retroactive_settings_changed();
    }

    /// `addAddressSettings(address, json)`: the settings apply to the match
    /// at once, and are journaled (`PersistedAddressSettingJSON`) to apply
    /// after a restart.
    pub fn add_address_settings(
        &self,
        address_match: &str,
        settings: saranga_config::AddressSettings,
        json: &str,
    ) -> Result<()> {
        if !self.settings.add_match(address_match, settings) {
            return Err(BrokerError::illegal_state(format!(
                "Invalid address match {address_match}"
            )));
        }
        self.settings_changed();
        if let Some(s) = self.ids.storage() {
            let body = saranga_storage::RecordCodec::encode(
                &saranga_storage::codec::PersistedAddressSettingJson {
                    address_match: address_match.into(),
                    json: json.into(),
                },
            );
            let old = self
                .persisted()
                .address_settings
                .get(address_match)
                .copied();
            let id = s
                .store_configuration(crate::storage::ids::ADDRESS_SETTING_RECORD_JSON, body, old)
                .map_err(Self::io)?;
            self.persisted()
                .address_settings
                .insert(address_match.to_owned(), id);
        }
        Ok(())
    }

    /// `removeAddressSettings`: the match goes, with its journal record.
    pub fn remove_address_settings(&self, address_match: &str) -> Result<()> {
        self.settings.remove_match(address_match);
        self.settings_changed();
        let old = self.persisted().address_settings.remove(address_match);
        if let (Some(old), Some(s)) = (old, self.ids.storage()) {
            s.delete_binding_record(old).map_err(Self::io)?;
        }
        Ok(())
    }

    /// A persisted address setting recovered from the bindings journal
    /// (`recoverStoredAddressSettings`).
    pub fn reload_address_settings(&self, record: i64, address_match: &str, json: &str) {
        use crate::management::Json;
        let values: Vec<(String, String)> = match Json::parse(json) {
            Ok(Json::Object(members)) => members
                .into_iter()
                .filter(|(_, v)| !v.is_null())
                .map(|(k, v)| {
                    let v = match v {
                        Json::String(s) => s,
                        other => other.to_string(),
                    };
                    (k, v)
                })
                .collect(),
            _ => {
                tracing::warn!("address settings for {address_match} are not JSON: {json}");
                return;
            }
        };
        match saranga_config::AddressSettings::from_named_values(&values) {
            Ok(settings) => {
                self.settings.add_match(address_match, settings);
                self.settings_changed();
            }
            Err(e) => tracing::warn!("address settings for {address_match}: {e}"),
        }
        self.persisted()
            .address_settings
            .insert(address_match.to_owned(), record);
    }

    pub fn paging(&self) -> &Arc<crate::paging::PagingManager> {
        &self.paging
    }

    /// The paging store of an address (`PagingManager.getPageStore`).
    pub fn paging_store(&self, address: &str) -> Arc<crate::paging::PagingStore> {
        self.paging.store(address, || self.settings(address))
    }

    /// `processRoute` with `PagingStore.page`: the queues of an address that
    /// pages get the message in its pages instead of a reference; a full
    /// address under DROP drops it, under FAIL refuses it. Returns what is
    /// left to route, and the page syncs to wait for.
    pub fn page_routed(
        &self,
        routed: Routed,
        tx: Option<&crate::transaction::TxRef>,
    ) -> Result<(Routed, Vec<crate::storage::Pending>)> {
        self.page_routed_mirrored(routed, tx, &crate::mirror::Mirroring::Enabled)
            .map(|p| (p.routed, p.pending))
    }

    /// [`PostOffice::page_routed`], each message then handed to the mirrors
    /// as `processRoute` does (`sendMessage`): a mirror taking it gets a
    /// reference in its store-and-forward queue, or a copy of its own
    /// (`copyMessageForPaging`) when the message was paged here or the
    /// queue pages. With `sync`, the waits for its peer are `replicated`.
    pub fn page_routed_mirrored(
        &self,
        routed: Routed,
        tx: Option<&crate::transaction::TxRef>,
        mirroring: &crate::mirror::Mirroring,
    ) -> Result<PageRouted> {
        let mirrors = match mirroring {
            crate::mirror::Mirroring::Disabled => Vec::new(),
            _ => self.mirrors.all(),
        };
        if mirrors.is_empty()
            && let [(r, queues)] = routed.as_slice()
            && let Some(first) = queues.first()
        {
            let address = first.config().address.clone();
            if queues[1..].iter().all(|q| q.config().address == address) {
                return match self.paging_store(&address).page(&r.message, tx, queues)? {
                    crate::paging::Paged::No => Ok(PageRouted {
                        routed,
                        ..PageRouted::default()
                    }),
                    crate::paging::Paged::Yes(p) => {
                        paged_added(tx, queues);
                        Ok(PageRouted {
                            pending: p.into_iter().collect(),
                            ..PageRouted::default()
                        })
                    }
                    crate::paging::Paged::Dropped => Ok(PageRouted::default()),
                };
            }
        }
        let mut out = PageRouted {
            routed: Vec::with_capacity(routed.len()),
            ..PageRouted::default()
        };
        for (r, queues) in routed {
            let routed_here = !queues.is_empty();
            let mut by_address: Vec<(Name, Vec<Queue>)> = Vec::new();
            for q in queues {
                let a = q.config().address.clone();
                match by_address.iter_mut().find(|(b, _)| *b == a) {
                    Some((_, g)) => g.push(q),
                    None => by_address.push((a, vec![q])),
                }
            }
            let mut keep = Vec::new();
            let (mut paged, mut dropped) = (false, false);
            for (address, group) in by_address {
                match self.paging_store(&address).page(&r.message, tx, &group)? {
                    crate::paging::Paged::No => keep.extend(group),
                    crate::paging::Paged::Yes(p) => {
                        paged_added(tx, &group);
                        out.pending.extend(p);
                        paged = true;
                    }
                    crate::paging::Paged::Dropped => dropped = true,
                }
            }
            let mut copies = Vec::new();
            if routed_here && !dropped {
                for m in &mirrors {
                    let Some(snf) = m.send_message(&r, mirroring.origin()) else {
                        continue;
                    };
                    let store = self.paging_store(&snf.config().address);
                    let id = if paged || store.is_paging() {
                        let Some(copy) = self.copy_for_mirror(&r) else {
                            // A large body that cannot be copied is not mirrored
                            // rather than page a copy with no recoverable body.
                            tracing::warn!(
                                "mirroring message {} to {}: its large body could not be copied",
                                r.message_id(),
                                snf.config().address
                            );
                            continue;
                        };
                        let id = copy.message_id();
                        match store.page(&copy.message, tx, std::slice::from_ref(&snf))? {
                            crate::paging::Paged::No => copies.push((copy, vec![snf])),
                            crate::paging::Paged::Yes(p) => {
                                paged_added(tx, std::slice::from_ref(&snf));
                                out.pending.extend(p);
                            }
                            crate::paging::Paged::Dropped => continue,
                        }
                        id
                    } else {
                        keep.push(snf);
                        r.message_id()
                    };
                    out.replicated.extend(m.sync_wait(id));
                }
            }
            if !keep.is_empty() {
                out.routed.push((r, keep));
            }
            out.routed.extend(copies);
        }
        Ok(out)
    }

    /// `AMQPMirrorControllerSource.routeMirrorCommand`: a message the
    /// broker makes goes to this one queue, unmirrored: in its pages when
    /// its address pages, else journaled (when durable) and added.
    pub fn route_to_queue(&self, r: MessageRef, queue: &Queue) {
        let paged = self.page_routed_mirrored(
            vec![(r, vec![queue.clone()])],
            None,
            &crate::mirror::Mirroring::Disabled,
        );
        let routed = match paged {
            Ok(p) => p.routed,
            Err(e) => {
                tracing::warn!("routing to {}: {e}", queue.name());
                return;
            }
        };
        for (m, queues) in routed {
            for q in queues {
                if q.is_durable_ref(&m)
                    && let Some(s) = self.ids.storage()
                {
                    let stored = (|| {
                        if m.message.durable_up() == 1 {
                            s.store_message(&m.message)?;
                        }
                        s.store_reference(q.id(), m.message_id(), true)
                    })();
                    if let Err(e) = stored {
                        tracing::warn!("routing to {}: {e}", q.name());
                    }
                }
                q.add(m.clone());
            }
        }
    }

    /// `AMQPMirrorControllerSource.copyMessageForPaging`: a copy with an ID
    /// of its own, the original's kept as `x-opt-amq-mr-id`.
    fn copy_for_mirror(&self, r: &MessageRef) -> Option<MessageRef> {
        let original = r.message.core();
        let mut core = original.clone();
        core.message_id = self.ids.next();
        core.properties.insert(
            saranga_buffer::SimpleString::from(crate::mirror::INTERNAL_ID),
            saranga_buffer::PropertyValue::Long(original.message_id),
        );
        let mut copy = MessageRef::new(r.message.copy(core)?);
        copy.scheduled_time = r.scheduled_time;
        Some(copy)
    }

    /// A new queue's cursor on its address's pages.
    fn subscribe(&self, id: i64, config: &QueueConfig) -> Arc<crate::paging::PageSubscription> {
        self.paging_store(&config.address)
            .subscribe(id, config.durable && !config.temporary)
    }

    /// A duplicate-ID cache by name, of the given size
    /// (`getDuplicateIDCache(address, size)`).
    pub fn named_duplicate_cache(&self, name: &str, size: i32) -> crate::duplicate::CacheRef {
        self.duplicates.get(name, Some(size))
    }

    /// `duplicateIDCacheExists`.
    pub fn duplicate_cache_exists(&self, name: &str) -> bool {
        self.duplicates.exists(name)
    }

    /// `deleteDuplicateCache`: the address's cache and its bridges'
    /// (`BRIDGE.<address>`), with their records.
    pub fn delete_duplicate_cache(&self, name: &str) {
        let ids = self.ids.clone();
        self.duplicates.delete(name, || ids.next());
        self.duplicates
            .delete(&format!("BRIDGE.{name}"), || ids.next());
    }

    /// The duplicate-ID cache of `address` (`getDuplicateIDCache`).
    pub fn duplicate_cache(&self, address: &str) -> crate::duplicate::CacheRef {
        let size = self.settings(address).id_cache_size;
        self.duplicates.get(address, size)
    }

    pub fn settings(&self, address: &str) -> Arc<AddressSettings> {
        self.settings.get_match(address)
    }

    pub fn filters(&self) -> &dyn FilterFactory {
        &*self.filters
    }

    /// The broker's wildcard syntax (`getWildcardConfiguration`).
    pub fn wildcard(&self) -> &WildcardConfig {
        &self.wildcard
    }

    pub fn ids(&self) -> &Arc<IdGenerator> {
        &self.ids
    }

    fn read(&self) -> std::sync::RwLockReadGuard<'_, State> {
        self.state.read().unwrap_or_else(|e| e.into_inner())
    }

    fn write(&self) -> std::sync::RwLockWriteGuard<'_, State> {
        let guard = self.state.write().unwrap_or_else(|e| e.into_inner());
        self.wild_checked.store(false, Ordering::Release);
        guard
    }

    /// The state, to make the address `name` in: once an address of that
    /// name removed has been cleaned up. It is waited for without the state
    /// (its clean-up takes it), and checked again with it.
    fn write_unretired(&self, name: &str) -> std::sync::RwLockWriteGuard<'_, State> {
        loop {
            self.wait_retired(name);
            let state = self.write();
            if state.addresses.contains_key(name) || !self.is_retiring(name) {
                return state;
            }
        }
    }

    fn is_retiring(&self, name: &str) -> bool {
        self.retiring
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(name)
    }

    fn wait_retired(&self, name: &str) {
        let (set, cleaned) = &self.retiring;
        let mut set = set.lock().unwrap_or_else(|e| e.into_inner());
        if !set.contains(name) {
            return;
        }
        crate::blocking::off_the_workers(|| {
            while set.contains(name) {
                set = cleaned.wait(set).unwrap_or_else(|e| e.into_inner());
            }
        });
    }

    /// Marks `name` as being cleaned up after its address went (with the
    /// state held); the guard returned ends it.
    fn retire(&self, name: &str) -> Retiring<'_> {
        self.retiring
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(name.into());
        Retiring {
            post_office: self,
            name: name.into(),
        }
    }

    fn io(e: saranga_journal::JournalError) -> BrokerError {
        BrokerError::new(saranga_core_protocol::ErrorType::IoError, e.to_string())
    }

    /// An address recovered from the bindings journal.
    pub fn reload_address(&self, info: AddressInfo) {
        let added = {
            let mut state = self.write();
            let added = !state.addresses.contains_key(&info.name);
            state
                .addresses
                .entry(info.name.clone())
                .or_insert_with(|| AddressEntry::new(info.clone()));
            added
        };
        if added {
            crate::audit::registered("AddressControlImpl", info.name.as_ref());
            self.plugins.each(|p| p.after_add_address(&info, true));
            self.retroactive_address_added(&info, true);
        }
    }

    /// A queue recovered from the bindings journal, under its persisted ID
    /// (`initQueues`). A name taken already gets a `-N` suffix.
    pub fn reload_queue(&self, id: i64, mut config: QueueConfig) -> Result<Queue> {
        let filter = self.filters.create(config.filter_string.as_deref())?;
        let mut state = self.write();
        let mut n = 0;
        let original = config.name.clone();
        while state.queues.contains_key(&config.name) {
            config.name = format!("{original}-{n}").into();
            n += 1;
        }
        if config.name != original {
            tracing::warn!(
                "AMQ222173: Queue {original} is duplicated during reload. This queue will be renamed as {}",
                config.name
            );
        }
        let entry = state
            .addresses
            .entry(config.address.clone())
            .or_insert_with(|| {
                AddressEntry::new(AddressInfo {
                    id: self.ids.next(),
                    name: config.address.clone(),
                    routing_types: RoutingTypes::of(config.routing_type),
                    auto_created: true,
                    temporary: false,
                    internal: config.internal,
                })
            });
        entry.info.routing_types.add(config.routing_type);
        let sub = self.subscribe(id, &config);
        let queue = Queue::spawn(
            id,
            config,
            filter,
            self.ids.clone(),
            self.me.clone(),
            Some(sub),
        );
        if entry.paused {
            queue.set_address_paused(true);
        }
        entry.queues.push(queue.clone());
        state.queues.insert(queue.name().clone(), queue.clone());
        drop(state);
        crate::audit::registered("QueueControlImpl", queue.name().as_ref());
        self.notify_queue_binding(crate::notifications::NotificationType::BindingAdded, &queue);
        // Recovered: bound, not created.
        self.plugins.each(|p| {
            let c = queue.config();
            p.after_add_binding(&c.name, &c.address);
        });
        Ok(queue)
    }

    pub fn address_info(&self, name: &str) -> Option<AddressInfo> {
        self.read().addresses.get(name).map(|e| e.info.clone())
    }

    /// `AddressInfo.setInternal(true)` on the address bound under `name`:
    /// in memory, its binding record left as it is.
    pub fn set_address_internal(&self, name: &str) {
        if let Some(e) = self.write().addresses.get_mut(name) {
            e.info.internal = true;
        }
    }

    pub fn has_address(&self, name: &str) -> bool {
        self.read().addresses.contains_key(name)
    }

    pub fn queue(&self, name: &str) -> Option<Queue> {
        self.read().queues.get(name).cloned()
    }

    pub fn queues(&self) -> Vec<Queue> {
        self.read().queues.values().cloned().collect()
    }

    pub fn addresses(&self) -> Vec<AddressInfo> {
        self.read()
            .addresses
            .values()
            .map(|e| e.info.clone())
            .collect()
    }

    /// `addOrUpdateAddressInfo`: creates the address, or replaces the routing
    /// types of an existing one (refusing to drop a type that still has
    /// queues).
    pub fn add_or_update_address(
        &self,
        name: &str,
        routing_types: RoutingTypes,
        auto_created: bool,
        temporary: bool,
    ) -> Result<AddressInfo> {
        let mut state = self.write_unretired(name);
        if let Some(entry) = state.addresses.get_mut(name) {
            if entry.info.routing_types != routing_types {
                for q in &entry.queues {
                    let t = q.config().routing_type;
                    if !routing_types.contains(t) {
                        return Err(BrokerError::invalid_routing_type_delete(t.name(), name));
                    }
                }
                let mut updated = entry.info.clone();
                updated.routing_types = routing_types;
                // updateAddressInfo: the binding is rewritten under a new ID.
                if !updated.temporary
                    && let Some(s) = self.ids.storage()
                {
                    updated.id = self.ids.next();
                    s.replace_binding(
                        entry.info.id,
                        updated.id,
                        crate::storage::ids::ADDRESS_BINDING_RECORD,
                        crate::recovery::address_binding(&updated),
                    )
                    .map_err(Self::io)?;
                    // A persisted pause names the address by its ID: it
                    // follows the address to the new one, or recovery
                    // drops it as naming no address and the address
                    // comes back unpaused.
                    if entry.pause_record >= 0 {
                        let record = s.store_address_status(updated.id).map_err(Self::io)?;
                        if let Err(e) = s.delete_binding_record(entry.pause_record) {
                            tracing::warn!("updating address {name}: {e}");
                        }
                        entry.pause_record = record;
                    }
                }
                entry.info = updated;
            }
            return Ok(entry.info.clone());
        }
        let mut info = AddressInfo {
            id: 0,
            name: name.into(),
            routing_types,
            auto_created,
            temporary,
            internal: false,
        };
        if !self.plugins.is_empty() {
            // beforeAddAddress, outside the lock: the address has no ID yet.
            drop(state);
            self.plugins.check(|p| p.before_add_address(&info, false))?;
            state = self.write_unretired(name);
            if state.addresses.contains_key(name) {
                drop(state);
                return self.add_or_update_address(name, routing_types, auto_created, temporary);
            }
        }
        info.id = self.ids.next();
        if !temporary && let Some(s) = self.ids.storage() {
            crate::recovery::store_address(s, &info).map_err(Self::io)?;
        }
        state
            .addresses
            .insert(info.name.clone(), AddressEntry::new(info.clone()));
        drop(state);
        crate::audit::registered("AddressControlImpl", info.name.as_ref());
        self.plugins.each(|p| p.after_add_address(&info, false));
        self.mirror_add_address(&info);
        self.retroactive_address_added(&info, false);
        Ok(info)
    }

    /// The auto-created address of an internal queue
    /// (`AddressInfo.setInternal`).
    fn add_internal_address(&self, name: &str, routing_type: RoutingType) -> Result<AddressInfo> {
        self.add_address_info(AddressInfo {
            id: 0,
            name: name.into(),
            routing_types: RoutingTypes::of(routing_type),
            auto_created: true,
            temporary: false,
            internal: true,
        })
        .map(|(info, _)| info)
    }

    /// `ActiveMQServerImpl.addAddressInfo`: adds the address as given
    /// (its ID aside) unless there is one of that name. Returns the
    /// address, and whether it was added.
    pub fn add_address_info(&self, mut info: AddressInfo) -> Result<(AddressInfo, bool)> {
        let name = info.name.clone();
        let mut state = self.write_unretired(&name);
        if let Some(entry) = state.addresses.get(&*name) {
            return Ok((entry.info.clone(), false));
        }
        if !self.plugins.is_empty() {
            drop(state);
            self.plugins.check(|p| p.before_add_address(&info, false))?;
            state = self.write_unretired(&name);
            if let Some(entry) = state.addresses.get(&*name) {
                return Ok((entry.info.clone(), false));
            }
        }
        info.id = self.ids.next();
        if !info.temporary
            && let Some(s) = self.ids.storage()
        {
            crate::recovery::store_address(s, &info).map_err(Self::io)?;
        }
        state
            .addresses
            .insert(info.name.clone(), AddressEntry::new(info.clone()));
        drop(state);
        crate::audit::registered("AddressControlImpl", info.name.as_ref());
        self.plugins.each(|p| p.after_add_address(&info, false));
        self.mirror_add_address(&info);
        self.retroactive_address_added(&info, false);
        Ok((info, true))
    }

    /// The mirror sources installed (`getMirrorControlSource`).
    pub fn mirrors(&self) -> &crate::mirror::Mirrors {
        &self.mirrors
    }

    fn mirror_add_address(&self, info: &AddressInfo) {
        for m in self.mirrors.all() {
            m.add_address(info);
        }
    }

    /// Adds a routing type to an address, creating it if needed (the
    /// auto-create paths).
    fn add_routing_type(
        &self,
        name: &str,
        routing_type: RoutingType,
        temporary: bool,
    ) -> Result<AddressInfo> {
        let mut types = self
            .address_info(name)
            .map(|i| i.routing_types)
            .unwrap_or_default();
        types.add(routing_type);
        self.add_or_update_address(name, types, true, temporary)
    }

    /// Removes an address that has no queues (`removeAddressInfo`).
    pub fn remove_address(&self, name: &str) -> bool {
        let mut state = self.write();
        let bound = state.direct_bindings(name);
        match state.addresses.get(name) {
            Some(entry) if !bound => {
                if !entry.info.temporary
                    && let Some(s) = self.ids.storage()
                    && let Err(e) = s.delete_binding(entry.info.id)
                {
                    tracing::warn!("removing address {name}: {e}");
                }
                // Its persisted pause goes with it, not at the next start.
                if entry.pause_record >= 0
                    && let Some(s) = self.ids.storage()
                    && let Err(e) = s.delete_binding_record(entry.pause_record)
                {
                    tracing::warn!("removing address {name}: {e}");
                }
                let info = state.addresses.remove(name).map(|e| e.info);
                // The name is free once its store, cache and retroactive
                // resources are gone: an address of the same name made
                // meanwhile would have them taken from it (Artemis cleans up
                // the last two under the post office's lock, the store after
                // it, by name).
                let retiring = self.retire(name);
                drop(state);
                #[cfg(test)]
                retire_tests::pause_after_release();
                self.forget_positions(|k| *k.0 != *name);
                // deletePageStore.
                self.paging().delete_store(name);
                self.remove_retroactive_resources(name);
                self.delete_duplicate_cache(name);
                drop(retiring);
                self.plugins
                    .each(|p| p.after_remove_address(name, info.as_ref()));
                if let Some(info) = &info {
                    for m in self.mirrors.all() {
                        m.delete_address(info);
                    }
                }
                true
            }
            // Positions a route to it left, as Artemis's lazily made
            // Bindings of an address that never was go with it.
            None => {
                drop(state);
                self.forget_positions(|k| *k.0 != *name);
                false
            }
            _ => false,
        }
    }

    /// `ActiveMQServerImpl.createQueue`. With `ignore_if_exists` an existing
    /// queue of that name is returned instead of an error.
    pub fn create_queue(&self, mut spec: QueueSpec, ignore_if_exists: bool) -> Result<Queue> {
        if spec.name.is_empty() {
            return Err(BrokerError::invalid_queue_name(&spec.name));
        }
        if let Some((address, q)) = self
            .read()
            .queues
            .get(&spec.name)
            .map(|q| (q.config().address.clone(), q.clone()))
        {
            return if ignore_if_exists {
                // An auto-delete that was under way stops.
                q.set_swept(false);
                Ok(q)
            } else {
                Err(BrokerError::queue_already_exists(&spec.name, &address))
            };
        }
        self.plugins.check(|p| p.before_create_queue(&spec))?;
        let settings = self.settings(&spec.address);
        spec.apply_dynamic_defaults(&settings);
        let auto_create_address = spec.auto_create_address == Some(true) || spec.temporary;
        let config = spec.resolve(&settings);

        match self.address_info(&config.address) {
            None if auto_create_address && config.internal => {
                self.add_internal_address(&config.address, config.routing_type)?;
            }
            None if auto_create_address => {
                self.add_or_update_address(
                    &config.address,
                    RoutingTypes::of(config.routing_type),
                    true,
                    config.temporary,
                )?;
            }
            None => return Err(BrokerError::address_does_not_exist(&config.address)),
            Some(info) if !info.routing_types.contains(config.routing_type) => {
                if auto_create_address {
                    self.add_routing_type(&config.address, config.routing_type, info.temporary)?;
                } else {
                    return Err(BrokerError::invalid_routing_type_for_address(
                        config.routing_type.name(),
                        &config.address,
                        &info.routing_types.describe(),
                    ));
                }
            }
            Some(_) => {}
        }

        let filter = self.filters.create(config.filter_string.as_deref())?;
        let mut state = self.write();
        // Re-check under the write lock; another session may have won.
        if let Some(q) = state.queues.get(&config.name) {
            return if ignore_if_exists {
                Ok(q.clone())
            } else {
                Err(BrokerError::queue_already_exists(
                    &config.name,
                    &q.config().address,
                ))
            };
        }
        let Some(entry) = state.addresses.get_mut(&config.address) else {
            return Err(BrokerError::address_does_not_exist(&config.address));
        };
        let id = self.ids.next();
        if config.durable
            && !config.temporary
            && let Some(s) = self.ids.storage()
        {
            s.add_binding(
                id,
                crate::storage::ids::QUEUE_BINDING_RECORD,
                crate::recovery::queue_binding(&config),
            )
            .map_err(Self::io)?;
        }
        let sub = self.subscribe(id, &config);
        let queue = Queue::spawn(
            id,
            config,
            filter,
            self.ids.clone(),
            self.me.clone(),
            Some(sub),
        );
        if entry.paused {
            queue.set_address_paused(true);
        }
        entry.queues.push(queue.clone());
        state.queues.insert(queue.name().clone(), queue.clone());
        drop(state);
        crate::audit::registered("QueueControlImpl", queue.name().as_ref());
        self.notify_queue_binding(crate::notifications::NotificationType::BindingAdded, &queue);
        self.plugins.each(|p| {
            let c = queue.config();
            p.after_add_binding(&c.name, &c.address);
        });
        self.copy_retroactive_messages(&queue);
        self.plugins.each(|p| p.after_create_queue(&queue));
        for m in self.mirrors.all() {
            m.create_queue(&queue);
        }
        Ok(queue)
    }

    /// `PostOfficeImpl.updateQueue` with `forceUpdate`, as configuration
    /// reload calls it: the queue named in `spec` takes the settings `spec`
    /// resolves to. Name, address, durability and the kind of queue stay.
    /// `Ok(None)` if there is no such queue.
    pub fn update_queue(&self, spec: QueueSpec) -> Result<Option<Queue>> {
        let Some(queue) = self.queue(&spec.name) else {
            return Ok(None);
        };
        let old = queue.config();
        let wanted = spec.resolve(&self.settings(&old.address));
        if wanted.max_consumers != -1 && queue.consumer_count() > wanted.max_consumers {
            return Err(BrokerError::invalid_max_consumers_update(
                &old.name,
                wanted.max_consumers,
                queue.consumer_count(),
            ));
        }
        let info = self.address_info(&old.address);
        if let Some(info) = &info
            && !info.routing_types.contains(wanted.routing_type)
        {
            return Err(BrokerError::invalid_routing_type_update(
                &old.name,
                wanted.routing_type.name(),
                &old.address,
                &info.routing_types.describe(),
            ));
        }
        let mut new = (*old).clone();
        new.max_consumers = wanted.max_consumers;
        new.routing_type = wanted.routing_type;
        new.purge_on_no_consumers = wanted.purge_on_no_consumers;
        new.enabled = wanted.enabled;
        new.exclusive = wanted.exclusive;
        new.group_rebalance = wanted.group_rebalance;
        new.group_rebalance_pause_dispatch = wanted.group_rebalance_pause_dispatch;
        new.group_buckets = wanted.group_buckets;
        new.group_first_key = wanted.group_first_key;
        new.non_destructive = wanted.non_destructive;
        new.consumers_before_dispatch = wanted.consumers_before_dispatch;
        new.delay_before_dispatch = wanted.delay_before_dispatch;
        new.configuration_managed = wanted.configuration_managed;
        new.user = wanted.user;
        new.ring_size = wanted.ring_size;
        // An empty filter is no filter (`FilterImpl.createFilter("")`).
        let filter_string = wanted.filter_string.filter(|f| !f.trim().is_empty());
        new.filter_string = filter_string.clone();
        let filter = if filter_string == queue.filter_string() {
            None
        } else {
            let compiled = self.filters.create(filter_string.as_deref())?;
            Some((filter_string, compiled))
        };
        if new == *old && filter.is_none() {
            return Ok(Some(queue));
        }
        if new.durable
            && !new.temporary
            && let Some(s) = self.ids.storage()
        {
            s.update_binding(
                queue.id(),
                crate::storage::ids::QUEUE_BINDING_RECORD,
                crate::recovery::queue_binding(&new),
            )
            .map_err(Self::io)?;
        }
        let filter_changed = filter.is_some();
        queue.update(new, filter);
        if filter_changed {
            self.notify_queue_binding(
                crate::notifications::NotificationType::BindingUpdated,
                &queue,
            );
        }
        Ok(Some(queue))
    }

    /// `ActiveMQServerImpl.destroyQueue`. With `check_consumers` a queue that
    /// still has consumers is refused. An auto-created address left without
    /// queues is removed when `auto_delete_address`.
    pub fn delete_queue(
        &self,
        name: &str,
        check_consumers: bool,
        auto_delete_address: bool,
    ) -> Result<()> {
        self.delete_queue_forcing(
            name,
            check_consumers,
            auto_delete_address,
            auto_delete_address,
        )
    }

    /// [`PostOffice::delete_queue`] for a caller that removes the address
    /// itself (`forceAutoDeleteAddress`, as the plugins are told). The
    /// address is looked at once the queue's actor has dropped its
    /// messages, by the actor.
    pub fn delete_queue_forcing(
        &self,
        name: &str,
        check_consumers: bool,
        auto_delete_address: bool,
        force_auto_delete_address: bool,
    ) -> Result<()> {
        let then: Option<AfterDelete> = auto_delete_address.then(|| {
            Box::new(|po: &PostOffice, address: &str, durable: bool| {
                if po.address_auto_deletable(address, durable) {
                    po.remove_address(address);
                }
            }) as AfterDelete
        });
        self.remove_queue(
            name,
            check_consumers,
            force_auto_delete_address,
            then,
            false,
        )
    }

    /// `performAutoDeleteQueue`: `destroyQueue` with `checkMessageCount`,
    /// so a queue that took more messages than its auto-delete count since
    /// the reaper looked at it stays.
    pub fn auto_delete_queue(&self, name: &str) -> Result<()> {
        self.remove_queue(name, true, false, None, true)
    }

    /// [`PostOffice::delete_queue`], returning once the queue's messages are
    /// gone and its address removed when `auto_delete_address` takes it,
    /// as `destroyQueue` returns.
    pub async fn delete_queue_awaited(
        &self,
        name: &str,
        check_consumers: bool,
        auto_delete_address: bool,
    ) -> Result<()> {
        let (done, wait) = oneshot::channel();
        self.remove_queue(
            name,
            check_consumers,
            auto_delete_address,
            Some(Box::new(
                move |po: &PostOffice, address: &str, durable: bool| {
                    if auto_delete_address && po.address_auto_deletable(address, durable) {
                        po.remove_address(address);
                    }
                    let _ = done.send(());
                },
            )),
            false,
        )?;
        let _ = wait.await;
        Ok(())
    }

    /// Deletes a queue (`forceAutoDeleteAddress`) for a caller that removes
    /// the address itself: returns, once the queue's messages are gone,
    /// whether journaled ones were among them, for
    /// [`PostOffice::address_auto_deletable`].
    pub async fn delete_queue_reporting(&self, name: &str, check_consumers: bool) -> Result<bool> {
        let (done, wait) = oneshot::channel();
        self.remove_queue(
            name,
            check_consumers,
            true,
            Some(Box::new(move |_: &PostOffice, _: &str, durable: bool| {
                let _ = done.send(durable);
            })),
            false,
        )?;
        Ok(wait.await.unwrap_or(false))
    }

    /// The queue's binding goes and its actor drops its messages, then
    /// runs `then` (`deleteQueue` and what `destroyQueue` does after it).
    fn remove_queue(
        &self,
        name: &str,
        check_consumers: bool,
        force_auto_delete_address: bool,
        then: Option<AfterDelete>,
        check_messages: bool,
    ) -> Result<()> {
        let queue = self
            .queue(name)
            .ok_or_else(|| BrokerError::no_such_queue(name))?;
        if check_consumers && queue.consumer_count() > 0 {
            return Err(BrokerError::cannot_delete_queue_with_consumers(
                name,
                queue.consumer_count(),
            ));
        }
        let most = queue.config().auto_delete_message_count;
        if check_messages && most != -1 && queue.message_count() > most {
            return Err(BrokerError::cannot_delete_queue_with_messages(
                name,
                queue.message_count(),
            ));
        }
        self.plugins.check(|p| p.before_destroy_queue(name))?;
        // Checked again with the queue closed to new consumers: one that
        // came since the check above keeps it.
        match queue.close_for_delete(check_consumers) {
            Ok(()) => {}
            Err(crate::queue::CloseRefused::Consumers(n)) => {
                return Err(BrokerError::cannot_delete_queue_with_consumers(name, n));
            }
            // Another deletion took it (`removeBinding` finds nothing).
            Err(crate::queue::CloseRefused::Closed) => {
                return Err(BrokerError::no_such_queue(name));
            }
        }
        for m in self.mirrors.all() {
            m.delete_queue(&queue);
        }
        let address = queue.config().address.clone();
        self.plugins
            .each(|p| p.before_remove_binding(name, &address));
        {
            let mut state = self.write();
            // This queue, not one made again under its name since.
            if state.queues.get(name).is_some_and(|q| q == &queue) {
                state.queues.remove(name);
            }
            if let Some(entry) = state.addresses.get_mut(&address) {
                entry.queues.retain(|q| q != &queue);
                entry.binding_removed_at = crate::message::now_millis();
            }
            let routing = self::routing_name(&queue);
            let still_bound = state.addresses.get(&address).is_some_and(|e| {
                e.queues.iter().any(|q| self::routing_name(q) == routing)
                    || e.diverts.iter().any(|d| *d.routing_name == *routing)
            }) || self
                .bound_remote(&state, &address)
                .iter()
                .any(|r| **r.routing_name() == *routing);
            drop(state);
            if !still_bound {
                self.forget_positions(|k| *k.0 != *address || *k.1 != *routing);
            }
        }
        if queue.is_durable()
            && let Some(s) = self.ids.storage()
            && let Err(e) = s.delete_binding(queue.id())
        {
            tracing::warn!("deleting queue {name}: {e}");
        }
        queue.forget_persisted_pause();
        // `removeBinding` with `deleteData`: once nothing routes from the
        // address, its duplicate IDs go, so a queue made there again
        // takes what the old one had seen.
        if !self.has_bindings(&address) {
            self.delete_duplicate_cache(&address);
        }
        self.notify_queue_binding(
            crate::notifications::NotificationType::BindingRemoved,
            &queue,
        );
        queue.unsubscribe();
        match then {
            None => queue.shutdown(),
            Some(then) => {
                let me = self.me.clone();
                let address = address.clone();
                queue.shutdown_then(Box::new(move |durable| {
                    if let Some(po) = me.upgrade() {
                        then(&po, &address, durable);
                    }
                }));
            }
        }
        self.plugins.each(|p| {
            p.after_remove_binding(name, &address);
            p.after_destroy_queue(&queue, check_consumers, force_auto_delete_address);
        });
        Ok(())
    }

    /// Whether deleting a queue takes its address along, its messages
    /// dropped: the address was auto-created, is not bound any more and is
    /// not to wait (`auto-delete-addresses-delay` 0). `durable` says the
    /// queue had journaled messages, whose size `deleteQueue` releases only
    /// once the journal has their deletes, so they still bind the address
    /// when `destroyQueue` looks.
    pub fn address_auto_deletable(&self, address: &str, durable: bool) -> bool {
        self.address_info(address).is_some_and(|i| i.auto_created)
            && !durable
            && !self.is_address_bound(address)
            && self.settings(address).auto_delete_addresses_delay == 0
    }

    /// `PostOfficeImpl.isAddressBound`: something is bound to the address,
    /// or messages sent to it are still held (by queues of other addresses,
    /// such as wildcard ones), its size above 0.
    pub fn is_address_bound(&self, address: &str) -> bool {
        self.has_direct_bindings(address)
            || self
                .paging
                .existing_store(address)
                .is_some_and(|s| s.address_size() > 0)
    }

    /// `PostOfficeImpl.reapAddresses`: removes the auto-delete queues and
    /// auto-created addresses nothing uses any more. A queue or address
    /// must be found removable on two passes in a row, except on the
    /// `initial` pass at startup, which removes empty ones at once.
    pub fn reap(&self, initial: bool) {
        let now = crate::message::now_millis();
        for q in self.queues() {
            let c = q.config();
            let s = self.settings(&c.address);
            let delay_passed = if s.auto_delete_queues_skip_usage_check {
                now - q.created_at() >= c.auto_delete_delay
            } else {
                now - q.consumer_removed_at() >= c.auto_delete_delay
            };
            let used = q.was_used()
                || q.consumer_removed_at() != -1
                || s.auto_delete_queues_skip_usage_check;
            let eligible = c.auto_delete
                && !q.is_deleted()
                && q.consumer_count() == 0
                && (initial || delay_passed)
                && (c.auto_delete_message_count == -1
                    || q.message_count() <= c.auto_delete_message_count)
                && (initial || used);
            if !eligible {
                q.set_swept(false);
                continue;
            }
            let valid_initial =
                initial && q.message_count() == 0 && !self.paging_store(&c.address).is_paging();
            if valid_initial || q.swept() {
                tracing::info!(
                    "AMQ224112: Auto removing queue {} with queueID={} on address={}",
                    q.name(),
                    q.id(),
                    c.address
                );
                if let Err(e) = self.auto_delete_queue(q.name()) {
                    tracing::error!(
                        "AMQ224065: Failed to remove auto-created queue {}: {e}",
                        q.name()
                    );
                }
            } else {
                q.set_swept(true);
            }
        }
        let names: Vec<Name> = self.read().addresses.keys().cloned().collect();
        for name in names {
            let s = self.settings(&name);
            // isAddressBound's size half; the bindings are looked at below.
            let held = self
                .paging
                .existing_store(&name)
                .is_some_and(|s| s.address_size() > 0);
            let remove = {
                let mut state = self.write();
                let bound = state.direct_bindings(&name);
                let Some(entry) = state.addresses.get_mut(&name) else {
                    continue;
                };
                let delay_passed = if s.auto_delete_addresses_skip_usage_check {
                    now - entry.created_at >= s.auto_delete_addresses_delay
                } else {
                    now - entry.binding_removed_at >= s.auto_delete_addresses_delay
                };
                let used =
                    entry.binding_removed_at != -1 || s.auto_delete_addresses_skip_usage_check;
                let removable = s.auto_delete_addresses
                    && entry.info.auto_created
                    && !bound
                    && !held
                    && (initial || used)
                    && (initial || delay_passed);
                if !removable {
                    entry.swept = false;
                    false
                } else if initial || entry.swept {
                    true
                } else {
                    entry.swept = true;
                    false
                }
            };
            if remove {
                tracing::info!("AMQ224113: Auto removing address {name}");
                self.remove_address(&name);
            }
        }
    }

    /// `ActiveMQServerImpl.queueQuery`.
    pub fn queue_query(&self, name: &str) -> QueueQueryResult {
        let real = queue_name_of(name);
        if let Some(q) = self.queue(real) {
            let c = q.config();
            let s = self.settings(&c.address);
            return QueueQueryResult {
                name: c.name.clone(),
                address: c.address.clone(),
                durable: c.durable,
                temporary: c.temporary,
                filter_string: c.filter_string.clone(),
                consumer_count: q.consumer_count(),
                message_count: q.message_count(),
                exists: true,
                auto_create_queues: s.auto_create_queues,
                auto_created: c.auto_created,
                purge_on_no_consumers: c.purge_on_no_consumers,
                routing_type: c.routing_type,
                max_consumers: c.max_consumers,
                exclusive: Some(c.exclusive),
                group_rebalance: Some(c.group_rebalance),
                group_rebalance_pause_dispatch: Some(c.group_rebalance_pause_dispatch),
                group_buckets: Some(c.group_buckets),
                group_first_key: c.group_first_key.clone(),
                last_value: Some(c.last_value),
                last_value_key: c.last_value_key.clone(),
                non_destructive: Some(c.non_destructive),
                consumers_before_dispatch: Some(c.consumers_before_dispatch),
                delay_before_dispatch: Some(c.delay_before_dispatch),
                auto_delete: Some(c.auto_delete),
                auto_delete_delay: Some(c.auto_delete_delay),
                auto_delete_message_count: Some(c.auto_delete_message_count),
                default_consumer_window_size: Some(s.default_consumer_window_size),
                ring_size: Some(c.ring_size),
                enabled: Some(c.enabled),
                configuration_managed: Some(c.configuration_managed),
            };
        }
        let address = split_fqqn(name).0;
        let s = self.settings(address);
        let mut spec = QueueSpec::new(real, address);
        spec.apply_dynamic_defaults(&s);
        QueueQueryResult {
            name: spec.name,
            address: spec.address,
            durable: spec.durable,
            temporary: spec.temporary,
            filter_string: None,
            consumer_count: 0,
            message_count: 0,
            exists: false,
            auto_create_queues: s.auto_create_queues,
            auto_created: false,
            purge_on_no_consumers: spec.purge_on_no_consumers.unwrap_or(false),
            routing_type: spec.routing_type.unwrap_or(RoutingType::Multicast),
            max_consumers: spec.max_consumers.unwrap_or(-1),
            exclusive: spec.exclusive,
            group_rebalance: spec.group_rebalance,
            group_rebalance_pause_dispatch: spec.group_rebalance_pause_dispatch,
            group_buckets: spec.group_buckets,
            group_first_key: spec.group_first_key,
            last_value: spec.last_value,
            last_value_key: spec.last_value_key,
            non_destructive: spec.non_destructive,
            consumers_before_dispatch: spec.consumers_before_dispatch,
            delay_before_dispatch: spec.delay_before_dispatch,
            auto_delete: spec.auto_delete,
            auto_delete_delay: spec.auto_delete_delay,
            auto_delete_message_count: spec.auto_delete_message_count,
            default_consumer_window_size: Some(s.default_consumer_window_size),
            ring_size: spec.ring_size,
            enabled: None,
            configuration_managed: Some(false),
        }
    }

    /// `ActiveMQServerImpl.bindingQuery`. Older clients (`!new_fqqn`) asking
    /// with an FQQN get FQQN queue names back.
    pub fn binding_query(&self, address: &str, new_fqqn: bool) -> BindingQueryResult {
        let (real, fqqn_queue) = split_fqqn(address);
        let s = self.settings(real);
        let state = self.read();
        let entry = state.addresses.get(real);
        let mut queue_names: Vec<Name> = Vec::new();
        let mut push = |q: &Queue| {
            queue_names.push(if !new_fqqn && fqqn_queue.is_some() {
                format!("{real}{FQQN_SEPARATOR}{}", q.name()).into()
            } else {
                q.name().clone()
            });
        };
        if self.wildcard.is_wild(real) {
            for e in state.addresses.values() {
                if self.wildcard.matches(&e.info.name, real) {
                    e.queues.iter().for_each(&mut push);
                }
            }
        } else if let Some(e) = entry {
            e.queues.iter().for_each(&mut push);
        }
        // Remote queues are bindings of the address too.
        if !self.wildcard.is_wild(real) {
            for b in state.remote.get(real).into_iter().flatten() {
                queue_names.push(if !new_fqqn && fqqn_queue.is_some() {
                    format!("{real}{FQQN_SEPARATOR}{}", b.unique_name()).into()
                } else {
                    b.unique_name().clone()
                });
            }
        }
        BindingQueryResult {
            exists: entry.is_some(),
            routing_types: entry.map(|e| e.info.routing_types),
            queue_names,
            auto_create_queues: s.auto_create_queues,
            auto_create_addresses: s.auto_create_addresses,
            default_purge_on_no_consumers: s.default_purge_on_no_consumers,
            default_max_consumers: s.default_max_consumers,
            default_exclusive: s.default_exclusive_queue,
            default_last_value: s.default_last_value_queue,
            default_last_value_key: s.default_last_value_key.clone(),
            default_non_destructive: s.default_non_destructive,
            default_consumers_before_dispatch: s.default_consumers_before_dispatch,
            default_delay_before_dispatch: s.default_delay_before_dispatch,
        }
    }

    /// `ServerSessionImpl.checkAutoCreate`, for a send to `address` (which
    /// may be an FQQN) with the message's routing type.
    /// `ServerSessionImpl.checkAutoCreate`: makes sure the address (and,
    /// for anycast or a fully qualified name, the queue) exists, creating
    /// what the settings allow.
    pub fn check_auto_create(
        &self,
        address: &str,
        routing_type: Option<RoutingType>,
        creator: Creator<'_>,
    ) -> Result<AutoCreate> {
        self.check_auto_create_with(
            address,
            routing_type,
            creator,
            &AutoCreateOptions::default(),
        )
    }

    /// `checkAutoCreate(QueueConfiguration)`: as [`PostOffice::check_auto_create`]
    /// for a queue configuration that may be temporary (always creatable)
    /// or carry a durability and a filter.
    pub fn check_auto_create_with(
        &self,
        address: &str,
        routing_type: Option<RoutingType>,
        creator: Creator<'_>,
        options: &AutoCreateOptions,
    ) -> Result<AutoCreate> {
        use saranga_config::CheckType;
        let Some(routing_type) = routing_type else {
            return Ok(AutoCreate::Existed);
        };
        let temporary = options.temporary;
        let (real, fqqn_queue) = split_fqqn(address);
        let queue_name = fqqn_queue.unwrap_or(real);
        // What every send to an existing address finds, under one lock
        // and without the settings: the same answer as below.
        {
            let state = self.read();
            if let Some(e) = state.addresses.get(real)
                && e.info.routing_types.contains(routing_type)
            {
                if routing_type != RoutingType::Anycast && fqqn_queue.is_none() {
                    return Ok(AutoCreate::Existed);
                }
                if let Some(q) = state.queues.get(queue_name)
                    && (q.config().routing_type == RoutingType::Anycast || fqqn_queue.is_some())
                {
                    return Ok(AutoCreate::Existed);
                }
            }
        }
        let s = self.settings(real);
        let mut result = match self.address_info(real) {
            None if s.auto_create_addresses || temporary => {
                creator.check(real, None, CheckType::CreateAddress)?;
                self.add_routing_type(real, routing_type, temporary)?;
                AutoCreate::Created
            }
            None => return Ok(AutoCreate::NotFound),
            Some(info) if info.routing_types.contains(routing_type) => AutoCreate::Existed,
            Some(info) if s.auto_create_addresses || temporary => {
                creator.check(real, None, CheckType::CreateAddress)?;
                self.add_routing_type(real, routing_type, info.temporary)?;
                AutoCreate::Updated
            }
            Some(_) => return Ok(AutoCreate::NotFound),
        };
        if routing_type == RoutingType::Anycast || fqqn_queue.is_some() {
            match self.queue(queue_name) {
                None => {
                    if fqqn_queue.is_none() && self.matching_queue(real, routing_type).is_some() {
                        result = AutoCreate::Existed;
                    } else if s.auto_create_queues || temporary {
                        let mut spec = QueueSpec::new(queue_name, real);
                        spec.routing_type = Some(routing_type);
                        spec.auto_created = true;
                        spec.temporary = temporary;
                        spec.durable = options.durable.unwrap_or(!temporary);
                        spec.filter_string = options.filter.clone();
                        spec.user = creator.user.map(str::to_owned);
                        let check = if spec.durable {
                            CheckType::CreateDurableQueue
                        } else {
                            CheckType::CreateNonDurableQueue
                        };
                        creator.check(real, Some(queue_name), check)?;
                        match self.create_queue(spec, true) {
                            Ok(_) => result = AutoCreate::Created,
                            Err(e) => return Err(e),
                        }
                    } else {
                        return Ok(AutoCreate::NotFound);
                    }
                }
                Some(q) => {
                    if q.config().routing_type != RoutingType::Anycast && fqqn_queue.is_none() {
                        return Ok(AutoCreate::NotFound);
                    }
                }
            }
        }
        Ok(result)
    }

    /// `SimpleAddressManager.getMatchingQueue`: the queue named after the
    /// address if it has the routing type, else the first bound queue that
    /// does.
    fn matching_queue(&self, address: &str, routing_type: RoutingType) -> Option<Queue> {
        let state = self.read();
        let entry = state.addresses.get(address)?;
        entry
            .queues
            .iter()
            .find(|q| &**q.name() == address && q.config().routing_type == routing_type)
            .or_else(|| {
                entry
                    .queues
                    .iter()
                    .find(|q| q.config().routing_type == routing_type)
            })
            .cloned()
    }

    /// `PostOfficeImpl.route` without delivery: where a message sent to
    /// `address` goes, auto-creating what the settings allow. Each entry is
    /// a message and its queues: the message itself, then any copies
    /// diverts made. An empty result means no bindings (the message is
    /// dropped).
    pub fn route(
        &self,
        message: &MessageRef,
        address: &str,
        routing_type: Option<RoutingType>,
        creator: Creator<'_>,
    ) -> Result<Routed> {
        self.route_with(message, address, routing_type, creator, true)
    }

    /// [`route`](Self::route), auto-creating only with `auto_create`: a
    /// session's management reply (`doSend`) creates nothing.
    pub fn route_with(
        &self,
        message: &MessageRef,
        address: &str,
        routing_type: Option<RoutingType>,
        creator: Creator<'_>,
        auto_create: bool,
    ) -> Result<Routed> {
        let mut out = Vec::new();
        let plugins = &self.plugins;
        plugins.check(|p| p.before_message_route(&message.message))?;
        let cleared = clear_internal_properties(message);
        let message = cleared.as_ref().unwrap_or(message);
        match self.route_into(
            message,
            address,
            routing_type,
            Hop {
                auto_create,
                ..Hop::client(creator)
            },
            &mut out,
        ) {
            Ok(()) => {
                let status = crate::plugin::RoutingStatus::of(&out);
                plugins.each(|p| p.after_message_route(&message.message, status));
                Ok(out)
            }
            Err(e) => {
                plugins.each(|p| p.on_message_route_exception(&message.message, &e));
                Err(e)
            }
        }
    }

    /// `PostOfficeImpl.route` for a message the broker itself sends (a
    /// dead-letter or expiry copy): no auto-creation, and no bindings means
    /// no queues. A routing error (a plugin refusing the message, a divert
    /// that cannot copy it) is the caller's: a move fails on it and keeps
    /// its original, as Artemis's `move` throws out of its routing.
    pub fn route_internal(&self, message: &MessageRef, address: &str) -> Result<Routed> {
        let mut out = Vec::new();
        let routing_type = routing_type(message.message.core());
        let cleared = clear_internal_properties(message);
        let message = cleared.as_ref().unwrap_or(message);
        let plugins = &self.plugins;
        // A refusal by `beforeMessageRoute` is not a routing exception: it
        // comes before `route`'s `try`.
        plugins.check(|p| p.before_message_route(&message.message))?;
        let routed = self.route_into(message, address, routing_type, Hop::internal(), &mut out);
        match routed {
            Ok(()) => {
                let status = crate::plugin::RoutingStatus::of(&out);
                plugins.each(|p| p.after_message_route(&message.message, status));
                Ok(out)
            }
            Err(e) => {
                tracing::debug!("routing to {address}: {e}");
                plugins.each(|p| p.on_message_route_exception(&message.message, &e));
                Err(e)
            }
        }
    }

    /// `route` with a `bindingMove`: a moved or copied message goes to
    /// `queue` only, and the plugins are asked as for any route; one
    /// refusing it fails the move or copy, which keeps its original.
    pub fn route_moved(&self, message: &MessageRef, queue: Queue) -> Result<Routed> {
        let plugins = &self.plugins;
        // Before `route`'s `try`: no routing exception.
        plugins.check(|p| p.before_message_route(&message.message))?;
        let out = vec![(message.clone(), vec![queue])];
        let status = crate::plugin::RoutingStatus::of(&out);
        plugins.each(|p| p.after_message_route(&message.message, status));
        Ok(out)
    }

    /// `route` as a mirror target routes its peer's message
    /// (`AMQPMirrorControllerTarget.sendMessage`): no auto-creation, only
    /// local bindings (`LOCAL_ONLY`) and no diverts (`disableDivert`); with
    /// `target_queues`, only to those of the address's queues
    /// (`targetQueuesRouting`).
    pub fn route_mirrored(
        &self,
        message: &MessageRef,
        address: &str,
        target_queues: Option<&[String]>,
    ) -> Result<Routed> {
        if let Some(names) = target_queues {
            let (real, _) = split_fqqn(address);
            let state = self.read();
            let bound: &[Queue] = state
                .addresses
                .get(real)
                .map_or(&[], |e| e.queues.as_slice());
            let queues: Vec<Queue> = names
                .iter()
                .filter_map(|n| bound.iter().find(|q| &**q.name() == n.as_str()))
                .filter(|q| q.filter().is_none_or(|f| f.matches(&*message.message)))
                .cloned()
                .collect();
            drop(state);
            return Ok(match queues.is_empty() {
                true => Vec::new(),
                false => vec![(message.clone(), queues)],
            });
        }
        let mut out = Vec::new();
        let routing_type = routing_type(message.message.core());
        let plugins = &self.plugins;
        plugins.check(|p| p.before_message_route(&message.message))?;
        let routed = self.route_into(
            message,
            address,
            routing_type,
            Hop {
                mirror: true,
                ..Hop::internal()
            },
            &mut out,
        );
        match routed {
            Ok(()) => {
                let status = crate::plugin::RoutingStatus::of(&out);
                plugins.each(|p| p.after_message_route(&message.message, status));
                Ok(out)
            }
            Err(e) => {
                plugins.each(|p| p.on_message_route_exception(&message.message, &e));
                Err(e)
            }
        }
    }

    fn route_into(
        &self,
        message: &MessageRef,
        address: &str,
        routing_type: Option<RoutingType>,
        hop: Hop<'_>,
        out: &mut Routed,
    ) -> Result<()> {
        let Hop {
            auto_create,
            depth,
            to_dla,
            creator,
            mirror,
        } = hop;
        let (real, fqqn_queue) = split_fqqn(address);
        // Fast check under a single read lock when the address already exists
        // and has at least one local binding.
        let (has_addr, has_local) = if auto_create {
            let state = self.read();
            let free = state.free_diverts.contains_key(real);
            match state.addresses.get(real) {
                Some(e) => (true, free || !e.queues.is_empty() || !e.diverts.is_empty()),
                None => (false, false),
            }
        } else {
            (true, true)
        };
        // checkAddress
        if auto_create
            && !has_addr
            && self.check_auto_create(address, routing_type, creator)? == AutoCreate::NotFound
        {
            return Err(BrokerError::address_does_not_exist(real));
        }
        // `WildcardAddressManager.getBindingsForRoutingAddress`: with
        // wildcard routing, a wildcard address is for consumers only. Its
        // queues would otherwise take what is sent to every address it
        // matches.
        if self.wildcard.routing_enabled && self.wildcard.is_wild(address) {
            return Err(BrokerError::wildcard_on_producer(address));
        }
        // routeFromCluster: a message naming the queues it goes to
        // (`_AMQ_ROUTE_TO`, as `artemis data imp` and cluster bridges send
        // it) goes to those of the address's queues, unless an exclusive
        // divert takes it. The header goes. A message sent to one queue
        // (`address::queue`) reaches no other: the send was authorized for
        // that queue only.
        if let Some((ids, stripped)) = route_to(message)
            && !self.has_exclusive_divert(&stripped, real)
        {
            let queues = self.queues_by_id(real, fqqn_queue, &ids, &stripped);
            let routed = !queues.is_empty();
            self.count_route(real, routed);
            if routed {
                out.push((stripped, queues));
                return Ok(());
            }
            return self.unrouted(routed, &stripped, real, to_dla, out);
        }
        // simpleRoute: without a local binding, the address and its queue
        // may be created first.
        if auto_create
            && !has_local
            && !self.has_local_bindings(address)
            && self.check_auto_create(address, routing_type, creator)? == AutoCreate::NotFound
        {
            return Err(BrokerError::address_does_not_exist(real));
        }
        let bindings = self.bindings_route(message, address, routing_type, mirror);
        self.count_route(
            real,
            bindings.as_ref().is_some_and(|r| !r.queues.is_empty()),
        );
        let Some(Routes {
            queues,
            diverts,
            remote,
        }) = bindings
        else {
            return self.maybe_send_to_dla(message, real, to_dla, out);
        };
        // `simpleRoute` gives no bindings when the message reached no queue,
        // whatever bindings the address has (filters, routing types and
        // disabled queues can turn it away): `maybeSendToDLA` then. A
        // divert's copies route on their own and do not count.
        let routed = !queues.is_empty();
        if routed {
            out.push((with_route_context(message, &remote), queues));
        }
        // `disableDivert`: a mirror target's message is not diverted (the
        // peer sends the diverted copies on their own).
        if mirror {
            return self.unrouted(routed, message, real, to_dla, out);
        }
        if depth >= MAX_DIVERT_DEPTH {
            if !diverts.is_empty() {
                tracing::warn!(
                    "diverts from {real} nest deeper than {MAX_DIVERT_DEPTH}; not followed"
                );
            }
            return self.unrouted(routed, message, real, to_dla, out);
        }
        // DivertImpl.route
        for d in diverts {
            for forward in &d.forwarding {
                // The message is being routed to that address already.
                if forward == real {
                    continue;
                }
                let (copy, target) = {
                    let now = crate::message::now_millis();
                    let mut core = d.copy(message.message.core(), self.ids.next(), forward);
                    // `postOffice.route(copy)` goes to the copy's address,
                    // which a transformer may have changed.
                    let target = core
                        .address
                        .as_ref()
                        .map(|a| a.to_string())
                        .filter(|a| !a.is_empty())
                        .unwrap_or_else(|| forward.to_string());
                    let s = self.settings(&target);
                    crate::message::apply_expiry_delay(&mut core, &s, now);
                    let copied = match d.transformer.is_some() {
                        true => self.check_large_copy(message, core)?,
                        false => message.message.copy(core),
                    };
                    let Some(copied) = copied else {
                        // A large body that cannot be copied fails the
                        // send, as Artemis's `DivertImpl.route` fails on the
                        // copy `copy` gives as null: going on would lose
                        // the message an exclusive divert takes.
                        return Err(BrokerError::new(
                            saranga_core_protocol::ErrorType::IoError,
                            format!(
                                "diverting message {} to {forward}: its large body could not be copied",
                                message.message_id()
                            ),
                        ));
                    };
                    let mut r = MessageRef::new(copied);
                    r.scheduled_time = crate::message::scheduled_delivery_time(r.message.core());
                    (r, target)
                };
                let rt = routing_type_of(copy.message.core());
                self.route_into(
                    &copy,
                    &target,
                    rt,
                    Hop {
                        depth: depth + 1,
                        to_dla: false,
                        ..hop
                    },
                    out,
                )?;
            }
        }
        self.unrouted(routed, message, real, to_dla, out)
    }

    /// The copy of `message` a divert's transformer made: its body goes to
    /// a large-message file if it outgrew a journal record
    /// (`LargeServerMessageImpl.checkLargeMessage`, after `transform`). A
    /// large message is copied as it is. `None` when its large body could
    /// not be copied.
    fn check_large_copy(
        &self,
        message: &MessageRef,
        mut core: saranga_message::CoreMessage,
    ) -> Result<Option<Arc<crate::message::ServerMessage>>> {
        if message.message.is_large() {
            return Ok(message.message.copy(core));
        }
        let Some((store, max)) = self.large.get() else {
            return Ok(message.message.copy(core));
        };
        match crate::large::check_large_message(store, *max, || self.ids.next(), &mut core)
            .map_err(|e| {
                BrokerError::new(saranga_core_protocol::ErrorType::IoError, e.to_string())
            })? {
            // As a Core message (`toCore`).
            Some(body) => Ok(Some(crate::message::ServerMessage::new_large(core, body))),
            None => Ok(message.message.copy(core)),
        }
    }

    /// `maybeSendToDLA` for a message that reached no queue.
    fn unrouted(
        &self,
        routed: bool,
        message: &MessageRef,
        address: &str,
        to_dla: bool,
        out: &mut Routed,
    ) -> Result<()> {
        if routed {
            return Ok(());
        }
        self.maybe_send_to_dla(message, address, to_dla, out)
    }

    /// Whether an exclusive divert of `address` takes the message.
    fn has_exclusive_divert(&self, message: &MessageRef, address: &str) -> bool {
        let state = self.read();
        // A wildcard address's diverts are the matching address's too
        // (WildcardAddressManager), as in bindings_route.
        self.routing_entries(&state, address)
            .into_iter()
            .flat_map(|e| e.diverts.iter())
            .any(|d| {
                d.exclusive
                    && !d.forwards_only_to(address)
                    && d.filter
                        .as_ref()
                        .is_none_or(|f| f.matches(&*message.message))
            })
    }

    /// The queues of `address` with these IDs, in their order; an ID bound
    /// to nothing there is logged (`bindingNotFound`).
    fn queues_by_id(
        &self,
        address: &str,
        only: Option<&str>,
        ids: &[i64],
        message: &MessageRef,
    ) -> Vec<Queue> {
        let state = self.read();
        // The queues bound to it, a matching wildcard address's included
        // (the Bindings WildcardAddressManager gives the address).
        let entries = self.routing_entries(&state, address);
        let bound = || entries.iter().flat_map(|e| e.queues.iter());
        let mut out = Vec::new();
        for &id in ids {
            match bound().find(|q| q.id() == id) {
                Some(q) if only.is_some_and(|n| &**q.name() != n) => tracing::warn!(
                    "Message {} sent to {address}::{} names queue {} in _AMQ_ROUTE_TO; not routed there",
                    message.message_id(),
                    only.unwrap_or_default(),
                    q.name()
                ),
                Some(q) => out.push(q.clone()),
                None => tracing::warn!(
                    "AMQ222196: Could not find binding with id={id} on routeFromCluster for message={} binding = {address}",
                    message.message_id()
                ),
            }
        }
        out
    }

    /// `maybeSendToDLA`: with `send-to-dla-on-no-route`, a message nothing
    /// is bound to goes to the address's dead-letter address instead (once).
    fn maybe_send_to_dla(
        &self,
        message: &MessageRef,
        address: &str,
        to_dla: bool,
        out: &mut Routed,
    ) -> Result<()> {
        let s = self.settings(address);
        if to_dla || !s.send_to_dla_on_no_route {
            return Ok(());
        }
        let Some(dla) = s.dead_letter_address.clone() else {
            tracing::warn!(
                "AMQ222056: Did not route to any bindings for address {address} and sendToDLAOnNoRoute is true but there is no DLA configured for the address, the message will be ignored."
            );
            return Ok(());
        };
        use crate::message as m;
        use saranga_buffer::{PropertyValue, SimpleString};
        let original = message.message.core();
        let mut core = original.clone();
        let p = &mut core.properties;
        // referenceOriginalMessage(message, null)
        p.insert(m::HDR_ORIGINAL_QUEUE.into(), PropertyValue::Null);
        p.insert(
            m::HDR_ORIGINAL_ADDRESS.into(),
            PropertyValue::String(original.address.clone().unwrap_or_default()),
        );
        p.insert(
            m::HDR_ORIG_MESSAGE_ID.into(),
            PropertyValue::Long(original.message_id),
        );
        if let Some(t) = routing_type(original) {
            p.insert(
                m::HDR_ORIG_ROUTING_TYPE.into(),
                PropertyValue::Byte(t.to_byte()),
            );
        }
        p.remove(&SimpleString::from(m::HDR_ROUTING_TYPE));
        core.expiration = 0;
        core.address = Some(SimpleString::from(dla.as_str()));
        let now = m::now_millis();
        m::apply_expiry_delay(&mut core, &self.settings(&dla), now);
        // The same message, rerouted: a large body is shared.
        let mut r = MessageRef::new(message.message.with_core(core));
        r.scheduled_time = message.scheduled_time;
        self.route_into(
            &r,
            &dla,
            None,
            Hop {
                to_dla: true,
                ..Hop::internal()
            },
            out,
        )
    }

    /// `incrementRoutedMessageCount` or `incrementUnRoutedMessageCount`.
    fn count_route(&self, address: &str, routed: bool) {
        if let Some(e) = self.read().addresses.get(address) {
            let counter = if routed { &e.routed } else { &e.unrouted };
            counter.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// An address's statistics and state.
    pub fn address_status(&self, name: &str) -> Option<AddressStatus> {
        self.read()
            .addresses
            .get(name)
            .map(|e| AddressStatus {
                info: e.info.clone(),
                created_at: e.created_at,
                routed: e.routed.load(Ordering::Relaxed),
                unrouted: e.unrouted.load(Ordering::Relaxed),
                paused: e.paused,
                persisted_pause: e.pause_record >= 0,
                queues: e.queues.clone(),
                diverts: e.diverts.clone(),
            })
            .map(|mut s| {
                if let Some(free) = self.read().free_diverts.get(name) {
                    s.diverts.extend(free.diverts.iter().cloned());
                }
                s
            })
    }

    /// `AddressControl.pause(persist)`: none of the address's queues
    /// deliver until it resumes. With `persist` the pause outlives a
    /// restart (`storeAddressStatus`). False if there is no such address.
    pub fn pause_address(&self, name: &str, persist: bool) -> Result<bool> {
        let mut state = self.write();
        let Some(e) = state.addresses.get_mut(name) else {
            return Ok(false);
        };
        if persist && let Some(s) = self.ids.storage() {
            if e.pause_record >= 0 {
                s.delete_binding_record(e.pause_record).map_err(Self::io)?;
            }
            e.pause_record = s.store_address_status(e.info.id).map_err(Self::io)?;
        }
        e.paused = true;
        e.queues.iter().for_each(|q| q.set_address_paused(true));
        Ok(true)
    }

    /// `AddressControl.resume`. False if there is no such address.
    pub fn resume_address(&self, name: &str) -> Result<bool> {
        let mut state = self.write();
        let Some(e) = state.addresses.get_mut(name) else {
            return Ok(false);
        };
        if e.pause_record >= 0
            && let Some(s) = self.ids.storage()
        {
            s.delete_binding_record(e.pause_record).map_err(Self::io)?;
        }
        e.pause_record = -1;
        e.paused = false;
        e.queues.iter().for_each(|q| q.set_address_paused(false));
        Ok(true)
    }

    /// A persisted address pause recovered from its `ADDRESS_STATUS_RECORD`.
    pub fn reload_address_pause(&self, address_id: i64, record: i64) -> bool {
        let mut state = self.write();
        let Some(e) = state
            .addresses
            .values_mut()
            .find(|e| e.info.id == address_id)
        else {
            return false;
        };
        e.paused = true;
        e.pause_record = record;
        e.queues.iter().for_each(|q| q.set_address_paused(true));
        true
    }

    /// Whether a message sent to `address` has bindings to go to
    /// (`lookupBindingsForAddress` not empty): those of its address (the
    /// queue name of an FQQN aside), of the wildcard addresses matching it,
    /// and of other brokers. Where the dead-letter and expiry addresses
    /// are checked.
    pub fn has_bindings(&self, address: &str) -> bool {
        let (real, _) = split_fqqn(address);
        let state = self.read();
        !self.bound_remote(&state, real).is_empty()
            || self
                .routing_entries(&state, real)
                .iter()
                .any(|e| !e.queues.is_empty() || !e.diverts.is_empty())
    }

    /// `getDirectBindings` not empty: queues, diverts or other brokers'
    /// queues bound to the address itself.
    pub fn has_direct_bindings(&self, address: &str) -> bool {
        let (real, _) = split_fqqn(address);
        let state = self.read();
        state.direct_bindings(real)
    }

    /// The diverts bound to addresses, existing or not.
    pub fn diverts(&self) -> Vec<Arc<Divert>> {
        let state = self.read();
        state
            .addresses
            .values()
            .chain(state.free_diverts.values())
            .flat_map(|e| e.diverts.iter().cloned())
            .collect()
    }

    pub fn divert(&self, name: &str) -> Option<Arc<Divert>> {
        self.diverts().into_iter().find(|d| *d.name == *name)
    }

    /// A forced `removeAddressInfo` drops every binding of the address
    /// (`mappings.remove`), its diverts' with the rest; their journaled
    /// configurations stay, as they do in Artemis.
    pub fn unbind_diverts(&self, address: &str) {
        let removed: Vec<Arc<Divert>> = {
            let mut state = self.write();
            let mut removed = state
                .free_diverts
                .remove(address)
                .map(|e| e.diverts)
                .unwrap_or_default();
            if let Some(e) = state.addresses.get_mut(address) {
                removed.append(&mut e.diverts);
                e.binding_removed_at = crate::message::now_millis();
            }
            removed
        };
        for d in removed {
            self.plugins
                .each(|p| p.after_remove_binding(&d.name, address));
        }
    }

    /// `destroyDivert(name, true)`: unbinds a divert and deletes its
    /// journal record. False if there is none.
    pub fn destroy_divert(&self, name: &str) -> bool {
        let found = self.unbind_divert(name);
        // deleteDivertConfiguration.
        self.forget_divert_record(name);
        found
    }

    /// `destroyDivert(name, false)`: unbinds a divert, keeping its journal
    /// record. False if there is none.
    pub fn unbind_divert(&self, name: &str) -> bool {
        let address = self.divert(name).map(|d| d.address.to_string());
        if let Some(address) = &address {
            self.plugins
                .each(|p| p.before_remove_binding(name, address));
        }
        let found = {
            let mut state = self.write();
            let mut found = false;
            let state = &mut *state;
            for entry in state
                .addresses
                .values_mut()
                .chain(state.free_diverts.values_mut())
            {
                if let Some(i) = entry.diverts.iter().position(|d| *d.name == *name) {
                    entry.diverts.remove(i);
                    entry.binding_removed_at = crate::message::now_millis();
                    found = true;
                    break;
                }
            }
            state.free_diverts.retain(|_, e| !e.diverts.is_empty());
            found
        };
        if found && let Some(address) = &address {
            self.plugins.each(|p| p.after_remove_binding(name, address));
        }
        found
    }

    /// `ActiveMQServerImpl.deployDivert`: the divert is deployed and its
    /// configuration journaled (`storeDivertConfiguration`).
    pub fn deploy_divert_persisted(
        &self,
        d: &DivertDeployment,
        transformers: &HashMap<String, TransformerFactory>,
    ) -> Result<()> {
        if self.deploy_divert(d, transformers)? {
            self.store_divert(d)?;
        }
        Ok(())
    }

    fn store_divert(&self, d: &DivertDeployment) -> Result<()> {
        let Some(s) = self.ids.storage() else {
            return Ok(());
        };
        let old = self.persisted().diverts.get(&d.name).map(|(id, _)| *id);
        let body = saranga_storage::RecordCodec::encode(&d.record());
        let id = s
            .store_configuration(crate::storage::ids::DIVERT_RECORD, body, old)
            .map_err(Self::io)?;
        self.persisted()
            .diverts
            .insert(d.name.clone(), (id, d.clone()));
        Ok(())
    }

    /// A divert's journal record, recovered (`recoverDivertConfigurations`).
    pub fn reload_divert_record(&self, record: i64, d: &DivertDeployment) {
        self.persisted()
            .diverts
            .insert(d.name.clone(), (record, d.clone()));
    }

    /// The journaled diverts' configurations (`recoverDivertConfigurations`).
    pub fn stored_diverts(&self) -> Vec<DivertDeployment> {
        self.persisted()
            .diverts
            .values()
            .map(|(_, d)| d.clone())
            .collect()
    }

    /// Deletes a recovered divert record without deploying the divert
    /// (`config-delete-diverts` FORCE).
    pub fn forget_divert_record(&self, name: &str) {
        let old = self.persisted().diverts.remove(name).map(|(id, _)| id);
        if let (Some(old), Some(s)) = (old, self.ids.storage())
            && let Err(e) = s.delete_binding_record(old)
        {
            tracing::warn!("deleting the record of divert {name}: {e}");
        }
    }

    /// `updateDivert`: the forwarding address, filter, transformer and
    /// routing type `d` gives replace the divert's. False if there is no
    /// such divert.
    pub fn update_divert(
        &self,
        d: DivertDeployment,
        transformers: &HashMap<String, TransformerFactory>,
    ) -> Result<bool> {
        let Some(old) = self.divert(&d.name) else {
            return Ok(false);
        };
        let mut new = old.deployment.clone();
        if !d.forwarding_address.is_empty() {
            new.forwarding_address = d.forwarding_address;
        }
        new.filter = d.filter;
        new.transformer = d.transformer;
        new.routing_type = d.routing_type;
        let mut replacement = self.build_divert(&new, transformers)?;
        replacement.routing_name = old.routing_name.clone();
        replacement.id = old.id;
        {
            let mut state = self.write();
            let state = &mut *state;
            for entry in state
                .addresses
                .values_mut()
                .chain(state.free_diverts.values_mut())
            {
                if let Some(slot) = entry.diverts.iter_mut().find(|x| x.name == old.name) {
                    *slot = Arc::new(replacement);
                    break;
                }
            }
        }
        self.store_divert(&new)?;
        Ok(true)
    }

    /// Swaps the address settings' match rules and gives every page store
    /// its new settings (`HierarchicalRepository.swap` and the paging
    /// manager's change listener).
    pub fn swap_settings(
        &self,
        rules: saranga_config::HierarchicalRepository<saranga_config::AddressSettings>,
    ) {
        if !self.settings.swap(rules) {
            return;
        }
        for store in self.paging.stores() {
            store.apply_settings(self.settings(store.address()));
        }
    }

    /// `deployDivert`: binds a divert to its address, which must exist. A
    /// transformer must be among `transformers`.
    pub fn deploy_divert(
        &self,
        d: &DivertDeployment,
        transformers: &HashMap<String, TransformerFactory>,
    ) -> Result<bool> {
        let divert = self.build_divert(d, transformers)?;
        let mut state = self.write();
        if state
            .addresses
            .values()
            .chain(state.free_diverts.values())
            .any(|e| e.diverts.iter().any(|d| d.name == divert.name))
        {
            tracing::warn!(
                "AMQ222006: Binding already exists with name {}, divert will not be deployed",
                divert.name
            );
            return Ok(false);
        }
        // `postOffice.addBinding`: the address need not exist.
        let st = &mut *state;
        let entry = match st.addresses.get_mut(&*divert.address) {
            Some(entry) => entry,
            None => st
                .free_diverts
                .entry(divert.address.clone())
                .or_insert_with(|| {
                    AddressEntry::new(AddressInfo {
                        id: -1,
                        name: divert.address.clone(),
                        routing_types: RoutingTypes::default(),
                        auto_created: false,
                        temporary: false,
                        internal: false,
                    })
                }),
        };
        let (name, routing_name, address) = (
            divert.name.to_string(),
            divert.routing_name.to_string(),
            divert.address.to_string(),
        );
        let filter = d.filter.clone().filter(|f| !f.trim().is_empty());
        entry.diverts.push(Arc::new(divert));
        drop(state);
        crate::audit::registered("DivertControlImpl", &name);
        self.plugins.each(|p| p.after_add_binding(&name, &address));
        // BINDING_ADDED of the DivertBinding: its cluster name is its
        // unique name.
        let id = self.ids.next();
        self.notify(
            crate::notifications::NotificationType::BindingAdded,
            move |_| {
                use crate::notifications::{hdr, string};
                use saranga_buffer::PropertyValue as V;
                let mut p = vec![
                    (hdr::BINDING_TYPE, V::Int(2)),
                    (hdr::ADDRESS, string(Some(&address))),
                    (hdr::CLUSTER_NAME, string(Some(&name))),
                    (hdr::ROUTING_NAME, string(Some(&routing_name))),
                    (hdr::BINDING_ID, V::Long(id)),
                    (hdr::DISTANCE, V::Int(0)),
                ];
                if let Some(f) = &filter {
                    p.push((hdr::FILTERSTRING, string(Some(f))));
                }
                p
            },
        );
        Ok(true)
    }

    /// `DivertImpl` for a deployment: its filter compiled and its
    /// transformer made.
    fn build_divert(
        &self,
        d: &DivertDeployment,
        transformers: &HashMap<String, TransformerFactory>,
    ) -> Result<Divert> {
        let transformer = match &d.transformer {
            None => None,
            Some((class, properties)) => match transformers.get(class) {
                Some(make) => Some(make(properties)),
                None => {
                    return Err(BrokerError::internal(format!(
                        "no transformer is registered as {class}"
                    )));
                }
            },
        };
        Ok(Divert {
            id: self.ids.next(),
            name: d.name.as_str().into(),
            routing_name: d
                .routing_name
                .clone()
                .filter(|n| !n.is_empty())
                .unwrap_or_else(|| uuid::Uuid::new_v4().to_string())
                .into(),
            address: d.address.as_str().into(),
            forwarding: d
                .forwarding_address
                .split(',')
                .map(|a| a.trim().to_owned())
                .filter(|a| !a.is_empty())
                .collect(),
            exclusive: d.exclusive,
            filter: self.filters.create(d.filter.as_deref())?,
            routing_type: d.routing_type,
            transformer,
            deployment: d.clone(),
        })
    }

    fn has_wildcard_addresses(&self, state: &State) -> bool {
        if self.wild_checked.load(Ordering::Acquire) {
            return self.has_wild.load(Ordering::Relaxed);
        }
        let has = state
            .addresses
            .values()
            .chain(state.free_diverts.values())
            .any(|e| *e.wild.get_or_init(|| self.wildcard.is_wild(&e.info.name)));
        self.has_wild.store(has, Ordering::Relaxed);
        self.wild_checked.store(true, Ordering::Release);
        has
    }

    /// The local bindings of `address` and of every wildcard address
    /// matching it.
    /// Other brokers' queues bound to `real`, and to a wildcard address
    /// matching it (WildcardAddressManager puts those in its Bindings too).
    fn bound_remote<'s>(&self, state: &'s State, real: &str) -> Vec<&'s Arc<RemoteBinding>> {
        let mut out: Vec<&Arc<RemoteBinding>> =
            state.remote.get(real).into_iter().flatten().collect();
        if state.wild_remote > 0 && self.wildcard.routing_enabled && !self.wildcard.is_wild(real) {
            for (address, bindings) in &state.remote {
                if &**address != real
                    && self.wildcard.is_wild(address)
                    && self.wildcard.matches(real, address)
                {
                    out.extend(bindings);
                }
            }
        }
        out
    }

    /// The load balancing of `real`'s bindings: its remote bindings', or
    /// else a matching wildcard address's (whose bindings it shares).
    fn load_balancing_of(&self, state: &State, real: &str) -> MessageLoadBalancing {
        if let Some(lb) = state.load_balancing.get(real) {
            return *lb;
        }
        if state.wild_remote > 0 && self.wildcard.routing_enabled && !self.wildcard.is_wild(real) {
            for address in state.remote.keys() {
                if self.wildcard.is_wild(address)
                    && self.wildcard.matches(real, address)
                    && let Some(lb) = state.load_balancing.get(address)
                {
                    return *lb;
                }
            }
        }
        MessageLoadBalancing::Off
    }

    fn routing_entries<'s>(&self, state: &'s State, real: &str) -> Vec<&'s AddressEntry> {
        let mut entries: Vec<&AddressEntry> = state
            .addresses
            .get(real)
            .into_iter()
            .chain(state.free_diverts.get(real))
            .collect();
        if self.wildcard.routing_enabled
            && self.has_wildcard_addresses(state)
            && !self.wildcard.is_wild(real)
        {
            entries.extend(
                state
                    .addresses
                    .values()
                    .chain(state.free_diverts.values())
                    .filter(|e| {
                        *e.wild.get_or_init(|| self.wildcard.is_wild(&e.info.name))
                            && self.wildcard.matches(real, &e.info.name)
                    }),
            );
        }
        entries
    }

    /// `Bindings.hasLocalBinding`: a queue (or a divert) of this broker is
    /// bound to `address`.
    fn has_local_bindings(&self, address: &str) -> bool {
        let (real, _) = split_fqqn(address);
        let state = self.read();
        if state
            .addresses
            .get(real)
            .is_some_and(|e| !e.queues.is_empty() || !e.diverts.is_empty())
        {
            return true;
        }
        self.routing_entries(&state, real)
            .iter()
            .any(|e| !e.queues.is_empty() || !e.diverts.is_empty())
    }

    /// Routes through the bindings of `address`, those of every wildcard
    /// address that matches it and its remote bindings (`BindingsImpl.route`):
    /// the bindings sharing a routing name are one group, of which one
    /// binding takes the message (`getNextBinding`). `None` when there are
    /// no bindings at all.
    fn bindings_route(
        &self,
        message: &MessageRef,
        address: &str,
        routing_type: Option<RoutingType>,
        local_only: bool,
    ) -> Option<Routes> {
        let (real, fqqn_queue) = split_fqqn(address);
        let state = self.read();
        // `MessageLoadBalancingType.LOCAL_ONLY`: no remote binding.
        let remote: Vec<&Arc<RemoteBinding>> = match local_only {
            true => Vec::new(),
            false => self.bound_remote(&state, real),
        };
        let target: &crate::message::ServerMessage = &message.message;
        let accepts = |q: &Queue| {
            let c = q.config();
            c.enabled && !(c.purge_on_no_consumers && q.consumer_count() == 0)
        };
        if (!self.wildcard.routing_enabled || !self.has_wildcard_addresses(&state))
            && !state.free_diverts.contains_key(real)
            && let Some(e) = state.addresses.get(real)
            && let [q] = e.queues.as_slice()
            && e.diverts.is_empty()
            && remote.is_empty()
            && self.grouping().is_none()
            && !self.balanced.load(Ordering::Relaxed)
        {
            let mut routes = Routes::default();
            if fqqn_queue.is_none_or(|n| &**q.name() == n)
                && q.filter().is_none_or(|f| f.matches(target))
                && accepts(q)
                && routing_type.is_none_or(|t| t == q.config().routing_type)
            {
                routes.queues.push(q.clone());
            }
            return Some(routes);
        }
        let entries = self.routing_entries(&state, real);
        let has_local = entries
            .iter()
            .any(|e| !e.queues.is_empty() || !e.diverts.is_empty());
        if !has_local && remote.is_empty() {
            return None;
        }
        // A lone queue, with no divert, remote binding or grouping: it is
        // its routing name's only binding, which getNextBinding always
        // takes if it matches, its position staying 0. (Once a group of
        // more than one has moved its position, the general way keeps it.)
        if let [e] = entries.as_slice()
            && let [q] = e.queues.as_slice()
            && e.diverts.is_empty()
            && remote.is_empty()
            && self.grouping().is_none()
            && !self.balanced.load(Ordering::Relaxed)
        {
            let mut routes = Routes::default();
            if fqqn_queue.is_none_or(|n| &**q.name() == n)
                && q.filter().is_none_or(|f| f.matches(target))
                && accepts(q)
                && routing_type.is_none_or(|t| t == q.config().routing_type)
            {
                routes.queues.push(q.clone());
            }
            return Some(routes);
        }
        // A divert that would only send the message back to the address it
        // is being routed to takes nothing: the message is going there
        // already (Artemis routes it again, without end).
        let divert_matches = |d: &Divert| {
            !d.forwards_only_to(real) && d.filter.as_ref().is_none_or(|f| f.matches(target))
        };
        // Exclusive diverts take the message from everything else, one sent
        // to a queue (`address::queue`) included: `matchBinding` narrows
        // only the queue bindings to it.
        let exclusive: Vec<Arc<Divert>> = entries
            .iter()
            .flat_map(|e| e.diverts.iter())
            .filter(|d| d.exclusive && divert_matches(d))
            .cloned()
            .collect();
        if !exclusive.is_empty() {
            return Some(Routes {
                diverts: exclusive,
                ..Routes::default()
            });
        }
        let lb = self.load_balancing_of(&state, real);
        let message_routing_type = routing_type_of(target.core());
        // The groups, by routing name: an anycast queue's is its address,
        // a multicast queue's its name, a remote queue's what its broker
        // said; each in the order its bindings were added.
        let mut groups: Vec<(Name, Vec<Bound>)> = Vec::new();
        for e in &entries {
            for q in &e.queues {
                add_to_group(&mut groups, routing_name(q), Bound::Local(q.clone()));
            }
        }
        for b in remote {
            add_to_group(
                &mut groups,
                b.routing_name().clone(),
                Bound::Remote(Arc::clone(b)),
            );
        }
        // A non-exclusive divert is a binding of its routing name: of the
        // diverts (and queues) sharing one, one takes each message.
        for d in entries
            .iter()
            .flat_map(|e| e.diverts.iter())
            .filter(|d| !d.exclusive && !d.forwards_only_to(real))
        {
            add_to_group(
                &mut groups,
                d.routing_name.clone(),
                Bound::Divert(Arc::clone(d)),
            );
        }
        // A proposal may wait for another node: nothing stays locked.
        drop(entries);
        drop(state);
        let matches = |b: &Bound| {
            // matchBinding
            if matches!(
                lb,
                MessageLoadBalancing::Off | MessageLoadBalancing::OffWithRedistribution
            ) && message_routing_type != Some(RoutingType::Multicast)
                && matches!(b, Bound::Remote(_))
            {
                return false;
            }
            if lb == MessageLoadBalancing::LocalOnly && matches!(b, Bound::Remote(_)) {
                return false;
            }
            match b {
                // A queue that takes nothing now (disabled, or purging with
                // no consumers) is passed over, so the turn goes to another.
                Bound::Local(q) => {
                    accepts(q)
                        && fqqn_queue.is_none_or(|n| &**q.name() == n)
                        && q.filter().is_none_or(|f| f.matches(target))
                }
                Bound::Remote(r) => {
                    fqqn_queue.is_none_or(|n| {
                        crate::remote_binding::strip_trailing_uuid(r.unique_name()) == n
                    }) && r.filter().is_none_or(|f| f.matches(target))
                }
                Bound::Divert(d) => divert_matches(d),
            }
        };
        // routeUsingStrictOrdering: with a grouping handler, a message of a
        // group goes where its group goes.
        let grouped = self
            .grouping()
            .zip(crate::message::string_property(
                target.core(),
                crate::message::HDR_GROUP_ID,
            ))
            .zip(self.node_id());
        let mut routes = Routes::default();
        for (name, mut group) in groups {
            group.sort_by_key(Bound::id);
            let key = (Name::from(real), name);
            let next = || self.next_binding(&key, &group, lb, &matches, target);
            let chosen = match &grouped {
                Some(((h, gid), node_id)) => {
                    let full = format!("{gid}.{}", key.1);
                    self.grouped_binding(h, &full, &group, node_id, next)
                }
                None => next(),
            };
            let Some(i) = chosen else { continue };
            match &group[i] {
                Bound::Local(q) => {
                    // LocalQueueBinding.isMatchRoutingType: a send of one
                    // routing type skips the queues of the other.
                    if accepts(q) && routing_type.is_none_or(|t| t == q.config().routing_type) {
                        routes.queues.push(q.clone());
                    }
                }
                Bound::Remote(r) => {
                    // RemoteQueueBindingImpl.route: the message goes once
                    // to the store-and-forward queue of each broker.
                    if !routes.queues.iter().any(|q| q == r.sf_queue()) {
                        routes.queues.push(r.sf_queue().clone());
                    }
                    routes.remote.push(Arc::clone(r));
                }
                Bound::Divert(d) => routes.diverts.push(Arc::clone(d)),
            }
        }
        Some(routes)
    }

    /// `getNextBinding`: of the group's bindings that match, from where the
    /// group's round robin is, the first that is connected and, unless the
    /// balancing is `STRICT`, has a consumer for the message; else the
    /// first that matches (a local one first with `ON_DEMAND`).
    fn next_binding(
        &self,
        key: &(Name, Name),
        group: &[Bound],
        lb: MessageLoadBalancing,
        matches: &dyn Fn(&Bound) -> bool,
        target: &crate::message::ServerMessage,
    ) -> Option<usize> {
        let count = group.len();
        let mut positions = self.positions.lock().unwrap_or_else(|e| e.into_inner());
        let mut position = positions.get(key).copied().unwrap_or(0);
        if position >= count {
            position = 0;
        }
        let mut chosen = None;
        let mut low_priority: Option<usize> = None;
        for _ in 0..count {
            let b = &group[position];
            if matches(b) {
                if count == 1
                    || (b.is_connected()
                        && (lb == MessageLoadBalancing::Strict
                            || b.is_high_accept_priority(target)))
                {
                    chosen = Some(position);
                    position = (position + 1) % count;
                    break;
                }
                // A local queue has the priority over remote ones.
                if low_priority.is_none()
                    || (lb == MessageLoadBalancing::OnDemand && matches!(b, Bound::Local(_)))
                {
                    low_priority = Some(position);
                }
            }
            position = (position + 1) % count;
        }
        if chosen.is_none()
            && let Some(low) = low_priority
        {
            chosen = Some(low);
            position = (low + 1) % count;
        }
        let i = chosen?;
        if position != 0 {
            self.balanced.store(true, Ordering::Relaxed);
        }
        set_position(&mut positions, key, position);
        Some(i)
    }

    /// How many round-robin positions are kept (for tests).
    #[doc(hidden)]
    pub fn routing_positions(&self) -> usize {
        self.positions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    /// The round-robin positions of an address go with it (Artemis keeps
    /// them in the address's `Bindings`), and those of a routing name with
    /// its last binding there.
    fn forget_positions(&self, keep: impl Fn(&(Name, Name)) -> bool) {
        self.positions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|k, _| keep(k));
    }

    /// `routeUsingStrictOrdering` for one routing name: the binding the
    /// group (`full`: the group ID, a dot and the routing name) has, or the
    /// next one, proposed to the grouping handler. When the binding the
    /// handler names is not here, the group is removed everywhere and tried
    /// again; after `MAX_GROUP_RETRY` tries the message goes as if it had
    /// no group (`AMQ222209`). Unlike Artemis, only this routing name is
    /// tried again, so the others do not get the message twice.
    fn grouped_binding(
        &self,
        handler: &crate::grouping::GroupingHandler,
        full: &str,
        group: &[Bound],
        node_id: &str,
        next: impl Fn() -> Option<usize>,
    ) -> Option<usize> {
        let cluster_name = |b: &Bound| match b {
            Bound::Local(q) => format!("{}{node_id}", q.name()),
            Bound::Remote(r) => r.unique_name().to_string(),
            // DivertBinding.getClusterName: the divert's name.
            Bound::Divert(d) => d.name.to_string(),
        };
        let locate = |name: &str| group.iter().position(|b| cluster_name(b) == name);
        for tries in 0..=crate::grouping::MAX_GROUP_RETRY {
            let (response, chosen) = match handler.get_proposal(full, true) {
                Some(r) => {
                    let chosen = locate(r.chosen());
                    (Some(r), chosen)
                }
                None => {
                    let i = next()?;
                    match handler.propose(full, &cluster_name(&group[i])) {
                        Err(e) => {
                            tracing::warn!("{e}");
                            return Some(i);
                        }
                        Ok(None) => {
                            tracing::debug!(
                                "it got a timeout on propose, trying again, number of retries: {tries}"
                            );
                            (None, None)
                        }
                        Ok(Some(r)) => {
                            let chosen = match &r.alternative {
                                Some(alt) => locate(alt),
                                None => Some(i),
                            };
                            (Some(r), chosen)
                        }
                    }
                }
            };
            if chosen.is_some() {
                return chosen;
            }
            // The binding may have left the post office before the
            // grouping handler heard of it.
            if let Some(r) = response {
                handler.force_remove(&r.group_id, &r.cluster_name);
            }
        }
        tracing::warn!(
            "AMQ222209: Could not contact group handler coordinator after 10 retries, message being routed without grouping information"
        );
        next()
    }

    /// `PostOfficeImpl.redistribute` and `BindingsImpl.redistribute`: when
    /// the address's cluster connection redistributes (`ON_DEMAND`,
    /// `OFF_WITH_REDISTRIBUTION`), the next binding of the originating
    /// queue's routing name, other than the queue, that has a consumer for
    /// the message takes a copy of it with a new ID. `None` when none does.
    pub fn redistribute(&self, message: &MessageRef, originating: &Queue) -> Option<Routed> {
        let full = message.message.core().address.as_ref()?.to_string_lossy();
        let (real, fqqn_queue) = split_fqqn(&full);
        let state = self.read();
        let lb = self.load_balancing_of(&state, real);
        // Only STRICT and OFF refuse it.
        if matches!(lb, MessageLoadBalancing::Strict | MessageLoadBalancing::Off) {
            tracing::debug!(
                "Rejecting redistribution of message={} as the loadBalancingType is {}",
                message.message_id(),
                lb.name()
            );
            return None;
        }
        let routing_name: Name =
            if fqqn_queue.is_some() && originating.config().routing_type == RoutingType::Anycast {
                real.into()
            } else {
                originating.name().clone()
            };
        let mut group: Vec<Bound> = Vec::new();
        if let Some(e) = state.addresses.get(real) {
            group.extend(
                e.queues
                    .iter()
                    .filter(|q| self::routing_name(q) == routing_name)
                    .map(|q| Bound::Local(q.clone())),
            );
        }
        group.extend(
            self.bound_remote(&state, real)
                .into_iter()
                .filter(|b| *b.routing_name() == routing_name)
                .map(|b| Bound::Remote(Arc::clone(b))),
        );
        if group.is_empty() {
            return None;
        }
        group.sort_by_key(Bound::id);
        let target: &crate::message::ServerMessage = &message.message;
        let count = group.len();
        let key = (Name::from(real), routing_name);
        let mut positions = self.positions.lock().unwrap_or_else(|e| e.into_inner());
        let mut position = positions.get(&key).copied().unwrap_or(0);
        if position >= count {
            position = 0;
        }
        let mut chosen = None;
        for _ in 0..count {
            let b = &group[position];
            position = (position + 1) % count;
            let (filter, own) = match b {
                Bound::Local(q) => (q.filter(), q == originating),
                Bound::Remote(r) => (r.filter(), false),
                Bound::Divert(_) => continue,
            };
            if b.is_high_accept_priority(target) && !own && filter.is_none_or(|f| f.matches(target))
            {
                chosen = Some(b);
                break;
            }
        }
        let Some(chosen) = chosen else {
            tracing::debug!(
                "there was no nextBinding, returning null while redistributing message={}",
                message.message_id()
            );
            return None;
        };
        // The message needs a new ID; its internal properties go.
        let mut core = message.message.core().clone();
        core.message_id = self.ids.next();
        let redelivery_key =
            saranga_buffer::SimpleString::from(crate::message::HDR_REDISTRIBUTION_DELIVERY_COUNT);
        if originating
            .settings()
            .preserve_delivery_count_on_redistribution
            && message.delivery_count > 0
        {
            core.properties.insert(
                redelivery_key,
                saranga_buffer::PropertyValue::Int(message.delivery_count),
            );
        } else {
            core.properties.remove(&redelivery_key);
        }
        let Some(copied) = message.message.copy(core) else {
            // A large body that cannot be copied is not redistributed rather
            // than route a copy with no recoverable body; the message stays
            // where it is for a later redistribution.
            tracing::warn!(
                "redistributing message {}: its large body could not be copied",
                message.message_id()
            );
            return None;
        };
        let mut copy = MessageRef::new(copied);
        copy.scheduled_time = message.scheduled_time;
        let copy = clear_internal_properties(&copy).unwrap_or(copy);
        set_position(&mut positions, &key, position);
        match chosen {
            Bound::Local(q) => Some(vec![(copy, vec![q.clone()])]),
            Bound::Remote(r) => Some(vec![(
                with_route_context(&copy, std::slice::from_ref(r)),
                vec![r.sf_queue().clone()],
            )]),
            Bound::Divert(_) => None,
        }
    }
}

/// Where a message goes through the bindings of an address.
#[derive(Default)]
struct Routes {
    queues: Vec<Queue>,
    diverts: Vec<Arc<Divert>>,
    /// The remote bindings chosen, whose queue IDs the message carries.
    remote: Vec<Arc<RemoteBinding>>,
}

/// Adds a binding to the group of its routing name.
fn add_to_group(groups: &mut Vec<(Name, Vec<Bound>)>, name: Name, b: Bound) {
    match groups.iter_mut().find(|(n, _)| *n == name) {
        Some((_, g)) => g.push(b),
        None => groups.push((name, vec![b])),
    }
}

/// A binding in a routing group.
enum Bound {
    Local(Queue),
    Remote(Arc<RemoteBinding>),
    /// A non-exclusive divert (`DivertBinding`), one of its routing name's
    /// bindings like any other.
    Divert(Arc<Divert>),
}

impl Bound {
    fn id(&self) -> i64 {
        match self {
            Self::Local(q) => q.id(),
            Self::Remote(r) => r.id(),
            Self::Divert(d) => d.id,
        }
    }

    fn is_connected(&self) -> bool {
        match self {
            Self::Local(_) | Self::Divert(_) => true,
            Self::Remote(r) => r.is_connected(),
        }
    }

    /// `isHighAcceptPriority`: a local queue with a consumer for the
    /// message, or a remote one whose broker has one.
    fn is_high_accept_priority(&self, message: &crate::message::ServerMessage) -> bool {
        match self {
            Self::Local(q) => q.has_matching_consumer(message),
            Self::Remote(r) => r.is_high_accept_priority(message),
            // DivertBinding.isHighAcceptPriority
            Self::Divert(_) => true,
        }
    }
}

/// One step of a route: whether addresses and queues may be auto-created
/// (a client's send may, a broker-made copy may not), how many diverts
/// deep it is, and whether it already goes to a dead-letter address.
#[derive(Clone, Copy)]
struct Hop<'a> {
    auto_create: bool,
    depth: usize,
    to_dla: bool,
    creator: Creator<'a>,
    /// Routed by a mirror target: local bindings only, no diverts.
    mirror: bool,
}

impl<'a> Hop<'a> {
    fn client(creator: Creator<'a>) -> Self {
        Self {
            auto_create: true,
            depth: 0,
            to_dla: false,
            creator,
            mirror: false,
        }
    }

    fn internal() -> Self {
        Self {
            auto_create: false,
            ..Self::client(Creator::default())
        }
    }
}

/// How deep diverts may forward into further diverts.
const MAX_DIVERT_DEPTH: usize = 16;

/// Where a send went: each message with its queues.
pub type Routed = Vec<(MessageRef, Vec<Queue>)>;

/// [`PostOffice::page_routed_mirrored`]'s outcome.
#[derive(Default)]
pub struct PageRouted {
    /// What is left to route as references.
    pub routed: Routed,
    /// The page writes to wait for.
    pub pending: Vec<crate::storage::Pending>,
    /// What completes once `sync` mirrors' peers have the messages, to
    /// wait for once the references are in their queues.
    pub replicated: Vec<crate::storage::Pending>,
}

fn routing_type_of(message: &saranga_message::CoreMessage) -> Option<RoutingType> {
    routing_type(message)
}

/// A round-robin position: 0, where every group starts, is not kept, so
/// a routing name with one binding (the usual case) leaves nothing.
fn set_position(positions: &mut HashMap<(Name, Name), usize>, key: &(Name, Name), at: usize) {
    if at == 0 {
        positions.remove(key);
    } else {
        positions.insert(key.clone(), at);
    }
}

/// `LocalQueueBinding.getRoutingName`: an anycast queue's address, a
/// multicast queue's name.
pub fn routing_name(q: &Queue) -> Name {
    let c = q.config();
    if c.routing_type == RoutingType::Anycast {
        c.address.clone()
    } else {
        q.name().clone()
    }
}

/// A divert (`DivertImpl`): a binding on `address` that sends a copy of
/// each matching message on to the forwarding addresses.
pub struct Divert {
    /// Its binding's ID (`DivertBinding.getID`): where it stands among its
    /// routing name's bindings.
    pub id: i64,
    pub name: Name,
    pub routing_name: Name,
    pub address: Name,
    pub forwarding: Vec<String>,
    pub exclusive: bool,
    pub filter: Option<FilterRef>,
    pub routing_type: DivertRoutingType,
    pub transformer: Option<Arc<dyn Transformer>>,
    /// The configuration it was deployed from.
    pub deployment: DivertDeployment,
}

/// `Transformer`: rewrites the copies a divert makes. Transformers are Rust
/// plugins: the embedding application registers a factory under the class
/// name `broker.xml` gives (`BrokerConfig::transformers`).
pub trait Transformer: Send + Sync {
    fn transform(&self, message: saranga_message::CoreMessage) -> saranga_message::CoreMessage;
}

/// Makes a transformer from its configured properties (`Transformer.init`).
pub type TransformerFactory =
    Arc<dyn Fn(&HashMap<String, String>) -> Arc<dyn Transformer> + Send + Sync>;

/// A divert to deploy (`DivertConfiguration`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DivertDeployment {
    pub name: String,
    pub routing_name: Option<String>,
    pub address: String,
    /// One address, or several separated by commas.
    pub forwarding_address: String,
    pub exclusive: bool,
    pub filter: Option<String>,
    pub routing_type: DivertRoutingType,
    /// The transformer's class name and properties.
    pub transformer: Option<(String, HashMap<String, String>)>,
}

/// `ComponentConfigurationRoutingType`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DivertRoutingType {
    Multicast,
    Anycast,
    Strip,
    Pass,
}

impl DivertRoutingType {
    /// The type's byte in `PersistedDivertConfiguration`.
    pub fn to_byte(self) -> u8 {
        match self {
            Self::Multicast => 0,
            Self::Anycast => 1,
            Self::Strip => 2,
            Self::Pass => 3,
        }
    }

    pub fn from_byte(b: u8) -> Option<Self> {
        Some(match b {
            0 => Self::Multicast,
            1 => Self::Anycast,
            2 => Self::Strip,
            3 => Self::Pass,
            _ => return None,
        })
    }
}

impl DivertDeployment {
    /// `PersistedDivertConfiguration` of this divert.
    pub fn record(&self) -> saranga_storage::codec::PersistedDivertConfiguration {
        use saranga_buffer::JString;
        saranga_storage::codec::PersistedDivertConfiguration {
            name: Some(JString::from(self.name.as_str())),
            address: Some(JString::from(self.address.as_str())),
            forwarding_address: Some(JString::from(self.forwarding_address.as_str())),
            routing_name: self.routing_name.as_deref().map(JString::from),
            exclusive: self.exclusive,
            filter_string: self.filter.as_deref().map(JString::from),
            routing_type: self.routing_type.to_byte(),
            transformer: self.transformer.as_ref().map(|(class, props)| {
                saranga_storage::codec::TransformerConfiguration {
                    class_name: JString::from(class.as_str()),
                    properties: props
                        .iter()
                        .map(|(k, v)| {
                            (
                                Some(JString::from(k.as_str())),
                                Some(JString::from(v.as_str())),
                            )
                        })
                        .collect(),
                }
            }),
        }
    }

    /// The divert a `PersistedDivertConfiguration` records.
    pub fn from_record(r: &saranga_storage::codec::PersistedDivertConfiguration) -> Self {
        let text = |s: &Option<saranga_buffer::JString>| s.as_ref().map(|s| s.to_string_lossy());
        Self {
            name: text(&r.name).unwrap_or_default(),
            routing_name: text(&r.routing_name),
            address: text(&r.address).unwrap_or_default(),
            forwarding_address: text(&r.forwarding_address).unwrap_or_default(),
            exclusive: r.exclusive,
            filter: text(&r.filter_string),
            routing_type: DivertRoutingType::from_byte(r.routing_type)
                .unwrap_or(DivertRoutingType::Strip),
            transformer: r.transformer.as_ref().map(|t| {
                (
                    t.class_name.to_string_lossy(),
                    t.properties
                        .iter()
                        .filter_map(|(k, v)| Some((text(k)?, text(v).unwrap_or_default())))
                        .collect(),
                )
            }),
        }
    }
}

impl Divert {
    /// Whether every forwarding address is `address`, so diverting a
    /// message routed there would only send it round again.
    fn forwards_only_to(&self, address: &str) -> bool {
        self.forwarding.iter().all(|f| f == address)
    }

    /// The copy `DivertImpl.route` sends on: a new ID, the original's
    /// address, queue (the divert) and ID recorded, its expiration kept, and
    /// its routing type set by the divert.
    fn copy(
        &self,
        original: &saranga_message::CoreMessage,
        new_id: i64,
        forward: &str,
    ) -> saranga_message::CoreMessage {
        use crate::message as m;
        use saranga_buffer::{PropertyValue, SimpleString};
        let mut copy = original.clone();
        copy.message_id = new_id;
        let p = &mut copy.properties;
        p.insert(
            m::HDR_ORIGINAL_QUEUE.into(),
            PropertyValue::String(SimpleString::from(&*self.name)),
        );
        p.insert(
            m::HDR_ORIGINAL_ADDRESS.into(),
            PropertyValue::String(original.address.clone().unwrap_or_default()),
        );
        p.insert(
            m::HDR_ORIG_MESSAGE_ID.into(),
            PropertyValue::Long(original.message_id),
        );
        if let Some(t) = routing_type(original) {
            p.insert(
                m::HDR_ORIG_ROUTING_TYPE.into(),
                PropertyValue::Byte(t.to_byte()),
            );
        }
        copy.address = Some(SimpleString::from(forward));
        copy.expiration = original.expiration;
        // A cluster's routing header would send the copy to the queues it
        // names on the original's address (`removeExtraBytesProperty`).
        copy.properties
            .remove(&SimpleString::from(HDR_ROUTE_TO_IDS));
        let key = SimpleString::from(m::HDR_ROUTING_TYPE);
        match self.routing_type {
            DivertRoutingType::Anycast => {
                copy.properties
                    .insert(key, PropertyValue::Byte(RoutingType::Anycast.to_byte()));
            }
            DivertRoutingType::Multicast => {
                copy.properties
                    .insert(key, PropertyValue::Byte(RoutingType::Multicast.to_byte()));
            }
            DivertRoutingType::Strip => {
                copy.properties.remove(&key);
            }
            DivertRoutingType::Pass => {}
        }
        match &self.transformer {
            Some(t) => t.transform(copy),
            None => copy,
        }
    }
}

/// The JMS selector engine (`FilterImpl`).
pub struct SelectorFilters;

impl crate::queue::MessageFilter for saranga_filter::Filter {
    fn matches(&self, message: &dyn saranga_filter::Filterable) -> bool {
        saranga_filter::Filter::matches(self, message)
    }

    fn text(&self) -> &str {
        saranga_filter::Filter::text(self)
    }
}

impl FilterFactory for SelectorFilters {
    fn create(&self, text: Option<&str>) -> Result<Option<FilterRef>> {
        match saranga_filter::Filter::create(text) {
            Ok(f) => Ok(f.map(|f| Arc::new(f) as FilterRef)),
            Err(_) => Err(BrokerError::invalid_filter(text.unwrap_or_default())),
        }
    }
}

/// `Message.HDR_ROUTE_TO_IDS` and `HDR_ROUTE_TO_ACK_IDS`.
const HDR_ROUTE_TO_IDS: &str = "_AMQ_ROUTE_TO";
const HDR_ROUTE_TO_ACK_IDS: &str = "_AMQ_ACK_ROUTE_TO";

/// The message with each remote binding's queue ID added to its bridge's
/// `_AMQ_ROUTE_TO<bridge>` (`addRouteContextToMessage`), the same message
/// when it goes to no remote queue.
fn with_route_context(message: &MessageRef, remote: &[Arc<RemoteBinding>]) -> MessageRef {
    use saranga_buffer::{PropertyValue, SimpleString};
    if remote.is_empty() {
        return message.clone();
    }
    let mut core = message.message.core().clone();
    for b in remote {
        let key = SimpleString::from(b.ids_header());
        let ids = match core.properties.get(&key) {
            Some(PropertyValue::Bytes(ids)) => Some(ids.clone()),
            _ => None,
        };
        core.properties.insert(
            key,
            PropertyValue::Bytes(b.add_route_context(ids.as_deref())),
        );
    }
    let mut r = MessageRef::new(message.message.with_core(core));
    r.scheduled_time = message.scheduled_time;
    r
}

/// `Message.INTERNAL_PROPERTY_NAMES_PREDICATE`: the routing context a
/// cluster adds for its bridges, which a message must not carry into a
/// route.
fn is_internal_property(name: &saranga_buffer::SimpleString) -> bool {
    (name.starts_with_str(HDR_ROUTE_TO_IDS) && !name.eq_str(HDR_ROUTE_TO_IDS))
        || (name.starts_with_str(HDR_ROUTE_TO_ACK_IDS) && !name.eq_str(HDR_ROUTE_TO_ACK_IDS))
}

/// `clearInternalProperties`: the message without them, if it had any.
fn clear_internal_properties(message: &MessageRef) -> Option<MessageRef> {
    let core = message.message.core();
    let entries = core.properties.entries();
    if !entries.iter().any(|(k, _)| is_internal_property(k)) {
        return None;
    }
    let internal: Vec<_> = entries
        .iter()
        .filter(|(k, _)| is_internal_property(k))
        .map(|(k, _)| k.clone())
        .collect();
    let mut stripped = core.clone();
    for k in &internal {
        stripped.properties.remove(k);
    }
    let mut r = MessageRef::new(message.message.with_core(stripped));
    r.scheduled_time = message.scheduled_time;
    Some(r)
}

/// The queue IDs a message's `_AMQ_ROUTE_TO` names (big-endian longs),
/// and the message without that header or `_AMQ_ACK_ROUTE_TO`.
fn route_to(message: &MessageRef) -> Option<(Vec<i64>, MessageRef)> {
    use saranga_buffer::{PropertyValue, SimpleString};
    let core = message.message.core();
    let Some(PropertyValue::Bytes(bytes)) = core.properties.get_str(HDR_ROUTE_TO_IDS) else {
        return None;
    };
    let ids = bytes
        .as_chunks::<8>()
        .0
        .iter()
        .map(|c| i64::from_be_bytes(*c))
        .collect();
    let mut stripped = core.clone();
    stripped
        .properties
        .remove(&SimpleString::from(HDR_ROUTE_TO_IDS));
    stripped
        .properties
        .remove(&SimpleString::from(HDR_ROUTE_TO_ACK_IDS));
    let mut r = MessageRef::new(message.message.with_core(stripped));
    r.scheduled_time = message.scheduled_time;
    Some((ids, r))
}

/// A message paged to `queues` counts in their `messagesAdded`: at once
/// without a transaction, else when it commits (`TxPaging::after_commit`),
/// as Artemis's page counter counts it (`increment(tx, ...)`).
fn paged_added(tx: Option<&crate::transaction::TxRef>, queues: &[Queue]) {
    match tx {
        None => queues.iter().for_each(Queue::paged_added),
        Some(tx) => crate::transaction::lock(tx)
            .paging
            .added
            .extend(queues.iter().cloned()),
    }
}

#[cfg(test)]
mod retire_tests {
    use std::sync::Mutex;
    use std::sync::mpsc::{Receiver, Sender, channel};
    use std::time::Duration;

    use super::*;
    use crate::BrokerConfig;

    type Pause = (Sender<()>, Receiver<()>);
    static PAUSE: Mutex<Option<Pause>> = Mutex::new(None);

    /// Pauses the next address removal just after it frees the name,
    /// before its clean-up: it says it got there, and waits to go on.
    pub(super) fn pause_after_release() {
        let pause = PAUSE.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some((reached, go)) = pause {
            let _ = reached.send(());
            let _ = go.recv();
        }
    }

    /// An address is made again while the one of that name removed is still
    /// being cleaned up: its queue must end up on the paging store the
    /// broker holds for the name, not on the one the clean-up destroys.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_address_made_again_while_the_old_one_is_cleaned_up_keeps_its_paging() {
        let dir = tempfile::tempdir().unwrap();
        let file = saranga_config::BrokerConfig::parse(
            r#"<configuration xmlns="urn:activemq"><core xmlns="urn:activemq:core">
                 <persistence-enabled>true</persistence-enabled>
                 <journal-file-size>102400</journal-file-size>
               </core></configuration>"#,
        )
        .unwrap();
        let config =
            BrokerConfig::from_file_config(&file, Arc::new(SelectorFilters), dir.path()).unwrap();
        let broker = crate::Broker::start(config).await.unwrap();
        let po = broker.post_office().clone();
        let queue = |name: &str| {
            let mut spec = QueueSpec::new(name, "a");
            spec.auto_create_address = Some(true);
            spec.durable = true;
            spec
        };
        po.create_queue(queue("q1"), false).unwrap();
        assert!(po.paging().existing_store("a").is_some());
        po.delete_queue("q1", true, false).unwrap();

        let (reached, at_pause) = channel();
        let (go, wait_go) = channel();
        *PAUSE.lock().unwrap() = Some((reached, wait_go));
        let rt = tokio::runtime::Handle::current();
        let remover = {
            let (po, rt) = (po.clone(), rt.clone());
            std::thread::spawn(move || {
                let _rt = rt.enter();
                po.remove_address("a")
            })
        };
        at_pause
            .recv_timeout(Duration::from_secs(10))
            .expect("the removal freed the name");
        let maker = {
            let po = po.clone();
            std::thread::spawn(move || {
                let _rt = rt.enter();
                po.create_queue(queue("q2"), false).map(|_| ())
            })
        };
        std::thread::sleep(Duration::from_millis(300));
        let made_during_clean_up = maker.is_finished();
        go.send(()).unwrap();
        assert!(remover.join().unwrap());
        maker.join().unwrap().unwrap();

        let q2 = po.queue("q2").unwrap();
        let attached = q2.page_subscription().and_then(|s| s.store());
        let held = po.paging().existing_store("a");
        assert!(
            matches!((&attached, &held), (Some(a), Some(h)) if Arc::ptr_eq(a, h)),
            "the new queue is not on the address's paging store (made during the clean-up: {made_during_clean_up})"
        );
        broker.stop().unwrap();
    }
}
