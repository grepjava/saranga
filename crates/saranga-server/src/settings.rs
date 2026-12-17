//! Address settings, resolved for one address. Ported from the subset of
//! `AddressSettings` that the broker acts on; the values and defaults are
//! Artemis's.

use std::sync::Arc;

use crate::RoutingType;

/// The effective settings for an address (`AddressSettings` after
/// `HierarchicalRepository.getMatch`), with defaults applied.
#[derive(Debug, Clone, PartialEq)]
pub struct AddressSettings {
    pub auto_create_queues: bool,
    pub auto_delete_queues: bool,
    pub auto_delete_created_queues: bool,
    pub auto_delete_queues_delay: i64,
    pub auto_delete_queues_message_count: i64,
    pub auto_delete_queues_skip_usage_check: bool,
    pub auto_create_addresses: bool,
    pub auto_delete_addresses: bool,
    pub auto_delete_addresses_delay: i64,
    pub auto_delete_addresses_skip_usage_check: bool,
    /// `config-delete-queues` is `FORCE`: configured queues that leave the
    /// configuration are deleted on reload.
    pub config_delete_queues: bool,
    /// `config-delete-addresses` is `FORCE`.
    pub config_delete_addresses: bool,
    /// `config-delete-diverts` FORCE: a journaled divert no longer
    /// configured is deleted at startup.
    pub config_delete_diverts: bool,
    pub default_purge_on_no_consumers: bool,
    pub default_max_consumers: i32,
    pub default_exclusive_queue: bool,
    pub default_last_value_queue: bool,
    pub default_last_value_key: Option<String>,
    pub default_non_destructive: bool,
    pub default_consumers_before_dispatch: i32,
    pub default_delay_before_dispatch: i64,
    pub default_consumer_window_size: i32,
    /// `queuePrefetch`, from ActiveMQ 5's policy entries: 0 tells an
    /// OpenWire consumer of a queue to pull (a `ConsumerControl`).
    pub queue_prefetch: i32,
    pub default_group_rebalance: bool,
    pub default_group_rebalance_pause_dispatch: bool,
    pub default_group_buckets: i32,
    pub default_group_first_key: Option<String>,
    pub default_ring_size: i64,
    /// `retroactive-message-count`: messages kept for queues made on the
    /// address later.
    pub retroactive_message_count: i64,
    /// `enable-ingress-timestamp`: a message sent to the address is
    /// stamped with the time the broker took it.
    pub enable_ingress_timestamp: bool,
    pub default_address_routing_type: RoutingType,
    pub default_queue_routing_type: RoutingType,
    pub max_delivery_attempts: i32,
    pub dead_letter_address: Option<String>,
    pub expiry_address: Option<String>,
    pub redelivery_delay: i64,
    pub redelivery_multiplier: f64,
    pub redelivery_collision_avoidance_factor: f64,
    /// `max-redelivery-delay`; unset, ten times the redelivery delay
    /// ([`Self::max_redelivery_delay`]).
    pub max_redelivery_delay: Option<i64>,
    pub expiry_delay: i64,
    pub min_expiry_delay: i64,
    pub max_expiry_delay: i64,
    pub no_expiry: bool,
    pub send_to_dla_on_no_route: bool,
    pub auto_create_dead_letter_resources: bool,
    pub dead_letter_queue_prefix: String,
    pub dead_letter_queue_suffix: String,
    pub auto_create_expiry_resources: bool,
    pub expiry_queue_prefix: String,
    pub expiry_queue_suffix: String,
    /// `id-cache-size` for this address; the broker's when unset.
    pub id_cache_size: Option<i32>,
    /// `address-full-policy`.
    pub address_full_policy: AddressFullPolicy,
    /// `disk-full-policy`: what producers get while the disk is past
    /// `max-disk-usage` or `min-disk-free`.
    pub disk_full_policy: DiskFullPolicy,
    /// `max-size-bytes`; -1 for no limit of the address's own.
    pub max_size_bytes: i64,
    /// `max-size-messages`; -1 for no limit.
    pub max_size_messages: i64,
    /// `max-size-bytes-reject-threshold`: under BLOCK, AMQP sends past it
    /// are refused; -1 for none.
    pub max_size_bytes_reject_threshold: i64,
    /// `page-size-bytes`.
    pub page_size_bytes: i64,
    /// `max-read-page-bytes`: paged bytes a queue holds in memory.
    pub max_read_page_bytes: i64,
    /// `max-read-page-messages`.
    pub max_read_page_messages: i64,
    /// `prefetch-page-bytes`.
    pub prefetch_page_bytes: i64,
    /// `prefetch-page-messages`.
    pub prefetch_page_messages: i64,
    /// `page-limit-bytes`: the pages an address may hold, in bytes.
    pub page_limit_bytes: Option<i64>,
    /// `page-limit-messages`: the paged messages a queue may have.
    pub page_limit_messages: Option<i64>,
    /// `page-full-policy`: what a paging address does past its limits.
    pub page_full_policy: Option<PageFullPolicy>,
    /// `management-browse-page-size`: how many messages the listing
    /// operations look at.
    pub management_browse_page_size: i32,
    /// `management-message-attribute-size-limit`: how much of a property
    /// the listing operations show.
    pub management_message_attribute_size_limit: i32,
    /// `slow-consumer-threshold`; -1 checks no consumer.
    pub slow_consumer_threshold: i64,
    pub slow_consumer_threshold_measurement_unit:
        saranga_config::SlowConsumerThresholdMeasurementUnit,
    /// `slow-consumer-check-period`, in seconds.
    pub slow_consumer_check_period: i64,
    pub slow_consumer_policy: saranga_config::SlowConsumerPolicy,
    /// `enable-metrics`: the address's and its queues' meters.
    pub enable_metrics: bool,
    /// `redistribution-delay`: -1 never redistributes a queue's messages to
    /// other nodes of the cluster.
    pub redistribution_delay: i64,
    /// `preserve-delivery-count-on-redistribution`: carry delivery count over
    /// when a message is redistributed to another broker in the cluster.
    pub preserve_delivery_count_on_redistribution: bool,
}

/// `PageFullMessagePolicy`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PageFullPolicy {
    Drop,
    Fail,
}

/// `DiskFullMessagePolicy`: what an address does while the disk is full.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DiskFullPolicy {
    /// Producers get no more credits until the disk has room again.
    #[default]
    Block,
    /// Sends fail.
    Fail,
    /// New messages are dropped.
    Drop,
}

/// `AddressFullMessagePolicy`: what an address does at its size limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AddressFullPolicy {
    /// New messages go to page files.
    #[default]
    Page,
    /// Producers get no more credits until memory is freed.
    Block,
    /// Sends fail.
    Fail,
    /// New messages are dropped.
    Drop,
}

impl AddressSettings {
    /// `DEFAULT_MIN_EXPIRY_DELAY` / `DEFAULT_MAX_EXPIRY_DELAY`: unset.
    pub const NO_EXPIRY_DELAY: i64 = -1;

    /// `getMaxRedeliveryDelay`: as set, or ten times the redelivery delay.
    pub fn max_redelivery_delay(&self) -> i64 {
        self.max_redelivery_delay
            .unwrap_or_else(|| self.redelivery_delay.wrapping_mul(10))
    }
}

impl Default for AddressSettings {
    /// The `AddressSettings` / `ActiveMQDefaultConfiguration` defaults.
    fn default() -> Self {
        Self {
            auto_create_queues: true,
            auto_delete_queues: true,
            auto_delete_created_queues: false,
            auto_delete_queues_delay: 0,
            auto_delete_queues_skip_usage_check: false,
            auto_delete_queues_message_count: 0,
            auto_create_addresses: true,
            auto_delete_addresses: true,
            auto_delete_addresses_delay: 0,
            auto_delete_addresses_skip_usage_check: false,
            config_delete_queues: false,
            config_delete_addresses: false,
            config_delete_diverts: false,
            default_purge_on_no_consumers: false,
            default_max_consumers: -1,
            default_exclusive_queue: false,
            default_last_value_queue: false,
            default_last_value_key: None,
            default_non_destructive: false,
            default_consumers_before_dispatch: 0,
            default_delay_before_dispatch: -1,
            default_consumer_window_size: 1024 * 1024,
            queue_prefetch: 1000,
            default_group_rebalance: false,
            default_group_rebalance_pause_dispatch: false,
            default_group_buckets: -1,
            default_group_first_key: None,
            default_ring_size: -1,
            retroactive_message_count: 0,
            enable_ingress_timestamp: false,
            default_address_routing_type: RoutingType::Multicast,
            default_queue_routing_type: RoutingType::Multicast,
            max_delivery_attempts: 10,
            dead_letter_address: None,
            expiry_address: None,
            redelivery_delay: 0,
            redelivery_multiplier: 1.0,
            redelivery_collision_avoidance_factor: 0.0,
            max_redelivery_delay: None,
            expiry_delay: -1,
            min_expiry_delay: -1,
            max_expiry_delay: -1,
            no_expiry: false,
            send_to_dla_on_no_route: false,
            auto_create_dead_letter_resources: false,
            dead_letter_queue_prefix: "DLQ.".into(),
            dead_letter_queue_suffix: String::new(),
            auto_create_expiry_resources: false,
            expiry_queue_prefix: "EXP.".into(),
            expiry_queue_suffix: String::new(),
            id_cache_size: None,
            address_full_policy: AddressFullPolicy::Page,
            disk_full_policy: DiskFullPolicy::Block,
            max_size_bytes: -1,
            max_size_messages: -1,
            max_size_bytes_reject_threshold: -1,
            page_size_bytes: 10 * 1024 * 1024,
            max_read_page_bytes: 20 * 1024 * 1024,
            max_read_page_messages: -1,
            prefetch_page_bytes: 20 * 1024 * 1024,
            prefetch_page_messages: -1,
            page_limit_bytes: None,
            page_limit_messages: None,
            page_full_policy: None,
            management_browse_page_size: 200,
            slow_consumer_threshold:
                saranga_config::AddressSettings::DEFAULT_SLOW_CONSUMER_THRESHOLD,
            slow_consumer_threshold_measurement_unit:
                saranga_config::AddressSettings::DEFAULT_SLOW_CONSUMER_THRESHOLD_MEASUREMENT_UNIT,
            slow_consumer_check_period:
                saranga_config::AddressSettings::DEFAULT_SLOW_CONSUMER_CHECK_PERIOD,
            slow_consumer_policy: saranga_config::AddressSettings::DEFAULT_SLOW_CONSUMER_POLICY,
            enable_metrics: saranga_config::AddressSettings::DEFAULT_ENABLE_METRICS,
            redistribution_delay: saranga_config::AddressSettings::DEFAULT_REDISTRIBUTION_DELAY,
            preserve_delivery_count_on_redistribution:
                saranga_config::AddressSettings::DEFAULT_PRESERVE_DELIVERY_COUNT_ON_REDISTRIBUTION,
            management_message_attribute_size_limit: 256,
        }
    }
}

/// Resolves the settings for an address (`HierarchicalRepository`).
pub trait SettingsRepository: Send + Sync {
    fn get_match(&self, address: &str) -> Arc<AddressSettings>;

    /// Replaces the match rules (`HierarchicalRepository.swap`), as
    /// configuration reload does. False if these settings cannot change.
    fn swap(
        &self,
        _rules: saranga_config::HierarchicalRepository<saranga_config::AddressSettings>,
    ) -> bool {
        false
    }

    /// The settings as configured for an address, merged over its matches
    /// and with nothing defaulted (`getMatch` for `toJSON`).
    fn configured(&self, _address: &str) -> Option<saranga_config::AddressSettings> {
        None
    }

    /// `addMatch`: settings for a match, added at runtime (management).
    /// False if these settings cannot change.
    fn add_match(&self, _match: &str, _settings: saranga_config::AddressSettings) -> bool {
        false
    }

    /// `removeMatch`.
    fn remove_match(&self, _match: &str) -> bool {
        false
    }

    /// Every match with its settings as configured, and whether management
    /// added it.
    fn entries(&self) -> Vec<(String, saranga_config::AddressSettings, bool)> {
        Vec::new()
    }

    /// The matches that apply to an address with their settings, most
    /// specific first: what [`Self::configured`] merges.
    fn matching(&self, _address: &str) -> Vec<(String, saranga_config::AddressSettings)> {
        Vec::new()
    }
}

/// One set of settings for every address.
pub struct UniformSettings(pub Arc<AddressSettings>);

impl SettingsRepository for UniformSettings {
    fn get_match(&self, _address: &str) -> Arc<AddressSettings> {
        self.0.clone()
    }
}
