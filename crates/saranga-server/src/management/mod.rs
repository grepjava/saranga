//! Management (`ManagementServiceImpl`): the broker's resources, their
//! attributes and operations, reached through messages sent to the
//! management address from any protocol.
//!
//! A resource is named as `ResourceNames` names it: `broker`,
//! `address.<name>`, `queue.<name>`, `divert.<name>` and
//! `acceptor.<name>`. An attribute is
//! read as the control's getter would be, and an operation is matched to
//! one of the control's methods by name and parameter count, its
//! parameters converted from JSON as `invokeOperation` converts them.

mod address;
pub mod args;
mod connections;
mod counters;
pub use saranga_buffer::json;
pub mod export;
mod messages;
pub use messages::{Composed, composite, export as export_messages, import as import_messages};
pub use security::role_json;
pub use server::settings_json;
mod queue;
pub mod requestor;
pub(crate) use queue::internal_prefix;
mod security;
mod server;
mod transactions;
mod views;

use std::sync::Arc;

use saranga_buffer::{PropertyValue, Reader, SimpleString, Writer};
use saranga_message::{CoreMessage, message_type};

use crate::Broker;
pub use json::Json;
use saranga_config::CheckType;
pub(crate) use security::recovered as recovered_security_setting;
pub use server::{VERSION, print_duration, queue_config_json, queue_spec_from_json};
pub use views::view_fields;

tokio::task_local! {
    /// The subject a call runs as (`SecurityManagerShim.currentSubject()`):
    /// the web console's or Jolokia's logged-in user. Management messages
    /// run as none.
    static SUBJECT: Arc<saranga_security::jaas::Subject>;
}

/// Runs `f` as `subject`, as the web console's authentication filter runs
/// each request with `Subject.doAs`.
pub async fn as_subject<F: std::future::Future>(
    subject: Option<Arc<saranga_security::jaas::Subject>>,
    f: F,
) -> F::Output {
    match subject {
        Some(s) => SUBJECT.scope(s, f).await,
        None => f.await,
    }
}

/// The subject the current call runs as.
fn current_subject() -> Option<Arc<saranga_security::jaas::Subject>> {
    SUBJECT.try_with(Arc::clone).ok()
}

/// `ManagementHelper.HDR_RESOURCE_NAME`.
pub const HDR_RESOURCE_NAME: &str = "_AMQ_ResourceName";
/// `ManagementHelper.HDR_ATTRIBUTE`.
pub const HDR_ATTRIBUTE: &str = "_AMQ_Attribute";
/// `ManagementHelper.HDR_OPERATION_NAME`.
pub const HDR_OPERATION_NAME: &str = "_AMQ_OperationName";
/// `ManagementHelper.HDR_OPERATION_SUCCEEDED`.
pub const HDR_OPERATION_SUCCEEDED: &str = "_AMQ_OperationSucceeded";
/// `MessageUtil.CORRELATIONID_HEADER_NAME`.
pub const CORRELATION_ID: &str = "JMSCorrelationID";
/// `MessageUtil.REPLYTO_HEADER_NAME`.
pub const REPLY_TO: &str = "JMSReplyTo";
/// `ManagementServiceImpl`'s fallback correlation: the AMQP message ID.
const NATIVE_MESSAGE_ID: &str = "NATIVE_MESSAGE_ID";

/// What an operation or attribute read gives: its result, or the text of
/// the exception it threw.
pub type Outcome = Result<Json, String>;

/// The management side of the broker's configuration.
#[derive(Debug, Clone)]
pub struct ManagementConfig {
    /// `management-address`.
    pub address: String,
    /// `management-notification-address`.
    pub notification_address: String,
    /// `suppress-session-notifications`.
    pub suppress_session_notifications: bool,
    /// `message-counter-enabled`.
    pub message_counter_enabled: bool,
    /// `message-counter-sample-period`.
    pub message_counter_sample_period: i64,
    /// `message-counter-max-day-history`.
    pub message_counter_max_day_history: i32,
    /// `management-rbac-prefix`, when `management-message-rbac` is on.
    pub rbac_prefix: Option<String>,
    /// `view-permission-method-match-pattern`, matched against the whole
    /// method name.
    pub view_permission: Option<regex::Regex>,
    /// The broker's `name`.
    pub name: String,
    /// The parsed `broker.xml`, for the attributes that report it.
    pub file: Option<Arc<saranga_config::BrokerConfig>>,
    /// The `broker.xml` it came from, for `reloadConfigurationFile`.
    pub file_path: Option<std::path::PathBuf>,
}

impl Default for ManagementConfig {
    fn default() -> Self {
        Self {
            address: "activemq.management".to_owned(),
            notification_address: "activemq.notifications".to_owned(),
            suppress_session_notifications: false,
            message_counter_enabled: false,
            message_counter_sample_period: 10_000,
            message_counter_max_day_history: 10,
            rbac_prefix: None,
            view_permission: view_permission("^(get|is|count|list|browse|query|canInvoke).*$"),
            name: "localhost".to_owned(),
            file: None,
            file_path: None,
        }
    }
}

/// `Pattern.compile` of `view-permission-method-match-pattern`, for
/// `Matcher.matches`: the whole name must match. `None` if it is not a
/// pattern (the parser has refused it already).
pub fn view_permission(pattern: &str) -> Option<regex::Regex> {
    regex::Regex::new(&format!("^(?:{pattern})$")).ok()
}

/// Who makes a management call.
#[derive(Clone, Copy, Default)]
pub struct Caller<'a> {
    /// For `management-message-rbac`: the security store and the sending
    /// session. `None` without security, for the broker's own calls, and
    /// for callers that checked the permissions themselves.
    pub security: Option<(
        &'a saranga_security::SecurityStore,
        &'a saranga_security::SecurityAuth,
    )>,
    /// For the audit log; `None` for the broker's own calls (metrics),
    /// which are not audited.
    pub who: Option<crate::audit::Who<'a>>,
}

/// The broker's management service.
pub struct Management {
    config: ManagementConfig,
    counters: counters::MessageCounters,
    /// When the broker started, in epoch milliseconds.
    started_at: i64,
    /// Serializes file-backed user management (`addUser`/`resetUser`/
    /// `removeUser`), whose read-modify-write of the users and roles files
    /// would otherwise lose concurrent updates. Artemis's `userLock`.
    user_lock: std::sync::Mutex<()>,
}

/// A resource, by its management name.
enum Resource {
    Broker,
    Address(String),
    Queue(crate::queue::Queue),
    Divert(Arc<crate::postoffice::Divert>),
    Acceptor(String),
    BroadcastGroup(Arc<crate::discovery::BroadcastGroup>),
    Bridge(Arc<crate::bridge::Bridge>),
    BrokerConnection(Arc<dyn crate::broker_connection::BrokerConnection>),
    ClusterConnection(Arc<crate::cluster::ClusterConnection>),
    ConnectionRouter(Arc<crate::routing::ConnectionRouter>),
}

/// The attributes of each kind of resource read through an `is` method,
/// as the Artemis control interfaces declare them; every other attribute
/// is read through `get` (`getAttribute` finds the method before calling
/// it). saranga-management's tests check this against its catalog.
pub const IS_GETTERS: &[(&str, &[&str])] = &[
    (
        "broker",
        &[
            "Active",
            "AsyncConnectionExecutionEnabled",
            "Backup",
            "Clustered",
            "CreateBindingsDir",
            "CreateJournalDir",
            "EmbeddedWebServerStarted",
            "FailoverOnServerShutdown",
            "JournalSyncNonTransactional",
            "JournalSyncTransactional",
            "MessageCounterEnabled",
            "PersistDeliveryCountBeforeDelivery",
            "PersistIDCache",
            "PersistenceEnabled",
            "ReplicaSync",
            "SecurityEnabled",
            "SharedStore",
            "Started",
            "WildcardRoutingEnabled",
        ],
    ),
    (
        "address",
        &[
            "AutoCreated",
            "BlockedViaManagement",
            "Internal",
            "Paging",
            "Paused",
            "RetroactiveResource",
            "Temporary",
        ],
    ),
    (
        "queue",
        &[
            "AutoDelete",
            "ConfigurationManaged",
            "Durable",
            "Enabled",
            "Exclusive",
            "GroupRebalance",
            "GroupRebalancePauseDispatch",
            "InternalQueue",
            "LastValue",
            "Paused",
            "PersistedPause",
            "PurgeOnNoConsumers",
            "RetroactiveResource",
            "Temporary",
        ],
    ),
    ("divert", &["Exclusive", "RetroactiveResource"]),
    ("acceptor", &["Started"]),
    ("broadcastgroup", &["Started"]),
    (
        "bridge",
        &["Connected", "HA", "Started", "UseDuplicateDetection"],
    ),
    ("brokerconnection", &["Connected", "Started"]),
    ("clusterconnection", &["DuplicateDetection", "Started"]),
    ("connectionrouter", &[]),
];

impl Resource {
    /// Its kind, as [`IS_GETTERS`] names it.
    fn kind(&self) -> &'static str {
        match self {
            Self::Broker => "broker",
            Self::Address(_) => "address",
            Self::Queue(_) => "queue",
            Self::Divert(_) => "divert",
            Self::Acceptor(_) => "acceptor",
            Self::BroadcastGroup(_) => "broadcastgroup",
            Self::Bridge(_) => "bridge",
            Self::BrokerConnection(_) => "brokerconnection",
            Self::ClusterConnection(_) => "clusterconnection",
            Self::ConnectionRouter(_) => "connectionrouter",
        }
    }

    /// The method an attribute is read through: `is<Attribute>` for a
    /// boolean one the control declares so, else `get<Attribute>`.
    fn getter(&self, upper: &str) -> String {
        let is = IS_GETTERS
            .iter()
            .find(|(k, _)| *k == self.kind())
            .is_some_and(|(_, names)| names.contains(&upper));
        format!("{}{upper}", if is { "is" } else { "get" })
    }

    /// The control that audits calls on it, and its name.
    fn audited(&self) -> (crate::audit::Control, String) {
        use crate::audit::Control;
        match self {
            Resource::Broker => (Control::Broker, String::new()),
            Resource::Address(a) => (Control::Address, a.clone()),
            Resource::Queue(q) => (Control::Queue, q.name().to_string()),
            Resource::Divert(d) => (Control::Divert, d.name.to_string()),
            Resource::Acceptor(a) => (Control::Acceptor, a.clone()),
            Resource::BroadcastGroup(g) => (Control::BroadcastGroup, g.config().name.clone()),
            Resource::Bridge(b) => (Control::Bridge, b.name().to_owned()),
            Resource::BrokerConnection(c) => (Control::BrokerConnection, c.name().to_owned()),
            Resource::ClusterConnection(c) => (Control::ClusterConnection, c.config().name.clone()),
            Resource::ConnectionRouter(r) => (Control::ConnectionRouter, r.name().to_owned()),
        }
    }
}

impl Management {
    pub fn new(config: ManagementConfig) -> Self {
        Self {
            counters: counters::MessageCounters::new(
                config.message_counter_enabled,
                config.message_counter_sample_period,
                config.message_counter_max_day_history,
            ),
            config,
            started_at: crate::message::now_millis(),
            user_lock: std::sync::Mutex::new(()),
        }
    }

    /// Guards file-backed user management against concurrent read-modify-write.
    pub(crate) fn user_lock(&self) -> std::sync::MutexGuard<'_, ()> {
        self.user_lock.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn config(&self) -> &ManagementConfig {
        &self.config
    }

    /// The management address (`getManagementAddress`).
    pub fn address(&self) -> &str {
        &self.config.address
    }

    pub fn started_at(&self) -> i64 {
        self.started_at
    }

    /// The message counters (`getMessageCounterManager`).
    pub fn counters(&self) -> &counters::MessageCounters {
        &self.counters
    }

    /// `securityCheck` with `permissionForInvoke`: with
    /// `management-message-rbac`, the view permission (a method the view
    /// pattern matches) or the edit permission on
    /// `<prefix>.<resource>.<method>`.
    fn security_check(&self, caller: Caller, resource: &str, method: &str) -> Result<(), String> {
        let (Some(prefix), Some((store, auth))) = (&self.config.rbac_prefix, caller.security)
        else {
            return Ok(());
        };
        let view = self
            .config
            .view_permission
            .as_ref()
            .is_some_and(|p| p.is_match(method));
        let check = if view {
            CheckType::View
        } else {
            CheckType::Edit
        };
        store
            .check(&format!("{prefix}.{resource}.{method}"), None, check, auth)
            .map_err(|e| e.0)
    }

    /// Whether a resource of this management name exists.
    pub fn exists(&self, broker: &Broker, resource: &str) -> bool {
        self.resource(broker, resource).is_some()
    }

    /// The `management-message-rbac` check of a method on a resource (a
    /// getter for an attribute), as a management message gets it.
    pub fn permits(&self, caller: Caller, resource: &str, method: &str) -> Result<(), String> {
        self.security_check(caller, resource, method)
    }

    fn resource(&self, broker: &Broker, name: &str) -> Option<Resource> {
        let po = broker.post_office();
        if name == "broker" {
            return Some(Resource::Broker);
        }
        if let Some(a) = name.strip_prefix("address.") {
            return po.address_info(a).map(|_| Resource::Address(a.to_owned()));
        }
        if let Some(q) = name.strip_prefix("queue.") {
            return po.queue(q).map(Resource::Queue);
        }
        if let Some(d) = name.strip_prefix("divert.") {
            return po.divert(d).map(Resource::Divert);
        }
        if let Some(a) = name.strip_prefix("acceptor.") {
            return broker.acceptor(a).map(|_| Resource::Acceptor(a.to_owned()));
        }
        if let Some(g) = name.strip_prefix("broadcastgroup.") {
            return broker
                .broadcast_group(g)
                .cloned()
                .map(Resource::BroadcastGroup);
        }
        if let Some(b) = name.strip_prefix("bridge.") {
            return broker.bridges().get(b).map(Resource::Bridge);
        }
        if let Some(c) = name.strip_prefix("brokerconnection.") {
            return broker
                .broker_connection_registry()
                .get(c)
                .map(Resource::BrokerConnection);
        }
        if let Some(c) = name.strip_prefix("clusterconnection.") {
            return broker
                .cluster_named(c)
                .cloned()
                .map(Resource::ClusterConnection);
        }
        if let Some(r) = name.strip_prefix("connectionrouter.") {
            return broker.routers().get(r).map(Resource::ConnectionRouter);
        }
        None
    }

    /// `getAttribute`: the value of a resource's attribute, read through
    /// its `get` or `is` method.
    pub async fn attribute(
        &self,
        broker: &Arc<Broker>,
        resource: &str,
        attribute: &str,
        caller: Caller<'_>,
    ) -> Outcome {
        let problem = || format!("Problem while retrieving attribute {attribute}");
        let Some(r) = self.resource(broker, resource) else {
            return Err(problem());
        };
        let mut chars = attribute.chars();
        let upper: String = match chars.next() {
            Some(c) => c.to_uppercase().chain(chars).collect(),
            None => return Err(problem()),
        };
        // `getAttribute`: the getter is checked before it is called, so a
        // refused caller neither works the value out nor has it audited.
        let method = r.getter(&upper);
        if self.security_check(caller, resource, &method).is_err() {
            return Err(problem());
        }
        let found = match &r {
            Resource::Broker => server::attribute(self, broker, &upper).await,
            Resource::Address(a) => address::attribute(broker, a, &upper).await,
            Resource::Queue(q) => queue::attribute(broker, q, &upper).await,
            Resource::Divert(d) => Ok(divert_attribute(broker, d, &upper)),
            Resource::Acceptor(a) => Ok(acceptor_attribute(broker, a, &upper)),
            Resource::BroadcastGroup(g) => Ok(broadcast_group_attribute(g, &upper)),
            Resource::Bridge(b) => bridge_attribute(b, &upper),
            Resource::BrokerConnection(c) => Ok(broker_connection_attribute(c.as_ref(), &upper)),
            Resource::ClusterConnection(c) => Ok(cluster_connection_attribute(broker, c, &upper)),
            Resource::ConnectionRouter(r) => Ok(router_attribute(r, &upper)),
        };
        match found {
            Ok(Some(v)) => {
                let (control, name) = r.audited();
                crate::audit::management_call(broker, control, &name, &method, &[], caller.who);
                Ok(v)
            }
            Ok(None) | Err(_) => Err(problem()),
        }
    }

    /// The method `attribute` reads an attribute of a resource through
    /// (`getX`, or `isX`), without reading it: what a caller needs the
    /// permission for. `None` for no such resource or an empty name.
    pub fn getter(&self, broker: &Broker, resource: &str, attribute: &str) -> Option<String> {
        let r = self.resource(broker, resource)?;
        let mut chars = attribute.chars();
        let upper: String = chars.next()?.to_uppercase().chain(chars).collect();
        Some(r.getter(&upper))
    }

    /// `QueueControl.browse`, whose composite data only the web API can
    /// carry: `page` is a page number and size.
    pub async fn browse(
        &self,
        broker: &Arc<Broker>,
        queue: &str,
        page: Option<(i32, i32)>,
        filter: Option<String>,
        caller: Caller<'_>,
    ) -> Outcome {
        let Some(q) = broker.post_office().queue(queue) else {
            return Err(format!("AMQ229017: Queue {queue} does not exist"));
        };
        let params: Vec<Json> = match (page, &filter) {
            (None, None) => Vec::new(),
            (None, Some(f)) => vec![Json::from(f.as_str())],
            (Some((p, s)), None) => vec![Json::from(i64::from(p)), Json::from(i64::from(s))],
            (Some((p, s)), Some(f)) => vec![
                Json::from(i64::from(p)),
                Json::from(i64::from(s)),
                Json::from(f.as_str()),
            ],
        };
        crate::audit::management_call(
            broker,
            crate::audit::Control::Queue,
            queue,
            "browse",
            &params,
            caller.who,
        );
        let result = queue::browse(broker, &q, page, filter).await;
        crate::audit::browsed(queue, &result, caller.who);
        result
    }

    /// `invokeOperation`.
    pub async fn invoke(
        &self,
        broker: &Arc<Broker>,
        resource: &str,
        operation: &str,
        params: &[Json],
        caller: Caller<'_>,
    ) -> Outcome {
        let Some(r) = self.resource(broker, resource) else {
            return Err(format!(
                "AMQ229067: Cannot find resource with name {resource}"
            ));
        };
        self.security_check(caller, resource, operation)?;
        let (control, name) = r.audited();
        crate::audit::management_call(broker, control, &name, operation, params, caller.who);
        let result = self.dispatch(broker, &r, operation, params).await;
        crate::audit::management_result(control, &name, operation, params, &result, caller.who);
        result
    }

    async fn dispatch(
        &self,
        broker: &Arc<Broker>,
        r: &Resource,
        operation: &str,
        params: &[Json],
    ) -> Outcome {
        let call = args::Call {
            op: operation,
            params,
        };
        let found = match r {
            Resource::Broker => server::invoke(self, broker, &call).await,
            Resource::Address(a) => address::invoke(broker, a, &call).await,
            Resource::Queue(q) => queue::invoke(broker, q, &call).await,
            Resource::Divert(_) => None,
            Resource::Acceptor(a) => invoke_acceptor(broker, a, &call).await,
            Resource::BroadcastGroup(g) => invoke_broadcast_group(g, &call),
            Resource::Bridge(b) => invoke_bridge(b, &call).await,
            Resource::BrokerConnection(c) => invoke_broker_connection(c.as_ref(), &call),
            Resource::ClusterConnection(c) => invoke_cluster_connection(c, &call).await,
            Resource::ConnectionRouter(r) => invoke_router(r, &call).await,
        };
        if let Some(outcome) = found {
            return outcome;
        }
        // A getter is a method too.
        if params.is_empty() {
            for prefix in ["get", "is"] {
                if let Some(attr) = operation.strip_prefix(prefix)
                    && attr.starts_with(|c: char| c.is_ascii_uppercase())
                {
                    let value = match r {
                        Resource::Broker => server::attribute(self, broker, attr).await,
                        Resource::Address(a) => address::attribute(broker, a, attr).await,
                        Resource::Queue(q) => queue::attribute(broker, q, attr).await,
                        Resource::Divert(d) => Ok(divert_attribute(broker, d, attr)),
                        Resource::Acceptor(a) => Ok(acceptor_attribute(broker, a, attr)),
                        Resource::BroadcastGroup(g) => Ok(broadcast_group_attribute(g, attr)),
                        Resource::Bridge(b) => bridge_attribute(b, attr),
                        Resource::BrokerConnection(c) => {
                            Ok(broker_connection_attribute(c.as_ref(), attr))
                        }
                        Resource::ClusterConnection(c) => {
                            Ok(cluster_connection_attribute(broker, c, attr))
                        }
                        Resource::ConnectionRouter(r) => Ok(router_attribute(r, attr)),
                    };
                    match value {
                        Ok(Some(v)) => return Ok(v),
                        Err(e) => return Err(e),
                        Ok(None) => {}
                    }
                }
            }
        }
        Err(format!(
            "AMQ229069: no operation {operation}/{}",
            params.len()
        ))
    }

    /// `handleMessage`: runs the request a message to the management
    /// address carries and returns the reply, to go to its reply-to
    /// address.
    pub async fn handle_message(
        &self,
        broker: &Arc<Broker>,
        request: &CoreMessage,
        caller: Caller<'_>,
    ) -> CoreMessage {
        let mut reply = CoreMessage {
            message_id: broker.post_office().ids().next(),
            message_type: message_type::TEXT,
            ..Default::default()
        };
        let prop = |name: &str| crate::message::string_property(request, name);
        if let Some(reply_to) = request.properties.get_str(REPLY_TO) {
            reply.properties.insert(REPLY_TO.into(), reply_to.clone());
        }
        // getCorrelationIdentity: the correlation ID, else the message ID.
        let correlation = request
            .properties
            .get_str(CORRELATION_ID)
            .cloned()
            .unwrap_or_else(|| {
                let id = prop(NATIVE_MESSAGE_ID).unwrap_or_else(|| match request.user_id {
                    Some(u) => uuid::Uuid::from_bytes(u).to_string(),
                    None => "null".to_owned(),
                });
                PropertyValue::String(SimpleString::from(id.as_str()))
            });
        reply.properties.insert(CORRELATION_ID.into(), correlation);
        let resource = prop(HDR_RESOURCE_NAME).unwrap_or_default();
        let outcome = if let Some(operation) = prop(HDR_OPERATION_NAME) {
            match operation_parameters(request) {
                Ok(params) => {
                    let o = self
                        .invoke(broker, &resource, &operation, &params, caller)
                        .await;
                    if let Err(e) = &o {
                        tracing::trace!(
                            "AMQ222111: exception while invoking {operation} on {resource}: {e}"
                        );
                    }
                    Some(o)
                }
                Err(e) => Some(Err(e)),
            }
        } else if let Some(attribute) = prop(HDR_ATTRIBUTE) {
            let o = self.attribute(broker, &resource, &attribute, caller).await;
            if let Err(e) = &o {
                tracing::trace!(
                    "AMQ222112: exception while retrieving attribute {attribute} on {resource}: {e}"
                );
            }
            Some(o)
        } else {
            None
        };
        if let Some(outcome) = outcome {
            let (succeeded, result) = match outcome {
                Ok(v) => (true, v),
                Err(e) => (false, Json::String(e)),
            };
            reply.properties.insert(
                HDR_OPERATION_SUCCEEDED.into(),
                PropertyValue::Bool(succeeded),
            );
            store_result(&mut reply, result);
        }
        reply
    }
}

/// `ManagementHelper.retrieveOperationParameters`: the body's nullable
/// string, a JSON array.
fn operation_parameters(message: &CoreMessage) -> Result<Vec<Json>, String> {
    let text = Reader::new(&message.body)
        .nullable_simple_string()
        .map_err(|e| e.to_string())?;
    match text {
        None => Ok(Vec::new()),
        Some(t) => match Json::parse(&t.to_string_lossy())? {
            Json::Array(items) => Ok(items),
            _ => Err("The operation parameters are not a JSON array".to_owned()),
        },
    }
}

/// `ManagementHelper.storeResult`: the result as a one-element JSON array,
/// or null.
fn store_result(reply: &mut CoreMessage, result: Json) {
    let text = (!result.is_null()).then(|| Json::Array(vec![result]).to_string());
    let mut w = Writer::new();
    w.nullable_simple_string(text.map(|t| SimpleString::from(t.as_str())).as_ref());
    reply.body = w.into_vec().into();
}

pub(super) fn is_password_key(key: &str) -> bool {
    key.to_ascii_lowercase().contains("password")
}

/// `TransportConfiguration.redact`: values of keys containing `"password"`
/// (ASCII case-insensitive) are replaced with `"****"`.
pub(super) fn redact_param<'a>(key: &str, value: &'a str) -> &'a str {
    if is_password_key(key) { "****" } else { value }
}

/// `DivertControl`'s attributes.
/// `AcceptorControl`'s attributes.
fn acceptor_attribute(broker: &Broker, name: &str, attr: &str) -> Option<Json> {
    let (acceptor, started) = broker.acceptor(name)?;
    Some(match attr {
        "Name" => Json::from(name),
        "FactoryClassName" => Json::from(crate::acceptors::FACTORY),
        "Parameters" => {
            let mut params: Vec<_> = acceptor.params.iter().collect();
            params.sort();
            let mut m = Json::object();
            for (k, v) in params {
                m.put(k, redact_param(k, v));
            }
            m
        }
        "Started" => Json::from(started),
        _ => return None,
    })
}

/// `AcceptorControl`'s operations.
async fn invoke_acceptor(
    broker: &Arc<Broker>,
    name: &str,
    call: &args::Call<'_>,
) -> Option<Outcome> {
    if !call.params.is_empty() {
        return None;
    }
    let done = |r: Result<(), String>| r.map(|()| Json::Null);
    Some(match call.op {
        "start" => done(broker.start_acceptor(name).await),
        "stop" => done(broker.stop_acceptor(name).await),
        "reload" => done(broker.reload_acceptor(name).await),
        _ => return None,
    })
}

/// `BroadcastGroupControl`'s attributes.
fn broadcast_group_attribute(g: &crate::discovery::BroadcastGroup, attr: &str) -> Option<Json> {
    let c = g.config();
    Some(match attr {
        "Name" => Json::from(c.name.as_str()),
        "BroadcastPeriod" => Json::from(c.broadcast_period.as_millis() as i64),
        "ConnectorPairs" => Json::Array(
            c.connector_names
                .iter()
                .map(|n| Json::from(n.as_str()))
                .collect(),
        ),
        "ConnectorPairsAsJSON" => Json::from(
            Json::Array(
                c.connector_names
                    .iter()
                    .map(|n| Json::from(n.as_str()))
                    .collect(),
            )
            .to_string(),
        ),
        "GroupAddress" => Json::from(c.endpoint.group_address.clone()),
        "GroupPort" => Json::from(c.endpoint.group_port),
        "LocalBindPort" => Json::from(c.endpoint.local_bind_port),
        "Started" => Json::from(g.is_started()),
        _ => return None,
    })
}

/// `BroadcastGroupControl`'s operations.
fn invoke_broadcast_group(
    g: &crate::discovery::BroadcastGroup,
    call: &args::Call<'_>,
) -> Option<Outcome> {
    if !call.params.is_empty() {
        return None;
    }
    Some(match call.op {
        "start" => g.start().map(|()| Json::Null).map_err(|e| e.to_string()),
        "stop" => {
            g.stop();
            Ok(Json::Null)
        }
        _ => return None,
    })
}

/// `BridgeControl`'s attributes.
fn bridge_attribute(b: &crate::bridge::Bridge, attr: &str) -> Result<Option<Json>, String> {
    let c = b.config();
    let transformer = c.transformer.as_ref();
    let properties = || {
        let mut o = Json::object();
        for (k, v) in transformer
            .map(|t| t.properties.as_slice())
            .unwrap_or_default()
        {
            o.put(k, v.as_str());
        }
        o
    };
    Ok(Some(match attr {
        "Name" => Json::from(c.name.as_str()),
        "QueueName" => Json::from(c.queue_name.clone()),
        "ForwardingAddress" => Json::from(c.forwarding_address.clone()),
        "FilterString" => Json::from(c.filter.clone()),
        "TransformerClassName" => Json::from(transformer.map(|t| t.class_name.clone())),
        "TransformerPropertiesAsJSON" => Json::from(properties().to_string()),
        "TransformerProperties" => match transformer {
            Some(_) => properties(),
            None => Json::Null,
        },
        // `staticConnectors.toArray`: none at all is a NullPointerException.
        "StaticConnectors" => match &c.static_connectors {
            Some(names) => Json::Array(names.iter().map(|n| Json::from(n.as_str())).collect()),
            None => return Err("java.lang.NullPointerException".to_owned()),
        },
        "DiscoveryGroupName" => Json::from(c.discovery_group.clone()),
        "RetryInterval" => Json::from(c.retry_interval),
        "RetryIntervalMultiplier" => Json::from(c.retry_interval_multiplier),
        "MaxRetryInterval" => Json::from(c.max_retry_interval),
        "ReconnectAttempts" => Json::from(c.reconnect_attempts),
        "UseDuplicateDetection" => Json::from(c.use_duplicate_detection),
        "HA" => Json::from(c.ha),
        "MessagesPendingAcknowledgement" => {
            Json::from(b.metrics().messages_pending_acknowledgement())
        }
        "MessagesAcknowledged" => Json::from(b.metrics().messages_acknowledged()),
        "Metrics" => metrics_map(
            b.metrics().messages_pending_acknowledgement(),
            b.metrics().messages_acknowledged(),
        ),
        "Connected" => Json::from(b.is_connected()),
        "Started" => Json::from(b.is_started()),
        _ => return Ok(None),
    }))
}

/// A `HashMap` of string keys, in its iteration order.
fn java_map<V: Into<Json>>(entries: Vec<(String, V)>) -> Json {
    let hashes: Vec<i32> = entries
        .iter()
        .map(|(k, _)| {
            k.encode_utf16()
                .fold(0i32, |h, c| h.wrapping_mul(31).wrapping_add(i32::from(c)))
        })
        .collect();
    let mut slots: Vec<Option<(String, V)>> = entries.into_iter().map(Some).collect();
    let mut o = Json::object();
    for i in saranga_buffer::java_hash::hash_map_order(&hashes, None) {
        if let Some((k, v)) = slots[i].take() {
            o.put(&k, v);
        }
    }
    o
}

/// `BridgeMetrics.convertToMap` and `ClusterConnectionMetrics.convertToMap`:
/// a `HashMap` of the two counts.
fn metrics_map(pending: i64, acknowledged: i64) -> Json {
    java_map(vec![
        ("messagesPendingAcknowledgement".to_owned(), pending),
        ("messagesAcknowledged".to_owned(), acknowledged),
    ])
}

/// `ClusterConnectionControl`'s attributes.
fn cluster_connection_attribute(
    broker: &Broker,
    c: &crate::cluster::ClusterConnection,
    attr: &str,
) -> Option<Json> {
    let s = &c.config().settings;
    let connectors = || {
        Json::Array(
            s.static_connectors
                .iter()
                .map(|n| Json::from(n.as_str()))
                .collect(),
        )
    };
    Some(match attr {
        "Name" => Json::from(s.name.as_str()),
        "Address" => Json::from(s.address.as_str()),
        "NodeID" => Json::from(c.node_id()),
        "DuplicateDetection" => Json::from(s.use_duplicate_detection),
        "MessageLoadBalancingType" => Json::from(s.message_load_balancing.name()),
        "Topology" => Json::from(c.describe_topology(broker)),
        "MaxHops" => Json::from(s.max_hops),
        "StaticConnectors" => connectors(),
        "StaticConnectorsAsJSON" => Json::from(connectors().to_string()),
        "DiscoveryGroupName" => Json::from(s.discovery_group.clone()),
        "RetryInterval" => Json::from(s.retry_interval),
        "Nodes" => java_map(c.nodes()),
        "MessagesPendingAcknowledgement" => Json::from(c.metrics().0),
        "MessagesAcknowledged" => Json::from(c.metrics().1),
        "Metrics" => {
            let (pending, acknowledged) = c.metrics();
            metrics_map(pending, acknowledged)
        }
        "ProducerWindowSize" => Json::from(i64::from(s.producer_window_size)),
        "Started" => Json::from(c.is_started()),
        _ => return None,
    })
}

/// `ClusterConnectionControl`'s operations: `start`, `stop`, which waits
/// for the records to close (`flushExecutor`), and `getBridgeMetrics`.
async fn invoke_cluster_connection(
    c: &Arc<crate::cluster::ClusterConnection>,
    call: &args::Call<'_>,
) -> Option<Outcome> {
    match (call.op, call.params) {
        ("start", []) => {
            c.start();
            Some(Ok(Json::Null))
        }
        ("stop", []) => {
            c.stop_flushed().await;
            Some(Ok(Json::Null))
        }
        ("getBridgeMetrics", [node]) => Some(Ok(node
            .as_str()
            .and_then(|n| c.bridge_metrics(n))
            .map_or(Json::Null, |(p, a)| metrics_map(p, a)))),
        _ => None,
    }
}

/// `BridgeControl`'s operations: `start`, and `stop`, which waits for the
/// bridge to stop (`flushExecutor`).
async fn invoke_bridge(b: &Arc<crate::bridge::Bridge>, call: &args::Call<'_>) -> Option<Outcome> {
    if !call.params.is_empty() {
        return None;
    }
    Some(match call.op {
        "start" => b.start().map(|()| Json::Null).map_err(|e| e.message),
        "stop" => b.stop().await.map(|()| Json::Null).map_err(|e| e.message),
        _ => return None,
    })
}

/// `BrokerConnectionControl`'s attributes.
fn broker_connection_attribute(
    c: &dyn crate::broker_connection::BrokerConnection,
    attr: &str,
) -> Option<Json> {
    Some(match attr {
        "Connected" => Json::from(c.is_connected()),
        "Name" => Json::from(c.name()),
        "Uri" => Json::from(c.uri()),
        "User" => Json::from(c.user()),
        "Protocol" => Json::from(c.protocol()),
        "RetryInterval" => Json::from(c.retry_interval()),
        "ReconnectAttempts" => Json::from(c.reconnect_attempts()),
        "Started" => Json::from(c.is_started()),
        _ => return None,
    })
}

/// `BrokerConnectionControl`'s operations: `start` and `stop`.
fn invoke_broker_connection(
    c: &dyn crate::broker_connection::BrokerConnection,
    call: &args::Call<'_>,
) -> Option<Outcome> {
    if !call.params.is_empty() {
        return None;
    }
    match call.op {
        "start" => c.start(),
        "stop" => c.stop(),
        _ => return None,
    }
    Some(Ok(Json::Null))
}

fn divert_attribute(broker: &Broker, d: &crate::postoffice::Divert, name: &str) -> Option<Json> {
    use crate::postoffice::DivertRoutingType as T;
    Some(match name {
        "UniqueName" | "Name" => Json::from(&*d.name),
        // `isRetroactiveResource` of the divert's unique name.
        "RetroactiveResource" => Json::from(crate::retroactive::is_retroactive_resource(
            &queue::internal_prefix(broker),
            &d.name,
        )),
        "Address" => Json::from(&*d.address),
        "ForwardingAddress" => Json::from(d.forwarding.join(",")),
        "RoutingName" => Json::from(&*d.routing_name),
        "Exclusive" => Json::from(d.exclusive),
        "Filter" => Json::from(d.filter.as_ref().map(|f| f.text().to_owned())),
        "RoutingType" => Json::from(match d.routing_type {
            T::Multicast => "MULTICAST",
            T::Anycast => "ANYCAST",
            T::Strip => "STRIP",
            T::Pass => "PASS",
        }),
        "TransformerClassName" => Json::from(
            d.deployment
                .transformer
                .as_ref()
                .map(|(class, _)| class.clone()),
        ),
        _ => return None,
    })
}

/// `ConnectionRouterControl`'s attributes.
fn router_attribute(r: &crate::routing::ConnectionRouter, attr: &str) -> Option<Json> {
    Some(match attr {
        "LocalTargetFilter" => Json::from(r.local_target_filter()),
        "TargetKeyFilter" => Json::from(r.resolver().key_filter()),
        _ => return None,
    })
}

/// `ConnectionRouterControl`'s operations. `getTarget`'s `CompositeData`
/// only the Jolokia layer carries, as `browse`'s.
async fn invoke_router(
    r: &crate::routing::ConnectionRouter,
    call: &args::Call<'_>,
) -> Option<Outcome> {
    use args::Ty::S;
    if let Some(a) = call.is("getTargetAsJSON", &[S]) {
        return Some(match a.s(0) {
            Some(key) => Ok(r.target_json(&key).await),
            None => Err("java.lang.NullPointerException".to_owned()),
        });
    }
    if let Some(a) = call.is("setLocalTargetFilter", &[S]) {
        return Some(
            r.set_local_target_filter(a.s(0).as_deref())
                .map(|()| Json::Null),
        );
    }
    if let Some(a) = call.is("setTargetKeyFilter", &[S]) {
        return Some(
            r.resolver()
                .set_key_filter(a.s(0).as_deref())
                .map(|()| Json::Null),
        );
    }
    None
}

/// `ConnectionRouterControl.getTarget`, for the Jolokia layer: the target
/// as its `CompositeData` reads, or null.
pub async fn router_target(broker: &Broker, router: &str, key: Option<&str>) -> Outcome {
    let r = broker.routers().get(router).ok_or_else(|| {
        format!("AMQ229067: Cannot find resource with name connectionrouter.{router}")
    })?;
    match key {
        Some(key) => Ok(r.target_composite(key).await),
        None => Err("java.lang.NullPointerException".to_owned()),
    }
}

#[cfg(test)]
mod hardening_tests {
    use super::*;
    use crate::postoffice::SelectorFilters;
    use crate::{Acceptor, BrokerConfig};

    #[tokio::test]
    async fn acceptor_passwords_are_redacted_and_defaults_updated() {
        assert_eq!(VERSION, "2.58.0");
        let pattern = ManagementConfig::default().view_permission.unwrap();
        assert!(pattern.is_match("canInvoke"));
        assert!(pattern.is_match("canInvokeSomething"));
        assert!(pattern.is_match("getVersion"));
        assert!(!pattern.is_match("sendMessage"));

        assert_eq!(redact_param("keyStorePassword", "secret1"), "****");
        assert_eq!(redact_param("TRUSTSTORE_PASSWORD", "secret2"), "****");
        assert_eq!(redact_param("customPasswordParam", "secret3"), "****");
        assert_eq!(redact_param("host", "0.0.0.0"), "0.0.0.0");

        let file = saranga_config::BrokerConfig::parse(
            r#"<configuration xmlns="urn:activemq"><core xmlns="urn:activemq:core">
                 <persistence-enabled>false</persistence-enabled>
                 <acceptors>
                   <acceptor name="tls">tcp://127.0.0.1:0?sslEnabled=true;keyStorePassword=s1;trustStorePassword=s2;host=127.0.0.1</acceptor>
                 </acceptors>
               </core></configuration>"#,
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let config =
            BrokerConfig::from_file_config(&file, Arc::new(SelectorFilters), dir.path()).unwrap();
        let broker = Broker::start(config).await.unwrap();

        let mut acceptor = Acceptor {
            name: "tls".to_owned(),
            ..Acceptor::default()
        };
        acceptor
            .params
            .insert("keyStorePassword".to_owned(), "s1".to_owned());
        acceptor
            .params
            .insert("TRUSTSTORE_PASSWORD".to_owned(), "s2".to_owned());
        acceptor
            .params
            .insert("host".to_owned(), "127.0.0.1".to_owned());
        broker
            .add_acceptor("tls", "127.0.0.1:0", acceptor)
            .await
            .unwrap();

        let params = acceptor_attribute(&broker, "tls", "Parameters").unwrap();
        assert_eq!(
            params.get("keyStorePassword").and_then(Json::as_str),
            Some("****")
        );
        assert_eq!(
            params.get("TRUSTSTORE_PASSWORD").and_then(Json::as_str),
            Some("****")
        );
        assert_eq!(params.get("host").and_then(Json::as_str), Some("127.0.0.1"));

        let acceptors = server::attribute(broker.management(), &broker, "Acceptors")
            .await
            .unwrap()
            .unwrap();
        let Json::Array(arr) = acceptors else {
            panic!("expected Acceptors array");
        };
        assert_eq!(arr.len(), 1);
        let p = arr[0].get("params").unwrap();
        assert_eq!(
            p.get("keyStorePassword").and_then(Json::as_str),
            Some("****")
        );
        assert_eq!(
            p.get("trustStorePassword").and_then(Json::as_str),
            Some("****")
        );
        assert_eq!(p.get("host").and_then(Json::as_str), Some("127.0.0.1"));

        let as_json = server::attribute(broker.management(), &broker, "AcceptorsAsJSON")
            .await
            .unwrap()
            .unwrap();
        let parsed = Json::parse(as_json.as_str().unwrap()).unwrap();
        let Json::Array(arr) = parsed else {
            panic!("expected AcceptorsAsJSON array");
        };
        let p = arr[0].get("params").unwrap();
        assert_eq!(
            p.get("keyStorePassword").and_then(Json::as_str),
            Some("****")
        );
        assert_eq!(
            p.get("trustStorePassword").and_then(Json::as_str),
            Some("****")
        );
        assert_eq!(p.get("host").and_then(Json::as_str), Some("127.0.0.1"));

        broker.stop().unwrap();
    }
}
