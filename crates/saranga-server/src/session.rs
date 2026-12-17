//! The protocol-neutral server session (`ServerSessionImpl`): sends,
//! consumers, acknowledgement, queue management and local and XA
//! transactions. Every protocol drives one of these per client session;
//! what goes back on the wire is the protocol's business.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use saranga_buffer::SimpleString;
use saranga_config::CheckType;
use saranga_core_protocol::ErrorType;
use saranga_core_protocol::packets::xa::Xid;
use saranga_message::CoreMessage;
use saranga_security::{Authenticated, ConnectionInfo, SecurityAuth};

use crate::large::LargeBody;
use crate::message::{MessageRef, NativeMessage, ServerMessage, routing_type};
use crate::notifications::{NotificationType, hdr, string};
use crate::postoffice::{
    BindingQueryResult, Creator, QueueQueryResult, QueueSpec, RoutingTypes, queue_name_of,
};
use crate::queue::{
    AckResult, ConsumerId, ConsumerMetrics, ConsumerRegistration, DeliverySink, Queue,
};
use crate::registry::{ConsumerEntry, SessionEntry};
use crate::storage::{Pending, Storage};
use crate::transaction::{self, Outcome, Transaction, TxError, TxRef, TxState, XaError, xa_code};
use crate::{Broker, BrokerError, Name, Result, RoutingType};

/// What a connection is carried over, as management shows it.
pub struct Transport {
    /// `getProtocolName`: `CORE`, `AMQP`, `STOMP`, `MQTT`, `OPENWIRE`.
    pub protocol: &'static str,
    /// The class Artemis implements the connection with
    /// (`connection.getClass().getSimpleName()`).
    pub implementation: &'static str,
    /// `getRemoteAddress`: `127.0.0.1:51234`.
    pub remote_address: String,
    /// `getTransportLocalAddress`: `127.0.0.1:61616`, `[::1]:61616`.
    pub local_address: String,
    /// `isSupportsFlowControl`: the client can be held back by credits.
    /// Sends from one that cannot fail the connection while the disk is
    /// full.
    pub flow_control: bool,
}

impl Transport {
    /// A connection over a socket, its addresses as Netty's
    /// `SocketAddressUtil` prints them.
    pub fn socket(
        protocol: &'static str,
        implementation: &'static str,
        peer: Option<std::net::SocketAddr>,
        local: Option<std::net::SocketAddr>,
    ) -> Self {
        let text = |a: Option<std::net::SocketAddr>, enclose: bool| {
            a.map(|a| {
                let java = crate::core_protocol::java_socket_address(a);
                let bare = java.trim_start_matches('/');
                match a {
                    // IPV6Util.encloseHost
                    std::net::SocketAddr::V6(v6) if enclose => {
                        let host = &bare[..bare.len() - v6.port().to_string().len() - 1];
                        format!("[{host}]:{}", v6.port())
                    }
                    _ => bare.to_owned(),
                }
            })
            .unwrap_or_default()
        };
        Self {
            protocol,
            implementation,
            remote_address: text(peer, false),
            local_address: text(local, true),
            // STOMP's and MQTT's connections keep AbstractRemotingConnection's
            // false; Core, AMQP and OpenWire override it.
            flow_control: !matches!(protocol, "STOMP" | "MQTT"),
        }
    }

    /// A connection inside the broker.
    pub fn internal(name: &str) -> Self {
        Self {
            protocol: "CORE",
            implementation: "RemotingConnectionImpl",
            remote_address: name.to_owned(),
            local_address: name.to_owned(),
            flow_control: true,
        }
    }

    /// The connection of management's own sends
    /// (`ManagementRemotingConnection`), which has no flow control.
    pub fn management() -> Self {
        Self {
            flow_control: false,
            ..Self::internal("management")
        }
    }
}

/// What every protocol's connection shares with its sessions
/// (`RemotingConnection` as the server session sees it).
pub struct ClientConnection {
    /// `getID`: eight hex digits, as Netty's `ChannelId.asShortText`.
    id: String,
    transport: Transport,
    created: i64,
    client_id: Mutex<Option<String>>,
    /// Temporary queues, deleted when the connection goes away.
    temp_queues: Mutex<Vec<Name>>,
    /// What the security store knows of this connection.
    security_info: std::sync::RwLock<Arc<ConnectionInfo>>,
    /// The subject its sessions authenticated as (`getSubject`), for the
    /// audit log.
    subject: Mutex<Option<Arc<saranga_security::jaas::Subject>>>,
    /// The acceptor's address prefixes.
    prefixes: Vec<(String, RoutingType)>,
    /// The name of the acceptor the connection came in on.
    acceptor: Option<String>,
    /// The run of that acceptor: once stopped, the connection is not to
    /// stay.
    acceptor_run: Option<crate::AcceptorRun>,
    /// The acceptor's `router` parameter (`Connection.getRouter`): the
    /// connection router that routes the connection.
    router: Option<String>,
    sessions: Mutex<Vec<Arc<SessionEntry>>>,
    /// Management closed the connection (`fail`).
    failed: AtomicBool,
    fail_notify: tokio::sync::Notify,
    /// The exception the broker failed the connection with
    /// (`fail(ActiveMQException)`), when the broker did.
    cause: Mutex<Option<BrokerError>>,
    /// The slow-consumer policy killed the connection.
    killed: AtomicBool,
    /// The broker is stopping (`RemotingServiceImpl.freeze`).
    disconnecting: AtomicBool,
}

impl ClientConnection {
    pub fn new(
        transport: Transport,
        security_info: Arc<ConnectionInfo>,
        prefixes: Vec<(String, RoutingType)>,
    ) -> Self {
        let id = uuid::Uuid::new_v4().as_bytes()[..4]
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect::<String>();
        // The audit log names the connection a login was on.
        let security_info = Arc::new(ConnectionInfo {
            connection_id: Some(id.clone()),
            ..(*security_info).clone()
        });
        Self {
            id,
            transport,
            created: crate::message::now_millis(),
            client_id: Mutex::default(),
            temp_queues: Mutex::default(),
            security_info: std::sync::RwLock::new(security_info),
            subject: Mutex::default(),
            prefixes,
            acceptor: None,
            acceptor_run: None,
            router: None,
            sessions: Mutex::default(),
            failed: AtomicBool::new(false),
            cause: Mutex::default(),
            killed: AtomicBool::new(false),
            disconnecting: AtomicBool::new(false),
            fail_notify: tokio::sync::Notify::new(),
        }
    }

    /// Names the acceptor the connection came in on, and the connection
    /// router its `router` parameter names.
    pub fn with_acceptor(mut self, acceptor: &crate::Acceptor) -> Self {
        let name = &acceptor.name;
        self.acceptor = (!name.is_empty()).then(|| name.to_owned());
        self.acceptor_run = Some(acceptor.run.clone());
        self.router = acceptor.params.get("router").cloned();
        self
    }

    /// Whether the acceptor run the connection came in through has been
    /// stopped.
    pub fn acceptor_stopped(&self) -> bool {
        self.acceptor_run
            .as_ref()
            .is_some_and(crate::AcceptorRun::is_stopped)
    }

    /// Whether the connection came in through acceptor run `run`.
    pub fn came_through(&self, run: &crate::AcceptorRun) -> bool {
        self.acceptor_run.as_ref().is_some_and(|r| r.is(run))
    }

    /// The connection router of the acceptor the connection came in on
    /// (`Connection.getRouter`).
    pub fn router(&self) -> Option<&str> {
        self.router.as_deref()
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    /// The name of the acceptor the connection came in on, if any.
    pub fn acceptor(&self) -> Option<&str> {
        self.acceptor.as_deref()
    }

    pub fn protocol(&self) -> &'static str {
        self.transport.protocol
    }

    pub fn implementation(&self) -> &'static str {
        self.transport.implementation
    }

    pub fn local_address(&self) -> &str {
        &self.transport.local_address
    }

    /// `getCreationTime`, in milliseconds since the epoch.
    pub fn created(&self) -> i64 {
        self.created
    }

    /// The sessions open on the connection (`getSessions(connectionID)`).
    pub fn sessions(&self) -> Vec<Arc<SessionEntry>> {
        self.sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    fn add_session(&self, session: Arc<SessionEntry>) {
        self.sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(session);
    }

    fn remove_session(&self, session: &Arc<SessionEntry>) {
        self.sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|s| !Arc::ptr_eq(s, session));
    }

    /// `RemotingConnection.fail`, from management: the protocol closes the
    /// connection as if the client had gone.
    pub fn fail(&self) {
        self.failed.store(true, Ordering::SeqCst);
        self.fail_notify.notify_waiters();
    }

    /// `RemotingConnection.fail(e)` from the broker: the connection fails
    /// as [`fail`](Self::fail) does, its protocol telling the client `e`
    /// where it can. The first cause stays.
    pub fn fail_with(&self, e: BrokerError) {
        self.cause
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get_or_insert(e);
        self.fail();
    }

    /// What the broker failed the connection with, if it did.
    pub fn cause(&self) -> Option<BrokerError> {
        self.cause.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// `isSupportsFlowControl`.
    pub fn supports_flow_control(&self) -> bool {
        self.transport.flow_control
    }

    /// The slow-consumer policy's `KILL`: the client is told, where its
    /// protocol can tell it (`killMessage`), and the connection fails.
    pub fn kill(&self) {
        self.killed.store(true, Ordering::SeqCst);
        self.fail();
    }

    /// `RemotingConnection.disconnect`, as the broker stops: the client is
    /// told, where its protocol can tell it, and the connection fails.
    pub fn disconnect(&self) {
        self.disconnecting.store(true, Ordering::SeqCst);
        self.fail();
    }

    pub fn is_disconnecting(&self) -> bool {
        self.disconnecting.load(Ordering::SeqCst)
    }

    pub fn is_killed(&self) -> bool {
        self.killed.load(Ordering::SeqCst)
    }

    pub fn is_failed(&self) -> bool {
        self.failed.load(Ordering::SeqCst)
    }

    /// Completes once management has failed the connection; the protocol's
    /// read loop waits on it with the socket.
    pub async fn failed(&self) {
        loop {
            let notified = self.fail_notify.notified();
            if self.is_failed() {
                return;
            }
            notified.await;
        }
    }

    pub fn client_id(&self) -> Option<String> {
        self.client_id
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn set_client_id(&self, client_id: Option<String>) {
        *self.client_id.lock().unwrap_or_else(|e| e.into_inner()) = client_id;
    }

    pub fn add_temp_queue(&self, name: Name) {
        self.temp_queues
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(name);
    }

    pub fn remove_temp_queue(&self, name: &str) {
        self.temp_queues
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|q| &**q != name);
    }

    pub fn remote_address(&self) -> &str {
        &self.transport.remote_address
    }

    pub fn security_info(&self) -> Arc<ConnectionInfo> {
        self.security_info
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// The principals of the identity an AMQP SASL mechanism established,
    /// which the login modules of later logins on this connection see
    /// (`ActiveMQProtonRemotingConnection.getSubject`).
    pub fn set_sasl_principals(&self, principals: Vec<saranga_security::Principal>) {
        let mut info = self
            .security_info
            .write()
            .unwrap_or_else(|e| e.into_inner());
        *info = Arc::new(ConnectionInfo {
            sasl_principals: Some(principals.into()),
            ..(**info).clone()
        });
    }

    /// `setSubject`: the subject a session of this connection logged in as.
    pub fn set_subject(&self, subject: Option<Arc<saranga_security::jaas::Subject>>) {
        if subject.is_some() {
            *self.subject.lock().unwrap_or_else(|e| e.into_inner()) = subject;
        }
    }

    pub fn subject(&self) -> Option<Arc<saranga_security::jaas::Subject>> {
        self.subject
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn prefixes(&self) -> &[(String, RoutingType)] {
        &self.prefixes
    }

    /// `PrefixUtil.getAddressAndRoutingTypes` over the acceptor's prefixes:
    /// the name without the first prefix it starts with, and that prefix's
    /// routing type.
    pub fn strip_prefix<'a>(&self, name: &'a str) -> (&'a str, Option<RoutingType>) {
        for (prefix, t) in &self.prefixes {
            if let Some(rest) = name.strip_prefix(prefix.as_str()) {
                return (rest, Some(*t));
            }
        }
        (name, None)
    }

    /// The connection is gone: removes its temporary queues
    /// (`TempResourceCleanerUpper`). Its sessions must be closed first.
    pub fn remove_temp_queues(&self, broker: &Broker) {
        let temp = std::mem::take(&mut *self.temp_queues.lock().unwrap_or_else(|e| e.into_inner()));
        let post_office = broker.post_office();
        for name in temp {
            // `TempQueueCleanerUpper`: the queue's address goes with it
            // (`forceAutoDeleteAddress`) when it is temporary or gone,
            // whatever `auto-delete-addresses` says; then an address of
            // the resource's name, if temporary.
            if let Some(q) = post_office.queue(&name)
                && q.config().temporary
            {
                let force = post_office
                    .address_info(&q.config().address)
                    .is_none_or(|a| a.temporary);
                let _ = post_office.delete_queue(&name, false, force);
            }
            if post_office.address_info(&name).is_some_and(|a| a.temporary) {
                post_office.remove_address(&name);
            }
        }
    }
}

/// How a session is opened (`ActiveMQServer.createSession`).
pub struct SessionOptions {
    pub name: String,
    pub username: Option<String>,
    pub password: Option<String>,
    pub xa: bool,
    pub auto_commit_sends: bool,
    pub auto_commit_acks: bool,
    pub pre_acknowledge: bool,
    pub default_address: Option<String>,
}

/// An acknowledged delivery that stays with its consumer, as delivered,
/// when its transaction rolls back (`ProtonTransactionRefsOperation`): the
/// consumer may be on another session than the transaction's.
#[derive(Clone)]
pub struct Kept {
    consumer: ConsumerId,
    queue: i64,
    message_id: i64,
}

struct ServerConsumer {
    id: ConsumerId,
    queue: Queue,
    browse_only: bool,
    metrics: Arc<ConsumerMetrics>,
    filter: Option<String>,
}

/// Takes the acknowledgements `keep` names out of `tx`, so that its
/// rollback leaves them with their consumers.
fn take_kept(tx: &TxRef, keep: &[Kept]) -> Vec<(ConsumerId, Queue, MessageRef)> {
    if keep.is_empty() {
        return Vec::new();
    }
    let mut t = transaction::lock(tx);
    let mut kept = Vec::new();
    let mut i = 0;
    while i < t.acks.len() {
        let (q, r) = &t.acks[i];
        let owner = keep
            .iter()
            .find(|k| k.message_id == r.message_id() && k.queue == q.id())
            .map(|k| k.consumer);
        match owner {
            Some(id) => {
                let (q, r) = t.acks.remove(i);
                kept.push((id, q, r));
            }
            None => i += 1,
        }
    }
    kept
}

/// Gives kept acknowledgements back to their consumers as delivered,
/// counted once more. Each goes to the front of its consumer's deliveries,
/// so they are given back last first, as OpenWire's `returnReferences`
/// gives them, to keep the order they were delivered in.
fn back_to_delivering(kept: Vec<(ConsumerId, Queue, MessageRef)>) {
    for (id, q, mut r) in kept.into_iter().rev() {
        r.delivery_count += 1;
        q.back_to_delivering(id, r);
    }
}

/// `b` after `a`, taking `b` whole when `a` is empty (no allocation).
fn append<T>(a: &mut Vec<T>, b: Vec<T>) {
    if a.is_empty() {
        *a = b;
    } else {
        a.extend(b);
    }
}

/// Decrements a session's in-flight completion count once its deferred
/// queue updates have run (or the completion is dropped).
struct PendingWrite(Arc<std::sync::atomic::AtomicUsize>);

impl Drop for PendingWrite {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

/// The journal writes a request lined up, and the queue updates that must
/// wait for them (`OperationContext`).
#[derive(Default)]
pub struct Completion {
    waits: Vec<Pending>,
    /// Queue updates that must follow the journal writes
    /// (`afterCompleteOperations`): routed references, committed outcomes.
    actions: Vec<Box<dyn FnOnce() + Send>>,
    /// What undoes the work those updates would finish, should a write
    /// fail: the updates are dropped, and these run instead.
    on_failure: Vec<Box<dyn FnOnce() + Send>>,
    /// What `sync` mirrors' peers complete once they have what the queue
    /// updates sent them (`replicationLineUp`), waited for after those.
    replicated: Vec<Replicated>,
    pending: Vec<PendingWrite>,
}

/// Mirror waits a request lines up, some of them as its queue updates are
/// made.
pub type Replicated = Arc<Mutex<Vec<Pending>>>;

impl Completion {
    pub fn is_empty(&self) -> bool {
        self.waits.is_empty()
            && self.actions.is_empty()
            && self
                .replicated
                .iter()
                .all(|r| lock_replicated(r).is_empty())
    }

    /// Adds a journal write to wait for.
    pub fn push(&mut self, wait: Pending) {
        self.waits.push(wait);
    }

    /// With no journal write to wait for and no earlier completion on the
    /// same session still in flight, makes the queue updates now, as
    /// `OperationContext.executeOnCompletion` runs a task at once when no
    /// store is pending. What is left (the mirrors' waits) is still to be
    /// waited for.
    pub fn apply_if_written(&mut self) {
        if self.waits.is_empty()
            && self
                .pending
                .iter()
                .all(|p| p.0.load(std::sync::atomic::Ordering::Acquire) <= 1)
        {
            for action in std::mem::take(&mut self.actions) {
                action();
            }
            self.on_failure.clear();
            self.pending.clear();
        }
    }

    /// Adds another request's writes and updates to these.
    pub fn merge(&mut self, other: Completion) {
        append(&mut self.waits, other.waits);
        append(&mut self.actions, other.actions);
        append(&mut self.on_failure, other.on_failure);
        append(&mut self.replicated, other.replicated);
        append(&mut self.pending, other.pending);
    }

    /// Waits for the journal writes, then makes the queue updates; after a
    /// failed write, the error and no updates (`OperationContext.onError`).
    pub async fn wait(self) -> std::result::Result<(), saranga_journal::JournalError> {
        let mut failure = None;
        for w in self.waits {
            if let Err(e) = w.wait().await {
                failure.get_or_insert(e);
            }
        }
        match failure {
            Some(e) => {
                for undo in self.on_failure {
                    undo();
                }
                Err(e)
            }
            None => {
                for action in self.actions {
                    action();
                }
                drop(self.pending);
                for r in self.replicated {
                    let waits = std::mem::take(&mut *lock_replicated(&r));
                    for w in waits {
                        // A peer that never answers keeps the client
                        // waiting, as Artemis does; one gone is no error.
                        let _ = w.wait().await;
                    }
                }
                Ok(())
            }
        }
    }
}

fn lock_replicated(r: &Replicated) -> std::sync::MutexGuard<'_, Vec<Pending>> {
    r.lock().unwrap_or_else(|e| e.into_inner())
}

/// Polls `f` once: its output if it is ready, `None` if it is not (it can
/// still be awaited).
pub async fn poll_once<F: Future>(f: std::pin::Pin<&mut F>) -> Option<F::Output> {
    let mut f = f;
    std::future::poll_fn(|cx| {
        std::task::Poll::Ready(match f.as_mut().poll(cx) {
            std::task::Poll::Ready(v) => Some(v),
            std::task::Poll::Pending => None,
        })
    })
    .await
}

/// An acknowledgement on its way to its queue
/// ([`ServerSession::acknowledge_then`]).
pub struct AckPending {
    consumer_id: i64,
    message_id: i64,
    queue: Queue,
}

impl AckPending {
    /// The rest of the acknowledgement when its session has gone: the
    /// references are acknowledged in storage, or go back.
    pub fn finish_alone(self, result: AckResult) {
        match result {
            Ok(mut refs) => {
                for r in &mut refs {
                    if let Err(e) = self.queue.store_ack(r) {
                        tracing::warn!("acknowledging message {}: {e}", self.message_id);
                    }
                    let _ = self.queue.post_acknowledge(r);
                }
            }
            Err(failed) => self.queue.reinsert(failed.refs),
        }
    }
}

pub struct ServerSession {
    broker: Arc<Broker>,
    conn: Arc<ClientConnection>,
    name: String,
    /// Who the session acts as, for permission checks.
    auth: SecurityAuth,
    /// The user the security manager validated (`getValidatedUser`).
    validated_user: Option<String>,
    /// XA sessions work in the transaction of the last `xaStart`, or in
    /// none.
    xa: bool,
    auto_commit_sends: bool,
    auto_commit_acks: bool,
    pre_acknowledge: bool,
    default_address: Option<Name>,
    started: bool,
    closed: bool,
    consumers: BTreeMap<i64, ServerConsumer>,
    /// The current transaction: always one for a local session.
    tx: Option<TxRef>,
    /// An XA branch ended but not yet prepared, committed or rolled back
    /// (`pendingTX`), rolled back if the client fails.
    pending_tx: Option<TxRef>,
    timeout_seconds: i32,
    /// Journal writes lined up by the request being handled.
    ops: Vec<Pending>,
    /// Queue updates to make once those writes are done.
    actions: Vec<Box<dyn FnOnce() + Send>>,
    /// What undoes them if a write fails (`OperationContext.onError`).
    failed: Vec<Box<dyn FnOnce() + Send>>,
    /// Completions from this session whose journal writes or deferred
    /// queue updates have not yet finished.
    pending_writes: Arc<std::sync::atomic::AtomicUsize>,
    /// Permission checks are off (a send the broker makes).
    unchecked: bool,
    /// Sending a management reply (`doSend`): the session's own send
    /// permission applies, but nothing is auto-created and it is not the
    /// session's send for plugins, metrics or the audit log.
    replying: bool,
    /// Routing a message the broker took from elsewhere
    /// ([`ServerSession::route_direct`]): no auto-creation permission or
    /// validated-user checks either.
    direct: bool,
    /// A broker connection's session (`createInternalSession`): nothing it
    /// does is checked.
    internal: bool,
    /// What management sees of the session.
    entry: Arc<SessionEntry>,
    /// The producer the next sends are counted against.
    sender: Option<Arc<str>>,
    /// The address of the last message sent and its name, which the next one
    /// to the same address takes without converting it again.
    last_address: Option<(SimpleString, Name)>,
    /// How its routes are mirrored: by a mirror target, as from its peer.
    mirroring: crate::mirror::Mirroring,
    /// The `sync` mirror waits the request so far lined up.
    replicated: Replicated,
    /// Its grants waiting for an address to have room
    /// (`blockedRunnables`), cancelled when it closes.
    blocked: Arc<crate::paging::BlockedRunnables>,
}

/// What [`ServerSession::send_message`] sends besides the message.
enum Outgoing {
    /// A Core message, with the body of a large one.
    Core(Option<Arc<LargeBody>>),
    /// A native message, its view before the send changed it, the routing
    /// type the protocol chose for it, and a large message's file.
    Native(
        Arc<dyn NativeMessage>,
        CoreMessage,
        Option<RoutingType>,
        Option<Arc<LargeBody>>,
    ),
}

impl ServerSession {
    /// The session is on management's own connection
    /// (`ManagementRemotingConnection`): without a user name and password,
    /// it is authorized as the subject it authenticated as.
    pub(crate) fn on_management_connection(&mut self) {
        self.auth.management = true;
        self.entry.set_auth(self.auth.clone());
    }

    pub fn new(
        broker: Arc<Broker>,
        conn: Arc<ClientConnection>,
        options: SessionOptions,
        authenticated: Authenticated,
    ) -> Self {
        // The connection is who its sessions authenticated as.
        conn.set_subject(authenticated.subject.clone());
        if crate::audit::base_enabled() {
            let subject = conn.subject();
            crate::audit::session_created(
                &broker,
                crate::audit::Who {
                    subject: subject.as_deref(),
                    remote: Some(conn.remote_address()),
                },
                &options.name,
                options.username.as_deref(),
                &conn,
                options.auto_commit_sends,
                options.auto_commit_acks,
                options.pre_acknowledge,
                options.xa,
                options.default_address.as_deref(),
            );
        }
        let tx =
            (!options.xa).then(|| Transaction::new_ref(broker.post_office().ids().next(), None));
        let security_info = conn.security_info();
        let entry = Arc::new(SessionEntry::new(
            options.name.clone(),
            options.username.clone(),
            authenticated.validated_user.clone(),
            &conn,
            options.default_address.clone(),
        ));
        entry.set_auth(SecurityAuth {
            username: options.username.clone(),
            password: options.password.clone(),
            connection: security_info.clone(),
            subject: authenticated.subject.clone(),
            management: false,
            credential: Default::default(),
        });
        conn.add_session(entry.clone());
        broker.registry().session_created();
        session_notification(&broker, &conn, &entry, NotificationType::SessionCreated);
        broker
            .post_office()
            .plugins()
            .each(|p| p.after_create_session(&entry));
        Self {
            broker,
            conn,
            entry,
            sender: None,
            last_address: None,
            blocked: Arc::default(),
            name: options.name,
            auth: SecurityAuth {
                username: options.username,
                password: options.password,
                connection: security_info,
                subject: authenticated.subject,
                management: false,
                credential: Default::default(),
            },
            validated_user: authenticated.validated_user,
            xa: options.xa,
            auto_commit_sends: options.auto_commit_sends,
            auto_commit_acks: options.auto_commit_acks,
            pre_acknowledge: options.pre_acknowledge,
            default_address: options.default_address.map(Into::into),
            started: false,
            closed: false,
            consumers: BTreeMap::new(),
            tx,
            pending_tx: None,
            timeout_seconds: -1,
            ops: Vec::new(),
            actions: Vec::new(),
            failed: Vec::new(),
            pending_writes: Arc::default(),
            unchecked: false,
            replying: false,
            direct: false,
            internal: false,
            mirroring: crate::mirror::Mirroring::Enabled,
            replicated: Replicated::default(),
        }
    }

    /// A session through which the broker routes messages it took from
    /// elsewhere (`PostOfficeImpl.route(message, direct)`, as a federated
    /// consumer does): no client, so it is neither listed nor told of, and
    /// its sends ([`ServerSession::route_direct`]) are not checked.
    pub fn internal(broker: Arc<Broker>, name: &str) -> Self {
        let info = Arc::new(saranga_security::ConnectionInfo {
            remote_address: name.to_owned(),
            certificates: None,
            security_domain: None,
            connection_id: None,
            sasl_principals: None,
            sni_host: None,
        });
        let conn = Arc::new(ClientConnection::new(
            Transport::internal(name),
            info.clone(),
            Vec::new(),
        ));
        let entry = Arc::new(SessionEntry::new(name.to_owned(), None, None, &conn, None));
        let tx = Transaction::new_ref(broker.post_office().ids().next(), None);
        Self {
            broker,
            conn,
            entry,
            sender: None,
            last_address: None,
            blocked: Arc::default(),
            name: name.to_owned(),
            auth: SecurityAuth {
                username: None,
                password: None,
                connection: info,
                subject: None,
                management: false,
                credential: Default::default(),
            },
            validated_user: None,
            xa: false,
            auto_commit_sends: true,
            auto_commit_acks: true,
            pre_acknowledge: false,
            default_address: None,
            started: false,
            closed: true,
            consumers: BTreeMap::new(),
            tx: Some(tx),
            pending_tx: None,
            timeout_seconds: -1,
            ops: Vec::new(),
            actions: Vec::new(),
            failed: Vec::new(),
            pending_writes: Arc::default(),
            unchecked: false,
            replying: false,
            direct: false,
            internal: false,
            mirroring: crate::mirror::Mirroring::Enabled,
            replicated: Replicated::default(),
        }
    }

    /// `PostOfficeImpl.route(message, true)` for an internal session: the
    /// message, with the ID it has (and its large body, if any), is routed
    /// with duplicate detection, paged and journaled as a send is, without
    /// permission checks or send hooks.
    pub async fn route_direct(
        &mut self,
        message: CoreMessage,
        large: Option<Arc<LargeBody>>,
    ) -> Result<()> {
        self.unchecked = true;
        self.direct = true;
        let r = self
            .send_message(message, Outgoing::Core(large), None)
            .await;
        self.unchecked = false;
        self.direct = false;
        r
    }

    /// `AMQPMirrorControllerTarget.sendMessage`: a message the peer `origin`
    /// mirrored, kept as it came (its ID there as `x-opt-amq-mr-id`, its
    /// broker as `x-opt-amq-bkr-id`), routed to `address` without
    /// auto-creation, diverts or remote bindings (or to `target_queues`
    /// only), in a transaction of its own (`MirrorTransaction`) with its
    /// duplicate ID `duplicate` added to the mirror's cache. Returns false
    /// for one the cache already has (not routed again).
    #[allow(clippy::too_many_arguments)] // the parts of a mirrored message
    pub fn send_mirrored(
        &mut self,
        native: Arc<dyn NativeMessage>,
        body: Option<Arc<LargeBody>>,
        address: Option<&str>,
        target_queues: Option<&[String]>,
        origin: crate::mirror::Origin,
        cache: &crate::duplicate::CacheRef,
        duplicate: Vec<u8>,
    ) -> Result<bool> {
        let po = self.broker.post_office().clone();
        if crate::duplicate::lock(cache).contains(&duplicate) {
            return Ok(false);
        }
        let view = native.view();
        let mut message = view.clone();
        if message.message_id == 0 {
            message.message_id = po.ids().next();
        }
        if let Some(a) = address
            && message.address.as_ref().is_none_or(|m| !m.eq_str(a))
        {
            message.address = Some(SimpleString::from(a));
        }
        let Some(address) = message.address.as_ref().map(|a| a.to_string_lossy()) else {
            return Err(BrokerError::no_address());
        };
        let settings = po.settings(crate::postoffice::split_fqqn(&address).0);
        crate::message::apply_expiry_delay_now(&mut message, &settings);
        let scheduled_time = crate::message::scheduled_delivery_time(&message);
        let n = native.updated(&view, &message);
        let mut r = MessageRef::new(match body {
            Some(b) => ServerMessage::new_native_large(n, b),
            None => ServerMessage::new_native(n),
        });
        r.scheduled_time = scheduled_time;
        let tx = self.new_tx(None);
        {
            let record = po.ids().next();
            let mut t = transaction::lock(&tx);
            let c = crate::duplicate::lock(cache);
            c.store_tx(t.id, &duplicate, record).map_err(io_error)?;
            t.persistent |= c.is_persistent();
            t.duplicates.push(crate::duplicate::PendingId {
                cache: cache.clone(),
                id: duplicate,
                record,
            });
        }
        let routed = po.route_mirrored(&r, &address, target_queues)?;
        self.mirroring = crate::mirror::Mirroring::From(origin);
        self.unchecked = true;
        let sent = self
            .page_routed(routed, Some(&tx))
            .and_then(|routed| self.deliver_routed(routed, Some(tx.clone()), None));
        self.mirroring = crate::mirror::Mirroring::Enabled;
        self.unchecked = false;
        if let Err(e) = sent {
            transaction::lock(&tx).mark_rollback_only(&e);
        }
        self.commit_tx(&tx)?;
        Ok(true)
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// Who this session is, for the audit log: its connection's subject
    /// and address.
    pub fn who(&self) -> crate::audit::Who<'_> {
        crate::audit::Who {
            subject: self.auth.subject.as_deref(),
            remote: Some(self.conn.remote_address()),
        }
    }

    fn audit(&self) -> crate::audit::SessionAudit<'_> {
        crate::audit::SessionAudit {
            who: self.who(),
            session: &self.name,
            connection: &self.conn,
            node_id: self.broker.node_id(),
            tx_id: self.tx.as_ref().map_or(-1, |t| transaction::lock(t).id),
            consumers: self.consumers.len(),
        }
    }

    /// What management sees of the session.
    pub fn entry(&self) -> &Arc<SessionEntry> {
        &self.entry
    }

    /// Its grants waiting for an address to have room (`blockedRunnables`).
    pub fn blocked_runnables(&self) -> &Arc<crate::paging::BlockedRunnables> {
        &self.blocked
    }

    /// `addProducer`: a producer the protocol names, to `address` or to
    /// any.
    pub fn add_producer(&self, name: &str, protocol: &str, address: Option<&str>) {
        let id = self.broker.registry().next_producer_id();
        self.entry.add_producer(id, name, protocol, address);
    }

    /// `removeProducer`.
    pub fn remove_producer(&self, name: &str) {
        self.entry.remove_producer(name);
    }

    /// The producer the following sends are counted against
    /// (`send(..., senderName)`).
    pub fn set_sender(&mut self, name: Option<Arc<str>>) {
        self.sender = name;
    }

    pub fn broker(&self) -> &Arc<Broker> {
        &self.broker
    }

    pub fn connection(&self) -> &Arc<ClientConnection> {
        &self.conn
    }

    pub fn validated_user(&self) -> Option<&str> {
        self.validated_user.as_deref()
    }

    pub fn username(&self) -> Option<&str> {
        self.auth.username.as_deref()
    }

    pub fn is_closed(&self) -> bool {
        self.closed
    }

    pub fn is_started(&self) -> bool {
        self.started
    }

    /// Whether sends and acks are committed one by one.
    pub fn auto_commit_sends(&self) -> bool {
        self.auto_commit_sends
    }

    pub fn auto_commit_acks(&self) -> bool {
        self.auto_commit_acks
    }

    /// Runs `f` after the queue updates lined up so far, as they are made
    /// once their journal writes are done; dropped without running if a
    /// write fails.
    pub fn after_completion(&mut self, f: Box<dyn FnOnce() + Send>) {
        self.actions.push(f);
    }

    /// The journal writes and queue updates the requests so far lined up;
    /// the protocol answers its client once they are done.
    pub fn take_completion(&mut self) -> Completion {
        let waits = std::mem::take(&mut self.ops);
        let actions = std::mem::take(&mut self.actions);
        let on_failure = std::mem::take(&mut self.failed);
        let replicated = if actions.is_empty() && lock_replicated(&self.replicated).is_empty() {
            Vec::new()
        } else {
            vec![std::mem::take(&mut self.replicated)]
        };
        let pending = if (!waits.is_empty()
            || self
                .pending_writes
                .load(std::sync::atomic::Ordering::Acquire)
                > 0)
            && (!waits.is_empty() || !actions.is_empty())
        {
            self.pending_writes
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            vec![PendingWrite(self.pending_writes.clone())]
        } else {
            Vec::new()
        };
        Completion {
            waits,
            actions,
            on_failure,
            replicated,
            pending,
        }
    }

    /// Makes this a broker connection's session (`createInternalSession`):
    /// its permissions are not checked.
    pub fn set_internal(&mut self) {
        self.internal = true;
    }

    /// Routing on behalf of this session: its security checks and user.
    pub fn creator(&self) -> Creator<'_> {
        Creator {
            security: (!self.direct && !self.internal)
                .then(|| self.broker.security())
                .flatten()
                .map(|s| (&**s, &self.auth)),
            user: self.validated_user.as_deref(),
        }
    }

    /// A send the broker makes, not the session: a management reply or one
    /// no permission stops.
    fn broker_send(&self) -> bool {
        self.unchecked || self.replying
    }

    /// `ServerSessionImpl.securityCheck`.
    pub fn security_check(
        &self,
        address: &str,
        queue: Option<&str>,
        check: CheckType,
    ) -> Result<()> {
        if self.unchecked || self.internal {
            return Ok(());
        }
        self.creator().check(address, queue, check)
    }

    /// A send the broker makes itself (an advisory), which no permission
    /// stops.
    pub async fn send_unchecked(&mut self, message: CoreMessage) -> Result<()> {
        self.unchecked = true;
        let r = self.send_in(message, None, None).await;
        self.unchecked = false;
        r
    }

    /// `checkAutoCreate(QueueConfiguration)` for `address` without its
    /// acceptor prefix.
    pub fn check_auto_create_with(
        &self,
        address: &str,
        routing_type: Option<RoutingType>,
        options: &crate::postoffice::AutoCreateOptions,
    ) -> Result<crate::postoffice::AutoCreate> {
        let address = self.remove_prefix(address);
        self.broker.post_office().check_auto_create_with(
            address,
            routing_type,
            self.creator(),
            options,
        )
    }

    /// Starts an XA transaction apart from the session's own
    /// (`ResourceManager.putTransaction` of a new `TransactionImpl`).
    pub fn begin_xa(&self, xid: Xid) -> Result<TxRef, TxError> {
        let tx = self.new_tx(Some(xid.clone()));
        if !self.broker.resource_manager().put(xid.clone(), tx.clone()) {
            return Err(XaError::new(
                xa_code::XAER_DUPID,
                format!(
                    "Cannot start, there is already a xid {}",
                    transaction::xid_string(&xid)
                ),
            )
            .into());
        }
        Ok(tx)
    }

    fn storage(&self) -> Option<Arc<Storage>> {
        self.broker.post_office().ids().storage().cloned()
    }

    /// `newTransaction`, with its journal ID and the session's timeout.
    fn new_tx(&self, xid: Option<Xid>) -> TxRef {
        let tx = Transaction::new_ref(self.broker.post_office().ids().next(), xid);
        transaction::lock(&tx).timeout_seconds = self.timeout_seconds;
        tx
    }

    /// Journals a finished transaction's record, then applies it to the
    /// queues: once the record is written when `defer` (commits), at once
    /// otherwise (rollbacks).
    fn finish(&mut self, mut outcome: Outcome, defer: bool) -> Result<()> {
        for c in self.consumers.values() {
            c.metrics.transaction_ended();
        }
        let storage = self.storage();
        match outcome.write(storage.as_deref()) {
            Ok(Some(p)) => self.ops.push(p),
            Ok(None) => {}
            // A rollback whose record cannot be written still gives back what
            // it acknowledged, or those messages would be lost from memory.
            Err(e) if !defer => {
                let waits = outcome.apply();
                if !waits.is_empty() {
                    lock_replicated(&self.replicated).extend(waits);
                }
                return Err(e);
            }
            Err(e) => {
                outcome.fail();
                return Err(e);
            }
        }
        if defer && self.broker.storage().is_some() {
            // A send of one of the commit's duplicate IDs before its record
            // is written is a duplicate already (the commit holds them); if
            // the write fails, the IDs are given back with the dropped
            // update.
            let replicated = self.replicated.clone();
            let outcome = Arc::new(Mutex::new(Some(outcome)));
            let undo = outcome.clone();
            self.actions.push(Box::new(move || {
                if let Some(o) = outcome.lock().unwrap_or_else(|e| e.into_inner()).take() {
                    let waits = o.apply();
                    if !waits.is_empty() {
                        lock_replicated(&replicated).extend(waits);
                    }
                }
            }));
            self.failed.push(Box::new(move || {
                if let Some(o) = undo.lock().unwrap_or_else(|e| e.into_inner()).take() {
                    o.fail();
                }
            }));
        } else {
            let waits = outcome.apply();
            if !waits.is_empty() {
                lock_replicated(&self.replicated).extend(waits);
            }
        }
        Ok(())
    }

    /// Gives back what came to a transaction after it ended
    /// ([`Transaction::sweep_ended`]).
    fn apply_swept(&mut self, outcome: Outcome) {
        let waits = outcome.apply();
        if !waits.is_empty() {
            lock_replicated(&self.replicated).extend(waits);
        }
    }

    /// `PostOfficeImpl.processRoute` with `PagingStore.page`: the queues of
    /// an address that pages get the message in its pages instead of a
    /// reference; a full address under DROP drops it, under FAIL refuses
    /// the send.
    fn page_routed(
        &mut self,
        routed: crate::postoffice::Routed,
        tx: Option<&TxRef>,
    ) -> Result<crate::postoffice::Routed> {
        let paged = self
            .broker
            .post_office()
            .page_routed_mirrored(routed, tx, &self.mirroring)?;
        self.ops.extend(paged.pending);
        // A transaction's messages reach the mirror once it commits.
        match tx {
            Some(tx) => transaction::lock(tx).replicated.extend(paged.replicated),
            None => lock_replicated(&self.replicated).extend(paged.replicated),
        }
        Ok(paged.routed)
    }

    /// `LargeServerMessageImpl.checkLargeMessage`: a message too big for a
    /// journal record becomes a large message.
    pub fn check_large_message(&self, message: &mut CoreMessage) -> Result<Option<Arc<LargeBody>>> {
        let Some(max) = self.broker.max_record_size() else {
            return Ok(None);
        };
        crate::large::check_large_message(
            self.broker.large_messages(),
            max,
            || self.broker.post_office().ids().next(),
            message,
        )
        .map_err(|e| BrokerError::new(ErrorType::IoError, e.to_string()))
    }

    /// `ServerSessionImpl.send`: assigns the ID, routes, and either adds to
    /// the queues or holds the message in the transaction. `large` is the
    /// body of a large message the client streamed; the message's ID is
    /// then already set.
    pub async fn send(
        &mut self,
        message: CoreMessage,
        large: Option<Arc<LargeBody>>,
    ) -> Result<()> {
        // doSend: outside a transaction when auto-committing or when an XA
        // session has none.
        let tx = if self.auto_commit_sends {
            None
        } else {
            self.tx.clone()
        };
        self.send_in(message, large, tx).await
    }

    /// `ServerSessionImpl.send(tx, message, ...)`: as [`ServerSession::send`]
    /// in the given transaction, or none.
    pub async fn send_in(
        &mut self,
        mut message: CoreMessage,
        large: Option<Arc<LargeBody>>,
        tx: Option<TxRef>,
    ) -> Result<()> {
        let large = match large {
            Some(body) => Some(body),
            None => {
                let body = self.check_large_message(&mut message)?;
                if body.is_none() {
                    message.message_id = self.broker.post_office().ids().next();
                }
                body
            }
        };
        self.send_message(message, Outgoing::Core(large), tx).await
    }

    /// As [`ServerSession::send`], keeping the message's ID (a message the
    /// broker made, as management's `sendMessage` does) unless it is too
    /// big for a journal record and becomes a large message with an ID of
    /// its own. Returns the ID it was sent with.
    pub async fn send_with_id(&mut self, mut message: CoreMessage) -> Result<i64> {
        let tx = if self.auto_commit_sends {
            None
        } else {
            self.tx.clone()
        };
        let large = self.check_large_message(&mut message)?;
        let id = message.message_id;
        self.send_message(message, Outgoing::Core(large), tx)
            .await
            .map(|()| id)
    }

    /// Sends a message kept in its own protocol's encoding, which has no ID
    /// yet, in the session's transaction or none as for
    /// [`ServerSession::send`].
    pub async fn send_native(&mut self, native: Arc<dyn NativeMessage>) -> Result<()> {
        let tx = if self.auto_commit_sends {
            None
        } else {
            self.tx.clone()
        };
        self.send_native_in(native, tx).await
    }

    /// As [`ServerSession::send_native`] for a large message whose file is
    /// `body`.
    pub async fn send_native_large(
        &mut self,
        native: Arc<dyn NativeMessage>,
        body: Arc<LargeBody>,
    ) -> Result<()> {
        let tx = if self.auto_commit_sends {
            None
        } else {
            self.tx.clone()
        };
        self.send_native_large_to(native, Some(body), tx, None, None)
            .await
    }

    /// As [`ServerSession::send_native`] in the given transaction, or none.
    pub async fn send_native_in(
        &mut self,
        native: Arc<dyn NativeMessage>,
        tx: Option<TxRef>,
    ) -> Result<()> {
        self.send_native_to(native, tx, None, None).await
    }

    /// As [`ServerSession::send_native_in`], to `address` rather than the
    /// message's own and with the routing type the protocol chose, if
    /// given (`ServerSessionImpl.send(tx, address, routingType, ...)`).
    pub async fn send_native_to(
        &mut self,
        native: Arc<dyn NativeMessage>,
        tx: Option<TxRef>,
        address: Option<&str>,
        routing_type: Option<RoutingType>,
    ) -> Result<()> {
        self.send_native_large_to(native, None, tx, address, routing_type)
            .await
    }

    /// As [`ServerSession::send_native_to`] for a large message whose file
    /// is `body`; its ID is the file's.
    pub async fn send_native_large_to(
        &mut self,
        native: Arc<dyn NativeMessage>,
        body: Option<Arc<LargeBody>>,
        tx: Option<TxRef>,
        address: Option<&str>,
        routing_type: Option<RoutingType>,
    ) -> Result<()> {
        let view = native.view();
        let mut message = view.clone();
        // A large message has its ID already: its file is named after it.
        if message.message_id == 0 {
            message.message_id = self.broker.post_office().ids().next();
        }
        if let Some(a) = address {
            message.address = Some(SimpleString::from(a));
        }
        self.send_message(
            message,
            Outgoing::Native(native, view, routing_type, body),
            tx,
        )
        .await
    }

    /// The rest of `send`: `message` is the message, or the view of a
    /// native one, with its ID. A send in a transaction the resource
    /// manager rolled back (its XA timeout) goes in a new one rolled back
    /// at once: the message is dropped and nothing stays counted, as
    /// Artemis's `addOperation` on a rolled-back transaction runs the
    /// operation's `afterRollback` at once. One in a transaction another
    /// session committed already goes on its own, as `addOperation` on a
    /// committed transaction runs `afterCommit` at once: delivered, not
    /// left counted in a transaction that never commits again.
    async fn send_message(
        &mut self,
        message: CoreMessage,
        outgoing: Outgoing,
        tx: Option<TxRef>,
    ) -> Result<()> {
        let tx = tx.filter(|t| transaction::lock(t).state != TxState::Committed);
        let dead = self.dead_tx(tx.as_ref());
        let tx = dead.clone().or(tx);
        let sent = self.send_message_in(message, outgoing, tx).await;
        match dead {
            Some(dead) => self.roll_back_dead(&dead).and(sent),
            None => sent,
        }
    }

    /// A new transaction for work given `tx` once the resource manager
    /// rolled it back (an XA timeout), or another session committed it: the
    /// session keeps the transaction until the client ends it, but nothing
    /// may join it any more.
    fn dead_tx(&self, tx: Option<&TxRef>) -> Option<TxRef> {
        tx.filter(|tx| {
            matches!(
                transaction::lock(tx).state,
                TxState::RolledBack | TxState::Committed
            )
        })
        .map(|_| self.new_tx(None))
    }

    /// Rolls back a [`dead_tx`](Self::dead_tx)'s replacement.
    fn roll_back_dead(&mut self, tx: &TxRef) -> Result<()> {
        let outcome = transaction::lock(tx).rollback()?;
        self.finish(outcome, false)
    }

    /// `ServerSessionImpl.send`: `beforeSend` sees the message as it came,
    /// and its refusal is the send's; whatever fails after it is reported
    /// to `onSendException` (the `try` around the rest).
    async fn send_message_in(
        &mut self,
        message: CoreMessage,
        outgoing: Outgoing,
        tx: Option<TxRef>,
    ) -> Result<()> {
        let entry = self.entry.clone();
        let _critical = entry.critical.enter();
        // A session's own sends, not the replies the broker sends for it.
        let plugins = (!self.broker_send())
            .then(|| self.broker.post_office().plugins().clone())
            .filter(|p| !p.is_empty());
        let Some(plugins) = plugins else {
            return self.send_checked(message, outgoing, tx, None).await;
        };
        plugins.check(|p| p.before_send(&entry, &message, tx.is_some()))?;
        let seen = message.clone();
        let sent = self
            .send_checked(message, outgoing, tx, Some(plugins.clone()))
            .await;
        if let Err(e) = &sent {
            plugins.each(|p| p.on_send_exception(&entry, &seen, e));
        }
        sent
    }

    async fn send_checked(
        &mut self,
        mut message: CoreMessage,
        outgoing: Outgoing,
        tx: Option<TxRef>,
        plugins: Option<Arc<crate::plugin::Plugins>>,
    ) -> Result<()> {
        let entry = self.entry.clone();
        let address: Name = match &message.address {
            Some(a) => {
                let a: Name = match &self.last_address {
                    Some((s, n)) if s == a => n.clone(),
                    _ => {
                        let n: Name = a.to_string_lossy().into();
                        self.last_address = Some((a.clone(), n.clone()));
                        n
                    }
                };
                if self.default_address.is_none() {
                    self.entry.set_default_address(&a);
                }
                self.default_address.get_or_insert_with(|| a.clone());
                a
            }
            None => {
                let a = self
                    .default_address
                    .clone()
                    .ok_or_else(BrokerError::no_address)?;
                message.address = Some(SimpleString::from(&*a));
                a
            }
        };
        // doSend: an address with one of the acceptor's prefixes loses it
        // and is routed with the prefix's routing type.
        let (address, prefixed): (Name, Option<RoutingType>) = match self.strip_prefix(&address) {
            (bare, Some(t)) => {
                let bare: Name = bare.into();
                message.address = Some(SimpleString::from(&*bare));
                (bare, Some(t))
            }
            (_, None) => (address, None),
        };
        // A client that credits cannot hold back is failed while the disk
        // is full and its address would block: there is nothing else to do
        // with it. A request to the management address (which may be what
        // frees the disk) goes on, and an address that drops or refuses
        // messages on a full disk does that (`page`). (Artemis fails the
        // client whatever the address.)
        if !self.conn.supports_flow_control() {
            let po = self.broker.post_office();
            let paging = po.paging();
            if paging.is_disk_full()
                && (self.broker_send() || *address != *self.broker.management().address())
                && po
                    .settings(crate::postoffice::split_fqqn(&address).0)
                    .disk_full_policy
                    == crate::settings::DiskFullPolicy::Block
            {
                let (usable, total) = paging.disk_space();
                let e = BrokerError::new(
                    ErrorType::IoError,
                    format!(
                        "AMQ229119: Free storage space is at {} of {} total. Usage rate is {:.1}% which is beyond the configured <max-disk-usage>. System will start blocking producers.",
                        crate::disk::human_bytes(usable),
                        crate::disk::human_bytes(total),
                        crate::disk::usage_of(usable, total) * 100.0
                    ),
                );
                self.conn.fail_with(e.clone());
                return Err(e);
            }
        }
        // handleManagementMessage: a message to the management address is
        // a request, answered on its reply-to address.
        if !self.broker_send() && *address == *self.broker.management().address() {
            let request = match &outgoing {
                Outgoing::Native(native, ..) => native.to_core(),
                Outgoing::Core(_) => message,
            };
            let Some(plugins) = plugins else {
                return Box::pin(self.handle_management_message(request, tx)).await;
            };
            let sent = ServerMessage::new(request.clone());
            let handled = Box::pin(self.handle_management_message(request, tx.clone())).await;
            if handled.is_ok() {
                let t = tx.as_ref().map(transaction::lock);
                plugins.each(|p| {
                    p.after_send(
                        &entry,
                        &sent,
                        crate::plugin::RoutingStatus::Ok,
                        t.as_deref(),
                    )
                });
            }
            return handled;
        }
        // The user must be allowed to send to the address (and to the queue
        // a fully qualified name picks).
        let (bare_address, fqqn_queue) = crate::postoffice::split_fqqn(&address);
        if let Err(e) = self.security_check(bare_address, fqqn_queue, CheckType::Send) {
            if let Some(tx) = &tx {
                transaction::lock(tx).mark_rollback_only(&e);
            }
            return Err(e);
        }
        if self.broker.populate_validated_user() {
            match &self.validated_user {
                Some(user) => {
                    message.properties.insert(
                        crate::message::HDR_VALIDATED_USER.into(),
                        saranga_buffer::PropertyValue::String(user.as_str().into()),
                    );
                }
                // No user was validated (security is off): the broker
                // populates the user, so one the client gave is dropped,
                // and `reject-empty-validated-user` sees none. Artemis keeps
                // the client's. A bridge's or the broker's own send keeps
                // the user its message carries.
                None if !self.direct && !self.internal => {
                    message
                        .properties
                        .remove(&SimpleString::from(crate::message::HDR_VALIDATED_USER));
                }
                None => {}
            }
        }
        if !self.direct
            && !self.internal
            && self.broker.reject_empty_validated_user()
            && message
                .properties
                .get_str(crate::message::HDR_VALIDATED_USER)
                .is_none()
        {
            return Err(BrokerError::reject_empty_validated_user());
        }
        let chosen = match &outgoing {
            Outgoing::Native(_, _, t, _) => *t,
            Outgoing::Core(_) => None,
        };
        let routing_type = prefixed.or(chosen).or_else(|| routing_type(&message));
        // PostOfficeImpl.route: the address's expiry settings apply first.
        let settings = self
            .broker
            .post_office()
            .settings(crate::postoffice::split_fqqn(&address).0);
        crate::message::apply_expiry_delay_now(&mut message, &settings);
        // `setIngressTimestamp` (`doSend`): a management reply and the
        // broker's advisories too, which Artemis sends through a session.
        if settings.enable_ingress_timestamp {
            message.properties.insert(
                crate::message::HDR_INGRESS_TIMESTAMP.into(),
                saranga_buffer::PropertyValue::Long(crate::message::now_millis()),
            );
        }
        let scheduled_time = crate::message::scheduled_delivery_time(&message);
        // checkDuplicateID: a bridge's duplicate ID comes off the message and
        // is checked, in place of the message's own, in the bridge cache of
        // the address (BRIDGE.<address>).
        let bridge_dup = match message
            .properties
            .remove(&SimpleString::from(crate::message::HDR_BRIDGE_DUPLICATE_ID))
        {
            Some(saranga_buffer::PropertyValue::Bytes(b)) => Some(b),
            _ => None,
        };
        let duplicate_id = match bridge_dup {
            Some(b) => Some((b, true)),
            None => crate::duplicate::duplicate_id_bytes(&message).map(|d| (d, false)),
        };
        let mut r = MessageRef::new(match outgoing {
            Outgoing::Core(Some(body)) => ServerMessage::new_large(message, body),
            Outgoing::Core(None) => ServerMessage::new(message),
            // Unchanged by the broker, as a message whose protocol set its ID
            // and address is: the native message and its view as they are.
            Outgoing::Native(native, before, _, body) if before == message => {
                ServerMessage::with_view(native, before, body)
            }
            Outgoing::Native(native, before, _, body) => {
                let n = native.updated(&before, &message);
                match body {
                    Some(b) => ServerMessage::new_native_large(n, b),
                    None => ServerMessage::new_native(n),
                }
            }
        });
        r.scheduled_time = scheduled_time;
        // updateProducerMetrics, with the size before routing.
        if !self.broker_send() && self.entry.tracks_producer(self.sender.as_deref()) {
            let size = match r.message.large() {
                Some(body) => body.size() as i64,
                None => r.message.encode_size() as i64,
            };
            self.entry.producer_sent(
                self.broker.registry(),
                self.sender.as_deref(),
                &address,
                r.message.core().user_id,
                size,
            );
        }
        let storage = self.storage();
        // checkDuplicateID: a send outside a transaction gets one of its own
        // so the ID is journaled with the message.
        let mut own_tx: Option<(i64, bool)> = None;
        // The ID a send outside a transaction put in the cache before it is
        // routed, so that another send of it waits; taken back if the send
        // fails, as Artemis adds it only once the send commits.
        let mut reserved: Option<(crate::duplicate::CacheRef, Vec<u8>, i64)> = None;
        if let Some((id, bridge)) = duplicate_id {
            let po = self.broker.post_office();
            let name = crate::postoffice::split_fqqn(&address).0;
            let cache = if bridge {
                po.duplicate_cache(&format!("BRIDGE.{name}"))
            } else {
                po.duplicate_cache(name)
            };
            // The transaction is locked before the cache, as its commit and
            // prepare take them, holding its IDs.
            let mut t = tx.as_ref().map(transaction::lock);
            let mut c = crate::duplicate::lock(&cache);
            // An ID this transaction already sent counts too, though it
            // joins the cache only when the transaction commits; unless
            // duplicate detection is off for the address.
            let in_tx = c.is_enabled()
                && t.as_ref().is_some_and(|t| {
                    t.duplicates
                        .iter()
                        .any(|d| Arc::ptr_eq(&d.cache, &cache) && d.id == id)
                });
            if in_tx || c.contains(&id) {
                drop(c);
                if bridge {
                    tracing::trace!("Message {} hit a bridge duplicate", r.message.message_id());
                } else {
                    tracing::warn!(
                        "AMQ222059: Duplicate message detected - message will not be routed. Message information:\n{}",
                        r.message.message_id()
                    );
                }
                if !bridge && let Some(t) = t.as_mut() {
                    t.mark_rollback_only(&BrokerError::new(
                        ErrorType::DuplicateIdRejected,
                        format!(
                            "Duplicate message detected - message will not be routed. Message information:{}",
                            r.message.message_id()
                        ),
                    ));
                }
                if let Some(plugins) = &plugins {
                    plugins.each(|p| {
                        p.after_send(
                            &entry,
                            &r.message,
                            crate::plugin::RoutingStatus::DuplicatedId,
                            t.as_deref(),
                        )
                    });
                }
                return Ok(());
            }
            let record = po.ids().next();
            match t {
                None => {
                    let jtx = po.ids().next();
                    c.store_tx(jtx, &id, record).map_err(io_error)?;
                    own_tx = Some((jtx, c.is_persistent()));
                    c.reserve(&id);
                    reserved = Some((cache.clone(), id, record));
                }
                Some(mut t) => {
                    c.store_tx(t.id, &id, record).map_err(io_error)?;
                    t.persistent |= c.is_persistent();
                    t.duplicates.push(crate::duplicate::PendingId {
                        cache: cache.clone(),
                        id,
                        record,
                    });
                }
            }
        }
        let routed = self.broker.post_office().route_with(
            &r,
            &address,
            routing_type,
            self.creator(),
            !self.replying,
        );
        // A send with a journal transaction of its own (for its duplicate
        // ID) pages in it too, as Artemis pages in the transaction it
        // starts for the ID: if the send fails, no page record of it
        // survives to be recovered, and sent again, as a second copy.
        let own_paging = own_tx.map(|(jtx, _)| Transaction::new_ref(jtx, None));
        let routed =
            routed.and_then(|routed| self.page_routed(routed, tx.as_ref().or(own_paging.as_ref())));
        let mut paged_in_own = None;
        let routed = match routed.and_then(|routed| {
            if let Some(p) = &own_paging {
                let mut p = transaction::lock(p);
                lock_replicated(&self.replicated).extend(std::mem::take(&mut p.replicated));
                // What paging wrote in the send's transaction: a page
                // transaction to journal, or (the database store) the paged
                // rows themselves, which wait for its commit.
                let staged = p.persistent;
                let mut paging = std::mem::take(&mut p.paging);
                if staged
                    || !paging.page_txs.is_empty()
                    || !paging.stored.is_empty()
                    || !paging.waiting.is_empty()
                {
                    if let (Some(s), Some((jtx, persistent))) = (&storage, &mut own_tx) {
                        // The page transaction is journaled in the send's
                        // transaction, which now has something to commit.
                        let written = paging.before_commit(s, *jtx).map_err(io_error);
                        *persistent = true;
                        paged_in_own = Some(paging);
                        written?;
                    } else {
                        paging.after_commit();
                    }
                }
            }
            Ok(routed)
        }) {
            Ok(routed) => routed,
            Err(e) => {
                if let Some(tx) = &tx {
                    transaction::lock(tx).mark_rollback_only(&e);
                }
                // Paging that failed on one address may have paged on
                // another already: its page transaction goes too, or its
                // page would wait for it for good.
                // With the database store, the rows it staged go with the
                // send's transaction.
                let mut own_tx = own_tx;
                let paging = paged_in_own.or_else(|| {
                    own_paging.map(|p| {
                        let mut p = transaction::lock(&p);
                        if p.persistent
                            && let Some((_, persistent)) = &mut own_tx
                        {
                            *persistent = true;
                        }
                        std::mem::take(&mut p.paging)
                    })
                });
                if let Some(paging) = paging {
                    paging.after_rollback();
                }
                undo_reserved(own_tx, reserved, storage.as_deref());
                return Err(e);
            }
        };
        let status = plugins
            .as_ref()
            .map(|_| crate::plugin::RoutingStatus::of(&routed));
        let sent = self.deliver_routed(routed, tx.clone(), own_tx);
        if sent.is_err() {
            // The message may be in the send's journal transaction, though
            // the ID was not.
            let own_tx = own_tx.map(|(jtx, _)| (jtx, true));
            if let Some(paging) = paged_in_own {
                paging.after_rollback();
            }
            undo_reserved(own_tx, reserved, storage.as_deref());
        } else {
            // The ID joins the cache once the send's journal transaction is
            // written (`afterCommit`); if the write fails, it is given back,
            // so the client's retry is not a duplicate.
            if let Some((cache, id, record)) = reserved {
                let (undo_cache, undo_id) = (cache.clone(), id.clone());
                self.actions.push(Box::new(move || {
                    crate::duplicate::lock(&cache).confirm(id, record);
                }));
                self.failed.push(Box::new(move || {
                    crate::duplicate::lock(&undo_cache).release(&undo_id);
                }));
            }
            // The paged message is there once the commit is written, and
            // its page transaction goes if the commit is not.
            if let Some(paging) = paged_in_own {
                let paging = Arc::new(Mutex::new(Some(paging)));
                let undo = paging.clone();
                self.actions.push(Box::new(move || {
                    if let Some(p) = paging.lock().unwrap_or_else(|e| e.into_inner()).take() {
                        p.after_commit();
                    }
                }));
                self.failed.push(Box::new(move || {
                    if let Some(p) = undo.lock().unwrap_or_else(|e| e.into_inner()).take() {
                        p.after_rollback();
                    }
                }));
            }
        }
        let (Some(plugins), Some(status)) = (plugins, status) else {
            return sent;
        };
        if sent.is_ok() {
            let t = tx.as_ref().map(transaction::lock);
            plugins.each(|p| p.after_send(&entry, &r.message, status, t.as_deref()));
        }
        sent
    }

    /// `ServerSessionImpl.handleManagementMessage`: with the `manage`
    /// permission, the request is run and the reply sent to its reply-to
    /// address, in the send's transaction.
    async fn handle_management_message(
        &mut self,
        request: CoreMessage,
        tx: Option<TxRef>,
    ) -> Result<()> {
        if crate::audit::base_enabled() {
            // The session's transaction, whether the send is in it or not.
            let audit = self.audit();
            let session_tx = self.tx.as_ref().map(transaction::lock);
            audit.management_message(
                session_tx.as_deref(),
                &crate::message::ServerMessage::new(request.clone()),
            );
        }
        let address = self.broker.management().address().to_owned();
        if let Err(e) = self.security_check(&address, None, CheckType::Manage) {
            if let Some(tx) = &tx {
                transaction::lock(tx).mark_rollback_only(&e);
            }
            return Err(e);
        }
        let broker = self.broker.clone();
        let caller = crate::management::Caller {
            security: broker.security().map(|s| (&**s, &self.auth)),
            who: Some(self.who()),
        };
        let mut reply = broker
            .management()
            .handle_message(&broker, &request, caller)
            .await;
        let reply_to = crate::message::string_property(&request, crate::management::REPLY_TO).map(
            |reply_to| {
                ["queue://", "topic://", "temp-queue://", "temp-topic://"]
                    .iter()
                    .find_map(|p| reply_to.strip_prefix(p))
                    .unwrap_or(&reply_to)
                    .to_owned()
            },
        );
        if let Some(reply_to) = &reply_to {
            reply.address = Some(SimpleString::from(reply_to.as_str()));
            self.replying = true;
            let sent = self
                .send_message(reply, Outgoing::Core(None), tx.clone())
                .await;
            self.replying = false;
            sent?;
        }
        // The request is logged as sent once handled, as any other message;
        // its routing context is the reply's (the session reuses one).
        if crate::audit::message_enabled() {
            let message = crate::message::ServerMessage::new(request);
            match &tx {
                Some(tx) if !self.auto_commit_sends => {
                    let tx = crate::audit::transaction_string(&transaction::lock(tx));
                    crate::audit::send_in_transaction(self.who(), &message, &tx);
                }
                _ => {
                    let context = match &reply_to {
                        Some(address) => {
                            let queues: Vec<Queue> = self
                                .broker
                                .post_office()
                                .queues()
                                .into_iter()
                                .filter(|q| *q.config().address == **address)
                                .collect();
                            crate::audit::routing_context(address, &queues)
                        }
                        None => crate::audit::routing_context("null", &[]),
                    };
                    crate::audit::sent(self.who(), &message, &context, None);
                }
            }
        }
        Ok(())
    }

    /// `MQTTUtil.sendMessageDirectlyToQueue`: the message goes to this one
    /// queue, whatever is bound to its address, in the transaction given
    /// or none. Its ID must be set.
    pub fn send_to_queue(
        &mut self,
        message: CoreMessage,
        large: Option<Arc<LargeBody>>,
        queue: &Queue,
        tx: Option<TxRef>,
    ) -> Result<()> {
        let scheduled_time = crate::message::scheduled_delivery_time(&message);
        let mut r = MessageRef::new(match large {
            Some(body) => ServerMessage::new_large(message, body),
            None => ServerMessage::new(message),
        });
        r.scheduled_time = scheduled_time;
        let routed = self.page_routed(vec![(r, vec![queue.clone()])], tx.as_ref())?;
        self.deliver_routed(routed, tx, None)
    }

    /// Journals routed messages and hands them to their queues: at once
    /// (once journaled) outside a transaction, at commit inside one.
    /// `own_tx` is the journal transaction a send outside a transaction
    /// took for its duplicate ID.
    fn deliver_routed(
        &mut self,
        routed: crate::postoffice::Routed,
        tx: Option<TxRef>,
        mut own_tx: Option<(i64, bool)>,
    ) -> Result<()> {
        // The broker's own sends (a management reply, an advisory) are not
        // the session's.
        if crate::audit::message_enabled()
            && !self.broker_send()
            && let Some((r, _)) = routed.first()
        {
            // The message as sent; its divert copies are not logged.
            match &tx {
                Some(tx) if !self.auto_commit_sends => {
                    let tx = crate::audit::transaction_string(&transaction::lock(tx));
                    crate::audit::send_in_transaction(self.who(), &r.message, &tx);
                }
                _ => {
                    let address = r.message.core().address.as_ref().map(ToString::to_string);
                    let queues: Vec<Queue> = routed.iter().flat_map(|(_, q)| q.clone()).collect();
                    let context = crate::audit::routing_context(
                        address.as_deref().unwrap_or("null"),
                        &queues,
                    );
                    crate::audit::sent(self.who(), &r.message, &context, None);
                }
            }
        }
        let storage = self.storage();
        // processRouteToDurableQueues, for the message and each divert
        // copy: the message record with its first durable reference, then
        // one reference per durable queue.
        match tx {
            None => {
                if let Some(s) = &storage {
                    for (r, queues) in &routed {
                        if !r.message.is_durable() || r.paged.is_some() {
                            continue;
                        }
                        let message = &r.message;
                        let scheduled_time = r.scheduled_time;
                        let durable: Vec<&Queue> =
                            queues.iter().filter(|q| q.is_durable_ref(r)).collect();
                        let last = durable.len().saturating_sub(1);
                        for (i, q) in durable.into_iter().enumerate() {
                            let mid = message.message_id();
                            if let Some((jtx, persistent)) = &mut own_tx {
                                if message.durable_up() == 1 {
                                    s.store_message_tx(*jtx, message).map_err(io_error)?;
                                }
                                s.store_reference_tx(*jtx, q.id(), mid).map_err(io_error)?;
                                if scheduled_time > 0 {
                                    s.update_scheduled_delivery_time_tx(
                                        *jtx,
                                        q.id(),
                                        mid,
                                        scheduled_time,
                                    )
                                    .map_err(io_error)?;
                                }
                                *persistent = true;
                                continue;
                            }
                            if message.durable_up() == 1 {
                                s.store_message(message).map_err(io_error)?;
                            }
                            self.ops.push(
                                s.store_reference(q.id(), mid, i == last)
                                    .map_err(io_error)?,
                            );
                            if scheduled_time > 0
                                && let Some(p) = s
                                    .update_scheduled_delivery_time(q.id(), mid, scheduled_time, 0)
                                    .map_err(io_error)?
                            {
                                self.ops.push(p);
                            }
                        }
                    }
                    if let Some((jtx, true)) = own_tx {
                        self.ops.push(s.commit(jtx).map_err(io_error)?);
                    }
                }
                if storage.is_some() {
                    // The references count against their addresses now,
                    // and join their queues once journaled.
                    for (r, queues) in &routed {
                        for q in queues {
                            q.ref_up(r);
                        }
                    }
                    // If the journal write fails, they are not added, and
                    // no longer counted.
                    let routed = Arc::new(Mutex::new(Some(routed)));
                    let undo = routed.clone();
                    self.actions.push(Box::new(move || {
                        let routed = routed.lock().unwrap_or_else(|e| e.into_inner()).take();
                        for (r, mut queues) in routed.into_iter().flatten() {
                            if let Some(last) = queues.pop() {
                                for q in queues {
                                    let mut r = r.clone();
                                    crate::message::apply_redistribution_delivery_count(&q, &mut r);
                                    q.add_counted(r);
                                }
                                let mut r = r;
                                crate::message::apply_redistribution_delivery_count(&last, &mut r);
                                last.add_counted(r);
                            }
                        }
                    }));
                    self.failed.push(Box::new(move || {
                        let routed = undo.lock().unwrap_or_else(|e| e.into_inner()).take();
                        for (r, queues) in routed.into_iter().flatten() {
                            for q in queues {
                                q.ref_down(&r);
                            }
                        }
                    }));
                } else {
                    for (r, mut queues) in routed {
                        if let Some(last) = queues.pop() {
                            for q in queues {
                                let mut r = r.clone();
                                crate::message::apply_redistribution_delivery_count(&q, &mut r);
                                q.add(r);
                            }
                            let mut r = r;
                            crate::message::apply_redistribution_delivery_count(&last, &mut r);
                            last.add(r);
                        }
                    }
                }
            }
            Some(tx) => {
                let mut t = transaction::lock(&tx);
                // Committed by another session since the send looked at it:
                // the message goes on its own (see `send_message`).
                if t.state == TxState::Committed {
                    drop(t);
                    return self.deliver_routed(routed, None, own_tx);
                }
                for (r, queues) in routed {
                    let message = &r.message;
                    for q in queues.iter().filter(|q| q.is_durable_ref(&r)) {
                        let Some(s) = &storage else { break };
                        if message.durable_up() == 1 {
                            s.store_message_tx(t.id, message).map_err(io_error)?;
                        }
                        s.store_reference_tx(t.id, q.id(), message.message_id())
                            .map_err(io_error)?;
                        if r.scheduled_time > 0 {
                            s.update_scheduled_delivery_time_tx(
                                t.id,
                                q.id(),
                                message.message_id(),
                                r.scheduled_time,
                            )
                            .map_err(io_error)?;
                        }
                        t.persistent = true;
                    }
                    // Counted now; they join their queues at the commit.
                    for q in &queues {
                        q.ref_up(&r);
                    }
                    t.sends.extend(queues.into_iter().map(|q| {
                        let mut r = r.clone();
                        crate::message::apply_redistribution_delivery_count(&q, &mut r);
                        (q, r)
                    }));
                }
                // The reaper may have rolled the transaction back since the
                // send looked at it: what it added goes as the rollback's.
                let swept = t.sweep_ended();
                drop(t);
                if let Some(o) = swept {
                    self.apply_swept(o);
                }
            }
        }
        Ok(())
    }

    /// `ServerSessionImpl.acknowledge` and `individualAcknowledge`: the
    /// consumer's message, and with `!individual` every message delivered
    /// before it. Returns the IDs of the messages acknowledged.
    pub async fn acknowledge(
        &mut self,
        consumer_id: i64,
        message_id: i64,
        individual: bool,
    ) -> Result<Vec<i64>> {
        let tx = if self.auto_commit_acks {
            None
        } else {
            self.tx.clone()
        };
        if !self.consumers.contains_key(&consumer_id)
            && let Some(tx) = &self.tx
        {
            transaction::lock(tx)
                .mark_rollback_only(&BrokerError::consumer_doesnt_exist(consumer_id));
        }
        self.acknowledge_in(consumer_id, message_id, individual, tx)
            .await
    }

    /// As [`ServerSession::acknowledge`], in the given transaction or none.
    pub async fn acknowledge_in(
        &mut self,
        consumer_id: i64,
        message_id: i64,
        individual: bool,
        tx: Option<TxRef>,
    ) -> Result<Vec<i64>> {
        let entry = self.entry.clone();
        let _critical = entry.critical.enter();
        let Some(c) = self.consumers.get(&consumer_id) else {
            let e = BrokerError::consumer_doesnt_exist(consumer_id);
            if let Some(tx) = &tx {
                transaction::lock(tx).mark_rollback_only(&e);
            }
            return Err(e);
        };
        let queue = c.queue.clone();
        let result = queue.ack(c.id, message_id, individual, tx.is_some()).await;
        let pending = AckPending {
            consumer_id,
            message_id,
            queue,
        };
        self.acknowledged_in(pending, tx, result)
    }

    /// [`acknowledge_in`](Self::acknowledge_in) outside a transaction,
    /// without waiting for the queue: `then` has its answer, on the
    /// queue's task, and gives it to
    /// [`acknowledged`](Self::acknowledged). A connection whose client
    /// acknowledges message after message so has them all on their way at
    /// once, rather than each waiting for the one before.
    pub fn acknowledge_then(
        &mut self,
        consumer_id: i64,
        message_id: i64,
        individual: bool,
        then: impl FnOnce(AckPending, AckResult) + Send + 'static,
    ) -> Result<()> {
        let Some(c) = self.consumers.get(&consumer_id) else {
            return Err(BrokerError::consumer_doesnt_exist(consumer_id));
        };
        let pending = AckPending {
            consumer_id,
            message_id,
            queue: c.queue.clone(),
        };
        c.queue
            .ack_then(c.id, message_id, individual, false, move |result| {
                then(pending, result)
            });
        Ok(())
    }

    /// The rest of an [`acknowledge_then`](Self::acknowledge_then), once the
    /// queue answered.
    pub fn acknowledged(&mut self, pending: AckPending, result: AckResult) -> Result<Vec<i64>> {
        let entry = self.entry.clone();
        let _critical = entry.critical.enter();
        self.acknowledged_in(pending, None, result)
    }

    /// [`acknowledge_in`](Self::acknowledge_in) of one message as part of
    /// `tx`, without waiting for the queue: `then` has its answer, on the
    /// queue's task, and gives it to
    /// [`acknowledged_tx`](Self::acknowledged_tx) before `tx` commits.
    pub fn acknowledge_in_then(
        &mut self,
        consumer_id: i64,
        message_id: i64,
        individual: bool,
        tx: &TxRef,
        then: impl FnOnce(AckPending, AckResult) + Send + 'static,
    ) -> Result<()> {
        let Some(c) = self.consumers.get(&consumer_id) else {
            let e = BrokerError::consumer_doesnt_exist(consumer_id);
            transaction::lock(tx).mark_rollback_only(&e);
            return Err(e);
        };
        let pending = AckPending {
            consumer_id,
            message_id,
            queue: c.queue.clone(),
        };
        c.queue
            .ack_then(c.id, message_id, individual, true, move |result| {
                then(pending, result)
            });
        Ok(())
    }

    /// The rest of an [`acknowledge_in_then`](Self::acknowledge_in_then),
    /// once the queue answered: the references join `tx`.
    pub fn acknowledged_tx(
        &mut self,
        pending: AckPending,
        tx: &TxRef,
        result: AckResult,
    ) -> Result<Vec<i64>> {
        let entry = self.entry.clone();
        let _critical = entry.critical.enter();
        self.acknowledged_in(pending, Some(tx.clone()), result)
    }

    /// `ServerSessionImpl.acknowledge`: an acknowledgement in a
    /// transaction the resource manager rolled back (its XA timeout) goes
    /// in a new one rolled back at once, so the message goes back to its
    /// queue rather than staying acknowledged in a transaction that never
    /// ends.
    fn acknowledged_in(
        &mut self,
        pending: AckPending,
        tx: Option<TxRef>,
        result: AckResult,
    ) -> Result<Vec<i64>> {
        let dead = self.dead_tx(tx.as_ref());
        let tx = dead.clone().or(tx);
        let acked = self.acknowledged_in_tx(pending, tx, result);
        match dead {
            Some(dead) => self.roll_back_dead(&dead).and(acked),
            None => acked,
        }
    }

    fn acknowledged_in_tx(
        &mut self,
        pending: AckPending,
        tx: Option<TxRef>,
        result: AckResult,
    ) -> Result<Vec<i64>> {
        let AckPending {
            consumer_id,
            message_id,
            queue,
        } = pending;
        match result {
            Ok(mut refs) => {
                let ids = refs.iter().map(MessageRef::message_id).collect();
                if crate::audit::message_enabled() {
                    let name = queue.name().to_string();
                    match &tx {
                        Some(tx) => {
                            let tx = crate::audit::transaction_string(&transaction::lock(tx));
                            for r in &refs {
                                crate::audit::ack_in_transaction(
                                    self.who(),
                                    &name,
                                    &r.message,
                                    &tx,
                                );
                            }
                        }
                        None => {
                            // ServerConsumerImpl.acknowledge: in a
                            // transaction of its own, committed at once.
                            let t =
                                Transaction::new_ref(self.broker.post_office().ids().next(), None);
                            let mut t = transaction::lock(&t);
                            let active = crate::audit::transaction_string(&t);
                            for r in &refs {
                                crate::audit::ack_in_transaction(
                                    self.who(),
                                    &name,
                                    &r.message,
                                    &active,
                                );
                            }
                            t.state = TxState::Committed;
                            let committed = crate::audit::transaction_string(&t);
                            for r in &refs {
                                crate::audit::acknowledged(
                                    self.who(),
                                    &name,
                                    &r.message,
                                    Some(&committed),
                                );
                            }
                        }
                    }
                }
                // QueueImpl.acknowledge: on a non-destructive queue a
                // normal acknowledgement leaves the message where it is. In
                // a transaction, a rollback gives it back to its consumer.
                // What a delivery is was settled when it was sent (a copy of
                // a reference the queue keeps, or the reference): the queue
                // may have been made destructive or not since.
                let (copies, rest): (Vec<MessageRef>, Vec<MessageRef>) =
                    refs.into_iter().partition(|r| r.copy_for.is_some());
                refs = rest;
                if tx.is_none() && refs.is_empty() {
                    return Ok(ids);
                }
                match tx {
                    Some(tx) => {
                        // The copies and the references join the transaction
                        // and it is swept under one lock: a branch the
                        // timeout rolled back after the session checked it
                        // gives them back at once, the copies' consumers
                        // getting them again too.
                        let mut t = transaction::lock(&tx);
                        t.browsed
                            .extend(copies.into_iter().map(|r| (queue.clone(), r)));
                        let id = t.id;
                        for r in &mut refs {
                            if queue.store_ack_tx(id, r, &mut t.paging).map_err(io_error)? {
                                t.persistent = true;
                            }
                        }
                        t.acks.extend(refs.into_iter().map(|r| (queue.clone(), r)));
                        let swept = t.sweep_ended();
                        drop(t);
                        if let Some(o) = swept {
                            self.apply_swept(o);
                        }
                    }
                    None => {
                        for r in &mut refs {
                            if let Some(p) = queue.store_ack(r).map_err(io_error)? {
                                self.ops.push(p);
                            }
                            if let Some(p) = queue.post_acknowledge(r) {
                                lock_replicated(&self.replicated).push(p);
                            }
                        }
                    }
                }
                Ok(ids)
            }
            Err(failed) => {
                let e = BrokerError::consumer_no_reference(consumer_id, message_id, queue.name());
                match tx {
                    Some(tx) => {
                        let mut t = transaction::lock(&tx);
                        t.acks
                            .extend(failed.refs.into_iter().map(|r| (queue.clone(), r)));
                        t.mark_rollback_only(&e);
                        // As above: a branch already ended gives them back.
                        let swept = t.sweep_ended();
                        drop(t);
                        if let Some(o) = swept {
                            self.apply_swept(o);
                        }
                    }
                    None => queue.reinsert(failed.refs),
                }
                Err(e)
            }
        }
    }

    /// `ServerSessionImpl.expire`: the client found the message expired.
    pub fn expire(&mut self, consumer_id: i64, message_id: i64) -> Result<()> {
        match self.consumers.get(&consumer_id) {
            Some(c) => {
                c.queue.expire(c.id, message_id);
                Ok(())
            }
            None => Err(BrokerError::consumer_doesnt_exist(consumer_id)),
        }
    }

    /// `ServerSessionImpl.receiveConsumerCredits`: -1 for no flow control.
    pub fn consumer_credits(&self, consumer_id: i64, credits: i32) {
        if let Some(c) = self.consumers.get(&consumer_id) {
            c.queue.credits(c.id, credits);
        }
    }

    /// `ServerSessionImpl.forceConsumerDelivery`.
    pub fn force_delivery(&self, consumer_id: i64, sequence: i64) {
        if let Some(c) = self.consumers.get(&consumer_id) {
            c.queue.force_delivery(c.id, sequence);
        }
    }

    /// `ServerConsumerImpl.individualCancel`: a message the consumer is
    /// delivering goes back to its queue.
    pub fn cancel_one(&self, consumer_id: i64, message_id: i64, failed: bool) {
        if let Some(c) = self.consumers.get(&consumer_id) {
            c.queue.cancel_one(c.id, message_id, failed);
        }
    }

    /// `individualCancel` after `rejectConsumer`: the message goes back,
    /// but not to this consumer.
    pub fn cancel_undeliverable(&self, consumer_id: i64, message_id: i64, failed: bool) {
        if let Some(c) = self.consumers.get(&consumer_id) {
            c.queue.cancel_undeliverable(c.id, message_id, failed);
        }
    }

    /// `ServerConsumerImpl.reject`: the message goes to the dead-letter
    /// address. A browser takes nothing, so rejects nothing.
    pub fn reject(&self, consumer_id: i64, message_id: i64) {
        if let Some(c) = self.consumers.get(&consumer_id)
            && !c.browse_only
        {
            c.queue.reject(c.id, message_id);
        }
    }

    /// [`ServerSession::reject`], the dead-letter copy getting
    /// `properties`.
    pub fn reject_with(
        &self,
        consumer_id: i64,
        message_id: i64,
        properties: Vec<(String, saranga_buffer::PropertyValue)>,
    ) {
        if let Some(c) = self.consumers.get(&consumer_id)
            && !c.browse_only
        {
            c.queue.reject_with(c.id, message_id, properties);
        }
    }

    /// Whether consumers created from now on are acknowledged as their
    /// messages go out (`ServerConsumer.setPreAcknowledge`).
    pub fn set_pre_acknowledge(&mut self, pre_acknowledge: bool) {
        self.pre_acknowledge = pre_acknowledge;
    }

    /// `ServerConsumerImpl.promptDelivery`.
    pub fn prompt_delivery(&self, consumer_id: i64) {
        if let Some(c) = self.consumers.get(&consumer_id) {
            c.queue.prompt_delivery();
        }
    }

    /// Whether the session has this consumer (`locateConsumer`).
    pub fn has_consumer(&self, consumer_id: i64) -> bool {
        self.consumers.contains_key(&consumer_id)
    }

    /// The queue a consumer reads from.
    pub fn consumer_queue(&self, consumer_id: i64) -> Option<&Queue> {
        self.consumers.get(&consumer_id).map(|c| &c.queue)
    }

    fn current_xid_is(&self, xid: &Xid) -> bool {
        self.tx
            .as_ref()
            .is_some_and(|t| transaction::lock(t).xid.as_ref() == Some(xid))
    }

    /// `xaStart`: a transaction still open on the session is rolled back
    /// (unless prepared) and replaced.
    pub fn xa_start(&mut self, xid: Xid) -> Result<(), TxError> {
        if let Some(old) = self.tx.take() {
            // Capture what is needed, then release the transaction lock before
            // taking the resource-manager map lock. The reaper (take_timed_out)
            // and the read paths (prepared, in_doubt) take the map first and
            // each transaction second; holding the transaction here while
            // remove_own takes the map inverts that order and can deadlock.
            let (prepared, old_xid) = {
                let t = transaction::lock(&old);
                tracing::warn!(
                    "AMQ222176: A session that was already doing XA work on {} is replacing the xid by {} . This was most likely caused from a previous communication timeout",
                    t.xid
                        .as_ref()
                        .map(transaction::xid_string)
                        .unwrap_or_default(),
                    transaction::xid_string(&xid)
                );
                (t.state == TxState::Prepared, t.xid.clone())
            };
            if !prepared {
                if let Some(x) = &old_xid {
                    self.broker.resource_manager().remove_own(x, &old);
                }
                // rollback() is a no-op once the reaper has rolled it back, so a
                // concurrent timeout here is harmless.
                if let Ok(outcome) = transaction::lock(&old).rollback() {
                    self.finish(outcome, false)?;
                }
            }
        }
        let tx = self.new_tx(Some(xid.clone()));
        if !self.broker.resource_manager().put(xid.clone(), tx.clone()) {
            // Refused: the transaction under this Xid is another's.
            self.tx = None;
            return Err(XaError::new(
                xa_code::XAER_DUPID,
                format!(
                    "Cannot start, there is already a xid {}",
                    transaction::xid_string(&xid)
                ),
            )
            .into());
        }
        self.tx = Some(tx);
        Ok(())
    }

    /// `xaEnd`.
    pub fn xa_end(&mut self, xid: Xid) -> Result<(), TxError> {
        if self.current_xid_is(&xid) {
            let tx = self.tx.clone().expect("current transaction");
            let state = transaction::lock(&tx).state;
            match state {
                TxState::Suspended => Err(XaError::new(
                    xa_code::XAER_PROTO,
                    "Cannot end, transaction is suspended",
                )
                .into()),
                TxState::RolledBack => {
                    self.tx = None;
                    // Rolled back by the timeout reaper: XA_RBTIMEOUT, as
                    // Artemis means to answer (its `hasTimedOut` asks for a
                    // rollback-only state the branch has left, so it always
                    // answers XAER_PROTO).
                    let timed_out = transaction::lock(&tx)
                        .exception
                        .as_ref()
                        .is_some_and(|e| e.kind == ErrorType::TransactionTimeout);
                    let code = if timed_out {
                        xa_code::XA_RBTIMEOUT
                    } else {
                        xa_code::XAER_PROTO
                    };
                    Err(XaError::new(code, "Cannot end, transaction is rolled back").into())
                }
                _ => {
                    self.pending_tx = self.tx.take();
                    Ok(())
                }
            }
        } else {
            // Ending a suspended branch (JTA 1.1, 3.4.4).
            let Some(tx) = self.broker.resource_manager().get(&xid) else {
                return Err(XaError::new(
                    xa_code::XAER_NOTA,
                    format!(
                        "Cannot find suspended transaction to end {}",
                        transaction::xid_string(&xid)
                    ),
                )
                .into());
            };
            let mut t = transaction::lock(&tx);
            match t.state {
                TxState::Active => Ok(()),
                TxState::Suspended => {
                    t.state = TxState::Active;
                    Ok(())
                }
                _ => Err(XaError::new(
                    xa_code::XAER_PROTO,
                    format!(
                        "Transaction is not suspended {}",
                        transaction::xid_string(&xid)
                    ),
                )
                .into()),
            }
        }
    }

    fn not_found(xid: &Xid) -> TxError {
        XaError::new(
            xa_code::XAER_NOTA,
            format!(
                "Cannot find xid in resource manager: {}",
                transaction::xid_string(xid)
            ),
        )
        .into()
    }

    /// `xaPrepare`.
    pub fn xa_prepare(&mut self, xid: Xid) -> Result<(), TxError> {
        if self.current_xid_is(&xid) {
            let current = self
                .tx
                .as_ref()
                .and_then(|t| transaction::lock(t).xid.clone());
            return Err(XaError::new(
                xa_code::XAER_PROTO,
                format!(
                    "Cannot commit, session is currently doing work in a transaction {}",
                    current
                        .as_ref()
                        .map(transaction::xid_string)
                        .unwrap_or_default()
                ),
            )
            .into());
        }
        let Some(tx) = self.broker.resource_manager().get(&xid) else {
            return Err(Self::not_found(&xid));
        };
        let mut t = transaction::lock(&tx);
        match t.state {
            TxState::Suspended => Err(XaError::new(
                xa_code::XAER_PROTO,
                format!(
                    "Cannot prepare transaction, it is suspended {}",
                    transaction::xid_string(&xid)
                ),
            )
            .into()),
            TxState::Prepared => {
                tracing::info!(
                    "AMQ221079: Ignoring prepare on xid as already called : {}",
                    transaction::xid_string(&xid)
                );
                Ok(())
            }
            _ => match t.prepare() {
                Ok(()) => {
                    let (id, xid) = (t.id, t.xid.clone().expect("XA transaction"));
                    if let Some(s) = self.storage() {
                        if let Err(e) = t.paging.before_commit(&s, id) {
                            t.unprepare();
                            return Err(io_error(e).into());
                        }
                        drop(t);
                        match s.prepare(id, &xid) {
                            Ok(p) => {
                                self.ops.push(p);
                                let undo = tx.clone();
                                self.failed.push(Box::new(move || {
                                    transaction::lock(&undo).unprepare();
                                }));
                            }
                            Err(e) => {
                                transaction::lock(&tx).unprepare();
                                return Err(io_error(e).into());
                            }
                        }
                    }
                    Ok(())
                }
                Err(failed) => {
                    let (e, outcome) = *failed;
                    drop(t);
                    self.finish(outcome, false)?;
                    Err(e.into())
                }
            },
        }
    }

    /// `xaCommit`.
    pub fn xa_commit(&mut self, xid: Xid, one_phase: bool) -> Result<(), TxError> {
        let pending = self.pending_tx.take();
        let done = self.xa_commit_in(xid.clone(), one_phase);
        self.keep_refused_pending(pending, &xid);
        done
    }

    /// `xaCommit` and `xaRollback` forget the session's ended branch. One
    /// they refused (see COMPAT.md: it stays registered, to be ended
    /// properly) is kept, so the session's failure still rolls it back.
    fn keep_refused_pending(&mut self, pending: Option<TxRef>, xid: &Xid) {
        let Some(p) = pending else { return };
        let keep = {
            let t = transaction::lock(&p);
            t.xid.as_ref() == Some(xid)
                && !matches!(t.state, TxState::Committed | TxState::RolledBack)
        } && self
            .broker
            .resource_manager()
            .get(xid)
            .is_some_and(|r| Arc::ptr_eq(&r, &p));
        if keep {
            self.pending_tx = Some(p);
        }
    }

    fn xa_commit_in(&mut self, xid: Xid, one_phase: bool) -> Result<(), TxError> {
        if self.current_xid_is(&xid) {
            let current = self
                .tx
                .as_ref()
                .and_then(|t| transaction::lock(t).xid.clone());
            return Err(XaError::new(
                xa_code::XAER_PROTO,
                format!(
                    "Cannot commit, session is currently doing work in transaction {}",
                    current
                        .as_ref()
                        .map(transaction::xid_string)
                        .unwrap_or_default()
                ),
            )
            .into());
        }
        let rm = self.broker.resource_manager();
        let Some(tx) = rm.get(&xid) else {
            return Err(match rm.heuristic(&xid) {
                Some(true) => XaError::new(
                    xa_code::XA_HEURCOM,
                    format!(
                        "transaction has been heuristically committed: {}",
                        transaction::xid_string(&xid)
                    ),
                )
                .into(),
                Some(false) => XaError::new(
                    xa_code::XA_HEURRB,
                    format!(
                        "transaction has been heuristically rolled back: {}",
                        transaction::xid_string(&xid)
                    ),
                )
                .into(),
                None => Self::not_found(&xid),
            });
        };
        // Checked while the branch is still registered, so another session
        // cannot take its Xid meanwhile. Refused as suspended, or as the
        // wrong kind of commit (one phase for a prepared branch, two for one
        // not prepared), the branch is as it was, to be committed or rolled
        // back properly, and recovered. Artemis leaves it out until a
        // restart.
        let refused = {
            let t = transaction::lock(&tx);
            if t.state == TxState::Suspended {
                Some(
                    XaError::new(
                        xa_code::XAER_PROTO,
                        format!(
                            "Cannot commit transaction, it is suspended {}",
                            transaction::xid_string(&xid)
                        ),
                    )
                    .into(),
                )
            } else {
                t.commit_refused(one_phase).map(TxError::from)
            }
        };
        if let Some(e) = refused {
            return Err(e);
        }
        // Taken out (after the transaction's lock, as the reaper takes
        // them); another completing it first leaves nothing to commit.
        if !rm.remove_own(&xid, &tx) {
            return Err(Self::not_found(&xid));
        }
        let result = transaction::lock(&tx).commit(one_phase);
        match result {
            Ok(outcome) => {
                self.finish(outcome, true)?;
                Ok(())
            }
            Err(failed) => {
                let (e, outcome) = *failed;
                self.finish(outcome, false)?;
                Err(e.into())
            }
        }
    }

    /// `xaRollback`: rolls back the branch, and like Artemis also takes
    /// back what this session's consumers are delivering.
    pub async fn xa_rollback(&mut self, xid: Xid) -> Result<(), TxError> {
        let pending = self.pending_tx.take();
        let done = self.xa_rollback_in(xid.clone()).await;
        self.keep_refused_pending(pending, &xid);
        done
    }

    async fn xa_rollback_in(&mut self, xid: Xid) -> Result<(), TxError> {
        if self.current_xid_is(&xid) {
            let current = self
                .tx
                .as_ref()
                .and_then(|t| transaction::lock(t).xid.clone());
            return Err(XaError::new(
                xa_code::XAER_PROTO,
                format!(
                    "Cannot roll back, session is currently doing work in a transaction {}",
                    current
                        .as_ref()
                        .map(transaction::xid_string)
                        .unwrap_or_default()
                ),
            )
            .into());
        }
        let rm = self.broker.resource_manager();
        let Some(tx) = rm.get(&xid) else {
            // Artemis spells it "ben" here.
            return Err(match rm.heuristic(&xid) {
                Some(true) => XaError::new(
                    xa_code::XA_HEURCOM,
                    format!(
                        "transaction has ben heuristically committed: {}",
                        transaction::xid_string(&xid)
                    ),
                )
                .into(),
                Some(false) => XaError::new(
                    xa_code::XA_HEURRB,
                    format!(
                        "transaction has ben heuristically rolled back: {}",
                        transaction::xid_string(&xid)
                    ),
                )
                .into(),
                None => Self::not_found(&xid),
            });
        };
        // A suspended branch is refused while it is still registered.
        if transaction::lock(&tx).state == TxState::Suspended {
            return Err(XaError::new(
                xa_code::XAER_PROTO,
                format!(
                    "Cannot rollback transaction, it is suspended {}",
                    transaction::xid_string(&xid)
                ),
            )
            .into());
        }
        if !rm.remove_own(&xid, &tx) {
            return Err(Self::not_found(&xid));
        }
        self.do_rollback(false, false, &tx).await?;
        Ok(())
    }

    /// `xaForget`: a branch management completed is forgotten and its
    /// record deleted.
    pub fn xa_forget(&mut self, xid: Xid) -> Result<(), TxError> {
        let rm = self.broker.resource_manager();
        let Some(record) = rm.heuristic_record(&xid) else {
            return Err(XaError {
                code: xa_code::XAER_NOTA,
                message: None,
            }
            .into());
        };
        // Forgotten once its record is deleted: a failed delete leaves it
        // known, so the client may forget it again (Artemis forgets it
        // first, leaving the record to bring it back at the next start).
        if let Some(s) = self.storage() {
            match s.delete_heuristic_completion(record) {
                Ok(p) => {
                    rm.remove_heuristic(&xid);
                    self.ops.push(p);
                }
                Err(e) => {
                    tracing::warn!(
                        "AMQ222250: Unable to delete heuristic completion from storage manager: {e}"
                    );
                    return Err(XaError {
                        code: xa_code::XAER_RMFAIL,
                        message: None,
                    }
                    .into());
                }
            }
        } else {
            rm.remove_heuristic(&xid);
        }
        Ok(())
    }

    /// `xaJoin`.
    pub fn xa_join(&mut self, xid: Xid) -> Result<(), TxError> {
        let Some(tx) = self.broker.resource_manager().get(&xid) else {
            return Err(Self::not_found(&xid));
        };
        if transaction::lock(&tx).state == TxState::Suspended {
            return Err(XaError::new(
                xa_code::XAER_PROTO,
                format!(
                    "Cannot join tx, it is suspended {}",
                    transaction::xid_string(&xid)
                ),
            )
            .into());
        }
        // Artemis joins a prepared branch, taking work into it after its
        // prepare, and joins over the session's own transaction, which is
        // then lost. Both are protocol errors (as `xaResume` refuses the
        // second).
        if transaction::lock(&tx).state == TxState::Prepared {
            return Err(XaError::new(
                xa_code::XAER_PROTO,
                format!(
                    "Cannot join tx, it is prepared {}",
                    transaction::xid_string(&xid)
                ),
            )
            .into());
        }
        if self.tx.as_ref().is_some_and(|t| !Arc::ptr_eq(t, &tx)) {
            return Err(XaError::new(
                xa_code::XAER_PROTO,
                format!(
                    "Cannot join tx, session is currently doing work in a transaction {}",
                    transaction::xid_string(&xid)
                ),
            )
            .into());
        }
        self.tx = Some(tx);
        Ok(())
    }

    /// `xaResume`.
    pub fn xa_resume(&mut self, xid: Xid) -> Result<(), TxError> {
        if let Some(current) = &self.tx {
            let x = transaction::lock(current).xid.clone();
            return Err(XaError::new(
                xa_code::XAER_PROTO,
                format!(
                    "Cannot resume, session is currently doing work in a transaction {}",
                    x.as_ref().map(transaction::xid_string).unwrap_or_default()
                ),
            )
            .into());
        }
        let Some(tx) = self.broker.resource_manager().get(&xid) else {
            return Err(Self::not_found(&xid));
        };
        {
            let mut t = transaction::lock(&tx);
            if t.state != TxState::Suspended {
                return Err(XaError::new(
                    xa_code::XAER_PROTO,
                    format!(
                        "Cannot resume transaction, it is not suspended {}",
                        transaction::xid_string(&xid)
                    ),
                )
                .into());
            }
            t.state = TxState::Active;
        }
        self.tx = Some(tx);
        Ok(())
    }

    /// `xaSuspend`.
    pub fn xa_suspend(&mut self) -> Result<(), TxError> {
        let Some(tx) = &self.tx else {
            return Err(XaError::new(
                xa_code::XAER_PROTO,
                "Cannot suspend, session is not doing work in a transaction ",
            )
            .into());
        };
        let mut t = transaction::lock(tx);
        match t.state {
            TxState::Suspended => {
                let x = t
                    .xid
                    .as_ref()
                    .map(transaction::xid_string)
                    .unwrap_or_default();
                Err(XaError::new(
                    xa_code::XAER_PROTO,
                    format!("Cannot suspend, transaction is already suspended {x}"),
                )
                .into())
            }
            TxState::Active => {
                t.state = TxState::Suspended;
                drop(t);
                self.tx = None;
                Ok(())
            }
            _ => Err(BrokerError::internal("Can only suspend active transaction").into()),
        }
    }

    /// `xaFailed`: after a failover the branch can only roll back.
    pub fn xa_failed(&mut self, xid: Xid) {
        let rm = self.broker.resource_manager();
        let tx = rm.get(&xid).unwrap_or_else(|| {
            // `newTransaction(xid)`: with the session's timeout.
            let tx = self.new_tx(Some(xid.clone()));
            rm.put(xid, tx.clone());
            tx
        });
        let effective = transaction::lock(&tx).is_effective();
        if effective {
            self.tx = None;
        } else {
            transaction::lock(&tx).mark_rollback_only(&BrokerError::new(
                ErrorType::GenericException,
                "Can't commit as a Failover happened during the operation",
            ));
            self.tx = Some(tx);
        }
    }

    /// `xaGetTimeout`: the session's timeout, or the resource manager's
    /// when it has none (`XAResource.getTransactionTimeout`; Artemis always
    /// answers the resource manager's).
    pub fn xa_timeout(&self) -> i32 {
        match self.timeout_seconds {
            -1 => self.broker.resource_manager().timeout_seconds(),
            t => t,
        }
    }

    /// `xaSetTimeout`.
    pub fn xa_set_timeout(&mut self, timeout_seconds: i32) {
        // 0 is the resource manager's default (`XAResource
        // .setTransactionTimeout`); Artemis takes it as no time at all, so
        // every branch times out at the reaper's next scan.
        let timeout_seconds = if timeout_seconds == 0 {
            -1
        } else {
            timeout_seconds
        };
        self.timeout_seconds = timeout_seconds;
        if let Some(tx) = &self.tx {
            transaction::lock(tx).timeout_seconds = timeout_seconds;
        }
    }

    /// `ServerSessionImpl.createConsumer`. `sink` makes the consumer's
    /// delivery sink once its queue is known.
    pub async fn create_consumer(
        &mut self,
        consumer_id: i64,
        queue_name: &str,
        filter: Option<String>,
        priority: i32,
        browse_only: bool,
        sink: impl FnOnce(&Queue) -> Arc<dyn DeliverySink>,
    ) -> Result<()> {
        self.audit().consumer(
            consumer_id,
            queue_name,
            filter.as_deref(),
            priority,
            browse_only,
            None,
        );
        let post_office = self.broker.post_office();
        post_office.plugins().check(|p| {
            p.before_create_consumer(consumer_id, queue_name, filter.as_deref(), browse_only)
        })?;
        let name = queue_name_of(queue_name);
        let queue = post_office
            .queue(name)
            .ok_or_else(|| BrokerError::no_such_queue(name))?;
        let check = if browse_only {
            CheckType::Browse
        } else {
            CheckType::Consume
        };
        let address = queue.config().address.clone();
        if let Err(e) = self.security_check(&address, Some(name), check) {
            // The pre-FQQN syntax (ARTEMIS-592): a security setting matching
            // exactly `address.queue` still applies. Artemis appends the name
            // as the client gave it, so an FQQN never matches.
            let exact = format!("{address}.{queue_name}");
            match self.broker.security() {
                Some(s) if s.contains_exact_match(&exact) => {
                    self.security_check(&exact, Some(name), check)?
                }
                _ => return Err(e),
            }
        }
        let filter_string = filter.clone().filter(|f| !f.trim().is_empty());
        let filter = post_office.filters().create(filter.as_deref())?;
        // Management closed the session (`closeSessionWithID`) while its
        // protocol still holds it.
        if self.closed {
            return Err(BrokerError::consumer_on_closed_session(queue_name));
        }
        // A session-local ID identifies one consumer. Reusing it would leave
        // the first registered on its queue, reachable by nothing.
        if self.consumers.contains_key(&consumer_id) {
            return Err(BrokerError::new(
                ErrorType::IllegalState,
                format!("Consumer {consumer_id} already exists on the session"),
            ));
        }
        let c = queue.config();
        let id = self.broker.next_consumer_id();
        // Its deliveries go through the audit log's message logger, which
        // can be turned on while it consumes.
        let audited = Arc::new(crate::audit::AuditedSink {
            inner: sink(&queue),
            subject: self.auth.subject.clone(),
            remote: self.conn.remote_address().to_owned(),
            queue: queue.name().to_string(),
            plugins: post_office.plugins().clone(),
            consumer: Default::default(),
        });
        let sink: Arc<dyn DeliverySink> = audited.clone();
        let metrics = Arc::new(ConsumerMetrics::default());
        let consumer = Arc::new(ConsumerEntry {
            id: consumer_id,
            sequential_id: id,
            session: self.name.clone(),
            queue: queue.clone(),
            filter: filter_string.clone(),
            browse_only,
            priority,
            created: crate::message::now_millis(),
            metrics: metrics.clone(),
            sink: sink.clone(),
        });
        let _ = audited.consumer.set(Arc::downgrade(&consumer));
        // A browse-only consumer is not bound by max-consumers. The limit is
        // checked and the slot reserved atomically here, so two sessions
        // racing to the last slot cannot both be admitted.
        let effective_max = if browse_only { -1 } else { c.max_consumers };
        match queue.add_consumer(
            ConsumerRegistration {
                id,
                client_id: consumer_id,
                sink: sink.clone(),
                filter,
                priority,
                browse_only,
                pre_acknowledge: self.pre_acknowledge,
                started: self.started,
                metrics: metrics.clone(),
            },
            effective_max,
        ) {
            crate::queue::Admission::Added => {}
            crate::queue::Admission::Full => {
                return Err(BrokerError::max_consumer_limit_reached(&c.address, &c.name));
            }
            // Deleted since it was looked up.
            crate::queue::Admission::Deleted => {
                return Err(BrokerError::no_such_queue(&c.name));
            }
        }
        self.entry.add_consumer(consumer.clone());
        self.broker.registry().consumer_created();
        post_office
            .plugins()
            .each(|p| p.after_create_consumer(&consumer));
        if !browse_only {
            // CONSUMER_CREATED: the address, or the FQQN the client named.
            let c = queue.config();
            let address = if queue_name.contains("::") {
                queue_name.to_owned()
            } else {
                c.address.to_string()
            };
            let props = self.consumer_props(consumer_id, &queue, filter_string.as_deref());
            let validated = self.entry.validated_user.clone();
            let cert = self.conn.security_info().cert_subject_dn().to_owned();
            self.broker
                .post_office()
                .notify(NotificationType::ConsumerCreated, move |n| {
                    let mut p = vec![(hdr::ADDRESS, string(Some(&address)))];
                    p.extend(props.head(n));
                    p.push((hdr::USER, props.user.clone()));
                    p.push((hdr::VALIDATED_USER, string(validated.as_deref())));
                    p.push((hdr::CERT_SUBJECT_DN, string(Some(&cert))));
                    p.push((hdr::REMOTE_ADDRESS, string(Some(&props.remote))));
                    p.push((hdr::SESSION_NAME, string(Some(&props.session))));
                    if let Some(f) = &props.filter {
                        p.push((hdr::FILTERSTRING, string(Some(f))));
                    }
                    p.extend(props.tail());
                    p
                });
        }
        self.consumers.insert(
            consumer_id,
            ServerConsumer {
                id,
                queue,
                browse_only,
                metrics,
                filter: filter_string,
            },
        );
        Ok(())
    }

    /// `ServerConsumerImpl.close`: what it was delivering goes back to the
    /// queue.
    pub async fn close_consumer(&mut self, consumer_id: i64, failed: bool) {
        let Some(c) = self.consumers.remove(&consumer_id) else {
            tracing::debug!(consumer_id, "closing an unknown consumer");
            return;
        };
        let plugins = self.broker.post_office().plugins().clone();
        let entry = self.entry.remove_consumer(consumer_id);
        if let Some(e) = &entry {
            plugins.each(|p| p.before_close_consumer(e, failed));
        }
        c.queue.remove_consumer(c.id, failed).await;
        if let Some(e) = &entry {
            plugins.each(|p| p.after_close_consumer(e, failed));
        }
        if !c.browse_only {
            let address = c.queue.config().address.to_string();
            let props = self.consumer_props(consumer_id, &c.queue, c.filter.as_deref());
            self.broker
                .post_office()
                .notify(NotificationType::ConsumerClosed, move |n| {
                    let head = props.head(n);
                    let mut p = vec![(hdr::ADDRESS, string(Some(&address)))];
                    p.extend(head.iter().take(2).cloned());
                    p.push((hdr::FILTERSTRING, string(props.filter.as_deref())));
                    p.extend(head.into_iter().skip(2));
                    p.push((hdr::USER, props.user.clone()));
                    p.push((hdr::REMOTE_ADDRESS, string(Some(&props.remote))));
                    p.push((hdr::SESSION_NAME, string(Some(&props.session))));
                    p.extend(props.tail());
                    p
                });
        }
    }

    /// `PrefixUtil.getPrefix`: the acceptor prefix `name` starts with.
    pub fn prefix_of(&self, name: &str) -> Option<&str> {
        self.conn
            .prefixes()
            .iter()
            .find(|(p, _)| name.starts_with(p.as_str()))
            .map(|(p, _)| p.as_str())
    }

    /// `checkAutoCreate` for `address` (which may be a fully qualified
    /// queue name) without its acceptor prefix. `None` for the routing
    /// type means the caller does not know it, which counts as existing.
    pub fn check_auto_create(
        &self,
        address: &str,
        routing_type: Option<RoutingType>,
    ) -> Result<crate::postoffice::AutoCreate> {
        let address = self.remove_prefix(address);
        self.broker
            .post_office()
            .check_auto_create(address, routing_type, self.creator())
    }

    /// Grants a consumer credits later, from outside the session: `-1` for
    /// no flow control.
    pub fn credit_granter(&self, consumer_id: i64) -> Option<impl FnOnce(i32) + Send + use<>> {
        let c = self.consumers.get(&consumer_id)?;
        let (queue, id) = (c.queue.clone(), c.id);
        Some(move |credits| queue.credits(id, credits))
    }

    /// See [`ClientConnection::strip_prefix`].
    pub fn strip_prefix<'a>(&self, name: &'a str) -> (&'a str, Option<RoutingType>) {
        self.conn.strip_prefix(name)
    }

    /// `ServerSessionImpl.removePrefix`.
    pub fn remove_prefix<'a>(&self, name: &'a str) -> &'a str {
        self.strip_prefix(name).0
    }

    /// `createQueue`'s prefix handling: the address's prefix picks the
    /// routing type; address and name lose their prefixes.
    pub fn unprefix_queue(&self, spec: &mut QueueSpec) {
        let (address, t) = self.strip_prefix(&spec.address);
        if let Some(t) = t {
            spec.routing_type = Some(t);
        }
        spec.address = address.into();
        spec.name = self.remove_prefix(&spec.name).into();
    }

    /// `ServerSessionImpl.createAddress`. A prefix on the address names
    /// the routing type (`getAddressAndRoutingType`).
    pub fn create_address(
        &mut self,
        address: &str,
        mut types: RoutingTypes,
        auto_created: bool,
    ) -> Result<()> {
        if crate::audit::base_enabled() {
            // EnumSet order.
            let names: Vec<&str> = [RoutingType::Multicast, RoutingType::Anycast]
                .into_iter()
                .filter(|t| types.contains(*t))
                .map(|t| t.name())
                .collect();
            self.audit()
                .address(&self.broker, address, &names.join(","), auto_created);
        }
        let (address, prefixed) = self.strip_prefix(address);
        if let Some(t) = prefixed {
            types = RoutingTypes::of(t);
        }
        self.security_check(address, None, CheckType::CreateAddress)?;
        self.broker
            .post_office()
            .add_or_update_address(address, types, auto_created, false)
            .map(|_| ())
    }

    /// `ServerSessionImpl.createQueue`.
    pub fn create_queue(&mut self, mut spec: QueueSpec) -> Result<Queue> {
        self.audit().queue(&spec, false);
        // The user must be allowed to create the queue, and the address too
        // if the queue's creation would create or extend it.
        self.security_check(&spec.address, Some(&spec.name), create_check(spec.durable))?;
        self.check_address_creation(&spec)?;
        spec.user = self.validated_user.clone();
        let temporary = spec.temporary;
        let queue = self.broker.post_office().create_queue(spec, false)?;
        if temporary {
            self.conn.add_temp_queue(queue.name().clone());
        }
        Ok(queue)
    }

    /// The address permission a queue's creation needs when it would
    /// create its address or add the queue's routing type to it: whenever
    /// the post office would (the address settings, the queue's own
    /// `auto_create_address`, or a temporary queue), not only with
    /// `auto-create-addresses`.
    fn check_address_creation(&self, spec: &QueueSpec) -> Result<()> {
        let post_office = self.broker.post_office();
        let settings = post_office.settings(&spec.address);
        let routing_type = spec
            .routing_type
            .unwrap_or(settings.default_queue_routing_type);
        let creates = settings.auto_create_addresses
            || spec.auto_create_address == Some(true)
            || spec.temporary;
        if creates
            && post_office
                .address_info(&spec.address)
                .is_none_or(|i| !i.routing_types.contains(routing_type))
        {
            self.security_check(&spec.address, Some(&spec.name), CheckType::CreateAddress)?;
        }
        Ok(())
    }

    /// `createSharedQueue`: creates the queue, or takes the one there
    /// (`ignoreIfExists`) if it has the same address and filter. Only the
    /// address loses its prefix. As in `ActiveMQServerImpl`, a non-durable
    /// shared queue is temporary and transient (it goes with its last
    /// consumer), and the address is created whatever
    /// `auto-create-addresses` says.
    pub fn create_shared_queue(&mut self, mut spec: QueueSpec) -> Result<()> {
        self.audit().queue(&spec, true);
        spec.address = self.remove_prefix(&spec.address).into();
        self.security_check(&spec.address, Some(&spec.name), create_check(spec.durable))?;
        spec.user = self.validated_user.clone();
        spec.temporary = !spec.durable;
        spec.transient = !spec.durable;
        spec.auto_created = false;
        spec.auto_create_address = Some(true);
        self.check_address_creation(&spec)?;
        let po = self.broker.post_office();
        let (name, address, filter) = (
            spec.name.clone(),
            spec.address.clone(),
            spec.filter_string.clone(),
        );
        if !po.queue_query(&name).exists {
            match po.create_queue(spec, false) {
                Ok(_) => return Ok(()),
                // Made meanwhile by another subscriber: checked below.
                Err(e) if e.kind == ErrorType::QueueExists => {}
                Err(e) => return Err(e),
            }
        }
        let existing = po.queue_query(&name);
        if existing.address != address {
            return Err(BrokerError::new(
                ErrorType::InvalidTransientQueueUse,
                format!("AMQ229082: Queue {name} already exists on another subscription"),
            ));
        }
        if existing.filter_string != filter {
            return Err(BrokerError::new(
                ErrorType::InvalidTransientQueueUse,
                format!("AMQ229083: Queue {name} has a different filter than requested"),
            ));
        }
        Ok(())
    }

    /// `ServerSessionImpl.deleteQueue`.
    pub async fn delete_queue(&mut self, name: &str) -> Result<()> {
        self.delete_queue_with(name, true).await
    }

    /// `deleteQueue(name, checkSecurity)`: without the check, the session's
    /// user need not be allowed to delete the queue or its address.
    pub async fn delete_queue_with(&mut self, name: &str, check_security: bool) -> Result<()> {
        self.audit().delete_queue(name);
        let post_office = self.broker.post_office();
        let name = queue_name_of(self.remove_prefix(name));
        let queue = post_office
            .queue(name)
            .ok_or_else(|| BrokerError::no_such_queue(name))?;
        let address = queue.config().address.clone();
        let check = if queue.is_durable() {
            CheckType::DeleteDurableQueue
        } else {
            CheckType::DeleteNonDurableQueue
        };
        if check_security {
            self.security_check(&address, Some(name), check)?;
        }
        let durable = post_office.delete_queue_reporting(name, true).await?;
        self.conn.remove_temp_queue(name);
        // `destroyQueue(forceAutoDeleteAddress)`: a client's delete takes an
        // auto-created address along whatever `auto-delete-addresses` says,
        // if the user may delete it.
        // The queue is gone whatever happens to its address: a user who
        // may not delete the address keeps it, and is not told the delete
        // failed (Artemis's refusal escapes to the client).
        if post_office.address_auto_deletable(&address, durable)
            && (!check_security
                || self
                    .security_check(&address, None, CheckType::DeleteAddress)
                    .is_ok())
        {
            post_office.remove_address(&address);
        }
        Ok(())
    }

    /// `ServerSessionImpl.executeQueueQuery`, without the acceptor's
    /// prefix. The management address is a queue that exists, with no
    /// consumer or message count (-1), as `ActiveMQServerImpl.queueQuery`
    /// has it: the JMS client sending to it then creates nothing.
    pub fn queue_query(&self, name: &str) -> QueueQueryResult {
        let name = self.remove_prefix(name);
        let mut r = self.broker.post_office().queue_query(name);
        if !r.exists && crate::postoffice::queue_name_of(name) == self.broker.management().address()
        {
            r.exists = true;
            r.consumer_count = -1;
            r.message_count = -1;
        }
        r
    }

    /// `ServerSessionImpl.executeBindingQuery`, without the acceptor's
    /// prefix.
    pub fn binding_query(&self, address: &str, new_fqqn: bool) -> BindingQueryResult {
        self.broker
            .post_office()
            .binding_query(self.remove_prefix(address), new_fqqn)
    }

    /// `newTransaction`: a transaction of the caller's own, apart from the
    /// session's.
    pub fn new_transaction(&self) -> TxRef {
        self.new_tx(None)
    }

    /// Commits a transaction of the caller's own; a rollback-only one rolls
    /// back and fails instead.
    pub fn commit_tx(&mut self, tx: &TxRef) -> Result<()> {
        let ending = crate::audit::ending(&transaction::lock(tx));
        let result = transaction::lock(tx).commit(true);
        self.audit_ended(ending, tx, result.is_ok());
        match result {
            Ok(outcome) => self.finish(outcome, true),
            Err(failed) => {
                let (e, outcome) = *failed;
                self.finish(outcome, false)?;
                Err(e)
            }
        }
    }

    /// The audit log's messages for a transaction that has ended.
    fn audit_ended(&self, ending: Option<crate::audit::Ending>, tx: &TxRef, committed: bool) {
        if let Some(ending) = ending {
            crate::audit::ended(self.who(), ending, &transaction::lock(tx), committed);
        }
    }

    /// The acknowledged message `message_id` of this session's consumer
    /// `consumer`, to keep with it if a transaction rolls back.
    pub fn kept(&self, consumer: i64, message_id: i64) -> Option<Kept> {
        let c = self.consumers.get(&consumer)?;
        Some(Kept {
            consumer: c.id,
            queue: c.queue.id(),
            message_id,
        })
    }

    /// Rolls back a transaction of the caller's own, except that the
    /// acknowledged messages `keep` names (consumer ID, message ID) stay
    /// with their consumers as delivered, counted once more
    /// (`ProtonTransactionRefsOperation`).
    pub fn rollback_tx_keeping(&mut self, tx: &TxRef, keep: &[(i64, i64)]) -> Result<()> {
        let keep: Vec<Kept> = keep
            .iter()
            .filter_map(|(consumer, message)| self.kept(*consumer, *message))
            .collect();
        self.rollback_tx_kept(tx, &keep)
    }

    /// [`rollback_tx_keeping`](Self::rollback_tx_keeping), with deliveries
    /// of any session's consumers.
    pub fn rollback_tx_kept(&mut self, tx: &TxRef, keep: &[Kept]) -> Result<()> {
        let kept = take_kept(tx, keep);
        back_to_delivering(kept);
        self.rollback_tx(tx)
    }

    /// Commits a transaction of the caller's own; if the commit rolls it
    /// back instead (it was rollback-only, or a duplicate ID refused it),
    /// the acknowledged messages `keep` names stay with their consumers as
    /// delivered, as they would on a rollback the client asked for.
    pub fn commit_tx_kept(&mut self, tx: &TxRef, keep: &[Kept]) -> Result<()> {
        let kept = take_kept(tx, keep);
        let ending = crate::audit::ending(&transaction::lock(tx));
        let result = transaction::lock(tx).commit(true);
        self.audit_ended(ending, tx, result.is_ok());
        match result {
            Ok(mut outcome) => {
                outcome
                    .acked
                    .extend(kept.into_iter().map(|(_, q, r)| (q, r)));
                self.finish(outcome, true)
            }
            Err(failed) => {
                let (e, outcome) = *failed;
                back_to_delivering(kept);
                self.finish(outcome, false)?;
                Err(e)
            }
        }
    }

    /// Rolls back a transaction of the caller's own.
    pub fn rollback_tx(&mut self, tx: &TxRef) -> Result<()> {
        let ending = crate::audit::ending(&transaction::lock(tx));
        let outcome = transaction::lock(tx).rollback()?;
        self.audit_ended(ending, tx, false);
        self.finish(outcome, false)
    }

    /// Deletes a journal record as part of `tx` (`deleteMapRecordTx`).
    pub fn delete_record_in(&self, tx: &TxRef, record: i64) -> Result<()> {
        let Some(s) = self.storage() else {
            return Ok(());
        };
        let mut t = transaction::lock(tx);
        s.delete_record_tx(t.id, record).map_err(io_error)?;
        t.persistent = true;
        Ok(())
    }

    /// Adds `id` to a duplicate-ID cache as part of `tx`
    /// (`DuplicateIDCache.addToCache(id, tx)`).
    pub fn add_duplicate_in(
        &self,
        tx: &TxRef,
        cache: &crate::duplicate::CacheRef,
        id: Vec<u8>,
    ) -> Result<()> {
        let record = self.broker.post_office().ids().next();
        let mut t = transaction::lock(tx);
        let c = crate::duplicate::lock(cache);
        c.store_tx(t.id, &id, record).map_err(io_error)?;
        t.persistent |= c.is_persistent();
        drop(c);
        t.duplicates.push(crate::duplicate::PendingId {
            cache: cache.clone(),
            id,
            record,
        });
        Ok(())
    }

    /// Removes `id` from a duplicate-ID cache as part of `tx`
    /// (`DuplicateIDCache.deleteFromCache(id, tx)`).
    pub fn remove_duplicate_in(
        &self,
        tx: &TxRef,
        cache: &crate::duplicate::CacheRef,
        id: &[u8],
    ) -> Result<bool> {
        let mut t = transaction::lock(tx);
        let mut c = crate::duplicate::lock(cache);
        let (removed, persistent) = c.remove_in_tx(id, t.id).map_err(io_error)?;
        t.persistent |= persistent;
        Ok(removed)
    }

    /// `ServerSessionImpl.commit`: commits the current transaction (a
    /// rollback-only one rolls back and fails instead) and starts the next.
    pub fn commit(&mut self) -> Result<()> {
        let tx = self.tx.take();
        if !self.xa {
            self.tx = Some(self.new_tx(None));
        }
        let Some(tx) = tx else {
            return Ok(());
        };
        let ending = crate::audit::ending(&transaction::lock(&tx));
        let result = transaction::lock(&tx).commit(true);
        self.audit_ended(ending, &tx, result.is_ok());
        match result {
            Ok(outcome) => self.finish(outcome, true),
            Err(failed) => {
                let (e, outcome) = *failed;
                self.finish(outcome, false)?;
                Err(e)
            }
        }
    }

    /// `ServerSessionImpl.rollback`.
    pub async fn rollback(&mut self, last_as_delivered: bool, failed: bool) {
        let tx = match self.tx.take() {
            Some(tx) => tx,
            None => self.new_tx(None),
        };
        if let Err(e) = self.do_rollback(failed, last_as_delivered, &tx).await {
            tracing::warn!(session = %self.name, "rollback: {e}");
        }
        if !self.xa {
            self.tx = Some(self.new_tx(None));
        }
    }

    /// `doRollback`: takes back what this session's consumers are
    /// delivering and rolls the transaction back, returning both to the
    /// queues.
    async fn do_rollback(
        &mut self,
        failed: bool,
        last_as_delivered: bool,
        tx: &TxRef,
    ) -> Result<(), BrokerError> {
        let was_started = self.started;
        let mut cancelled = Vec::new();
        for c in self.consumers.values() {
            if c.browse_only {
                continue;
            }
            let refs = c
                .queue
                .cancel_delivering(c.id, last_as_delivered, failed)
                .await;
            cancelled.extend(refs.into_iter().map(|r| (c.queue.clone(), r)));
        }
        let ending = crate::audit::ending(&transaction::lock(tx));
        let result = {
            let mut t = transaction::lock(tx);
            // What was delivered after a transaction already rolled back
            // (timed out) goes back on its own.
            if t.state == TxState::RolledBack {
                Ok(Outcome::default())
            } else {
                t.rollback()
            }
        };
        if result.is_ok() {
            self.audit_ended(ending, tx, false);
        }
        let (mut outcome, result) = match result {
            Ok(o) => (o, Ok(())),
            Err(e) => (Outcome::default(), Err(e)),
        };
        outcome.cancel.extend(cancelled);
        let finished = self.finish(outcome, false);
        if was_started && !failed {
            for c in self.consumers.values() {
                c.queue.set_started(c.id, true).await;
            }
        }
        result.and(finished)
    }

    /// `ServerSessionImpl.start` and `stop`.
    pub async fn set_started(&mut self, started: bool) {
        self.started = started;
        for c in self.consumers.values() {
            c.queue.set_started(c.id, started).await;
        }
    }

    /// `ServerSessionImpl.doClose`. A failed client's transactions roll back
    /// unless prepared; a clean close rolls back only a local transaction,
    /// leaving XA branches to the transaction manager. Then the consumers
    /// close.
    pub async fn close(&mut self, failed: bool) {
        if self.closed {
            return;
        }
        self.closed = true;
        self.blocked.cancel();
        let plugins = self.broker.post_office().plugins().clone();
        plugins.each(|p| p.before_close_session(&self.entry, failed));
        // `setStarted(false)` first: what the rollbacks give back is not
        // delivered again to the consumers about to close.
        self.set_started(false).await;
        if failed {
            for tx in [self.tx.take(), self.pending_tx.take()]
                .into_iter()
                .flatten()
            {
                let (xid, outcome) = {
                    let mut t = transaction::lock(&tx);
                    (t.xid.clone(), t.try_rollback())
                };
                if let Some(outcome) = outcome {
                    if let Err(e) = self.finish(outcome, false) {
                        tracing::warn!(session = %self.name, "AMQ222246: Unable to rollback on close: {e}");
                    }
                    if let Some(xid) = xid {
                        self.broker.resource_manager().remove_own(&xid, &tx);
                    }
                }
            }
        } else if self
            .tx
            .as_ref()
            .is_some_and(|t| transaction::lock(t).xid.is_none())
        {
            self.rollback(false, false).await;
        }
        let ids: Vec<i64> = self.consumers.keys().copied().collect();
        for id in ids {
            self.close_consumer(id, failed).await;
        }
        self.broker.remove_session_metadata(&self.name);
        self.entry.clear_producers();
        self.conn.remove_session(&self.entry);
        session_notification(
            &self.broker,
            &self.conn,
            &self.entry,
            NotificationType::SessionClosed,
        );
        plugins.each(|p| p.after_close_session(&self.entry, failed));
    }

    /// What `CONSUMER_CREATED` and `CONSUMER_CLOSED` say of a consumer.
    fn consumer_props(
        &self,
        consumer_id: i64,
        queue: &Queue,
        filter: Option<&str>,
    ) -> ConsumerProps {
        ConsumerProps {
            queue: queue.name().to_string(),
            routing_name: crate::postoffice::routing_name(queue).to_string(),
            consumer_count: queue.consumer_count(),
            user: string(self.username()),
            remote: self.conn.remote_address().to_owned(),
            session: self.name.clone(),
            filter: filter.map(str::to_owned),
            client_id: self.conn.client_id(),
            consumer_id,
        }
    }
}

/// The parts of a consumer notification.
struct ConsumerProps {
    queue: String,
    /// `binding.getRoutingName()`.
    routing_name: String,
    consumer_count: i32,
    user: saranga_buffer::PropertyValue,
    remote: String,
    session: String,
    filter: Option<String>,
    client_id: Option<String>,
    consumer_id: i64,
}

impl ConsumerProps {
    /// Cluster name, routing name, distance and consumer count.
    fn head(
        &self,
        n: &crate::notifications::Notifier,
    ) -> Vec<(&'static str, saranga_buffer::PropertyValue)> {
        use saranga_buffer::PropertyValue as V;
        vec![
            (
                hdr::CLUSTER_NAME,
                string(Some(&n.cluster_name(&self.queue))),
            ),
            (hdr::ROUTING_NAME, string(Some(&self.routing_name))),
            (hdr::DISTANCE, V::Int(0)),
            (hdr::CONSUMER_COUNT, V::Int(self.consumer_count)),
        ]
    }

    /// The client ID, if any, and the consumer's ID.
    fn tail(&self) -> Vec<(&'static str, saranga_buffer::PropertyValue)> {
        let mut p = Vec::new();
        if let Some(c) = &self.client_id {
            p.push((hdr::CLIENT_ID, string(Some(c))));
        }
        p.push((
            hdr::CONSUMER_NAME,
            saranga_buffer::PropertyValue::Long(self.consumer_id),
        ));
        p
    }
}

/// `sendSessionNotification`, unless `suppress-session-notifications`.
fn session_notification(
    broker: &Broker,
    conn: &ClientConnection,
    entry: &SessionEntry,
    kind: NotificationType,
) {
    if broker.management().config().suppress_session_notifications {
        return;
    }
    let (connection, user, session, client_id, protocol) = (
        conn.id().to_owned(),
        entry.username.clone(),
        entry.name.clone(),
        conn.client_id(),
        conn.protocol(),
    );
    broker.post_office().notify(kind, move |n| {
        vec![
            (hdr::CONNECTION_NAME, string(Some(&connection))),
            (hdr::USER, string(user.as_deref())),
            (hdr::SESSION_NAME, string(Some(&session))),
            (hdr::CLIENT_ID, string(client_id.as_deref())),
            (hdr::PROTOCOL_NAME, string(Some(protocol))),
            (hdr::ADDRESS, string(Some(n.address()))),
            (hdr::DISTANCE, saranga_buffer::PropertyValue::Int(0)),
        ]
    });
}

impl ServerSession {}

/// The check that creating a queue of this durability needs.
/// After a send outside a transaction failed: its journal transaction is
/// rolled back and its duplicate ID taken out of the cache, so that sending
/// it again is not taken for a duplicate.
fn undo_reserved(
    own_tx: Option<(i64, bool)>,
    reserved: Option<(crate::duplicate::CacheRef, Vec<u8>, i64)>,
    storage: Option<&Storage>,
) {
    if let (Some((jtx, true)), Some(s)) = (own_tx, storage) {
        let _ = s.rollback(jtx);
    }
    if let Some((cache, id, _)) = reserved {
        crate::duplicate::lock(&cache).release(&id);
    }
}

fn create_check(durable: bool) -> CheckType {
    if durable {
        CheckType::CreateDurableQueue
    } else {
        CheckType::CreateNonDurableQueue
    }
}

/// A journal failure as the client sees it (`ActiveMQIOErrorException`).
pub(crate) fn io_error(e: saranga_journal::JournalError) -> BrokerError {
    BrokerError::new(ErrorType::IoError, e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::BrokerConfig;
    use crate::postoffice::{QueueSpec, SelectorFilters};

    #[tokio::test(flavor = "multi_thread")]
    async fn alternating_persistent_and_non_persistent_sends_keep_session_order() {
        let dir = tempfile::tempdir().unwrap();
        let file = saranga_config::BrokerConfig::parse(
            r#"<configuration xmlns="urn:activemq"><core xmlns="urn:activemq:core">
                 <persistence-enabled>true</persistence-enabled>
                 <journal-file-size>65536</journal-file-size>
               </core></configuration>"#,
        )
        .unwrap();
        let config =
            BrokerConfig::from_file_config(&file, Arc::new(SelectorFilters), dir.path()).unwrap();
        let broker = Broker::start(config).await.unwrap();

        let mut spec = QueueSpec::new("orders", "orders");
        spec.routing_type = Some(RoutingType::Anycast);
        spec.durable = true;
        spec.auto_create_address = Some(true);
        let queue = broker.post_office().create_queue(spec, false).unwrap();

        let conn = Arc::new(ClientConnection::new(
            Transport::internal("test"),
            Arc::default(),
            Vec::new(),
        ));
        let mut session = ServerSession::new(
            broker.clone(),
            conn,
            SessionOptions {
                name: "test-session".to_owned(),
                username: None,
                password: None,
                xa: false,
                auto_commit_sends: true,
                auto_commit_acks: true,
                pre_acknowledge: false,
                default_address: None,
            },
            Authenticated::default(),
        );

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Completion>();
        let completer = tokio::spawn(async move {
            while let Some(c) = rx.recv().await {
                c.wait().await.unwrap();
            }
        });

        let total = 200i32;
        for seq in 0..total {
            let mut msg = CoreMessage {
                address: Some(SimpleString::from("orders")),
                durable: seq % 2 == 0,
                ..Default::default()
            };
            msg.properties
                .insert("seq".into(), saranga_buffer::PropertyValue::Int(seq));
            session.send(msg, None).await.unwrap();
            let mut completion = session.take_completion();
            // Simulate CoreSession::respond: apply_if_written only when no
            // earlier completions are in flight, otherwise hand to completer.
            completion.apply_if_written();
            if !completion.is_empty() {
                tx.send(completion).unwrap();
            }
        }
        drop(tx);
        completer.await.unwrap();

        let refs = queue.browse().await;
        let received: Vec<i32> = refs
            .iter()
            .map(|r| match r.message.core().properties.get(&"seq".into()) {
                Some(saranga_buffer::PropertyValue::Int(v)) => *v,
                other => panic!("unexpected seq property: {other:?}"),
            })
            .collect();
        let expected: Vec<i32> = (0..total).collect();
        assert_eq!(received, expected);

        session.close(false).await;
        broker.stop().unwrap();
    }

    /// A completion whose journal write fails makes none of its queue
    /// updates and runs what undoes them (`OperationContext.onError`).
    #[tokio::test]
    async fn a_failed_write_undoes_what_its_updates_would_finish() {
        use std::sync::atomic::{AtomicBool, Ordering};
        for fails in [true, false] {
            let applied = Arc::new(AtomicBool::new(false));
            let undone = Arc::new(AtomicBool::new(false));
            let (done, pending) = Pending::new();
            let mut c = Completion::default();
            c.push(pending);
            let a = applied.clone();
            c.actions
                .push(Box::new(move || a.store(true, Ordering::SeqCst)));
            let u = undone.clone();
            c.on_failure
                .push(Box::new(move || u.store(true, Ordering::SeqCst)));
            done(match fails {
                true => Err(saranga_journal::JournalError::IllegalState("x".into())),
                false => Ok(()),
            });
            assert_eq!(c.wait().await.is_err(), fails);
            assert_eq!(applied.load(Ordering::SeqCst), !fails);
            assert_eq!(undone.load(Ordering::SeqCst), fails);
        }
    }

    /// A send whose journal transaction fails gives its duplicate ID back:
    /// the client's retry is sent, not refused as a duplicate.
    #[tokio::test]
    async fn a_send_that_fails_to_be_written_keeps_no_duplicate_id() {
        let dir = tempfile::tempdir().unwrap();
        let file = saranga_config::BrokerConfig::parse(
            r#"<configuration xmlns="urn:activemq"><core xmlns="urn:activemq:core">
                 <persistence-enabled>true</persistence-enabled>
                 <journal-file-size>65536</journal-file-size>
               </core></configuration>"#,
        )
        .unwrap();
        let config =
            BrokerConfig::from_file_config(&file, Arc::new(SelectorFilters), dir.path()).unwrap();
        let broker = Broker::start(config).await.unwrap();
        let mut spec = QueueSpec::new("q", "q");
        spec.routing_type = Some(RoutingType::Anycast);
        let queue = broker.post_office().create_queue(spec, false).unwrap();
        let conn = Arc::new(ClientConnection::new(
            Transport::internal("test"),
            Arc::default(),
            Vec::new(),
        ));
        let mut session = ServerSession::new(
            broker.clone(),
            conn,
            SessionOptions {
                name: "s".to_owned(),
                username: None,
                password: None,
                xa: false,
                auto_commit_sends: true,
                auto_commit_acks: true,
                pre_acknowledge: false,
                default_address: None,
            },
            Authenticated::default(),
        );
        let message = || {
            let mut m = CoreMessage {
                address: Some(SimpleString::from("q")),
                durable: true,
                ..Default::default()
            };
            m.properties.insert(
                "_AMQ_DUPL_ID".into(),
                saranga_buffer::PropertyValue::String("k".into()),
            );
            m
        };
        session.send(message(), None).await.unwrap();
        // The write fails: what the completion would have done is undone.
        let c = session.take_completion();
        assert!(!c.on_failure.is_empty());
        for undo in c.on_failure {
            undo();
        }
        assert_eq!(queue.message_count(), 0);
        session.send(message(), None).await.unwrap();
        session.take_completion().wait().await.unwrap();
        assert_eq!(queue.message_count(), 1, "the retry is sent");
        session.send(message(), None).await.unwrap();
        session.take_completion().wait().await.unwrap();
        assert_eq!(queue.message_count(), 1, "and is a duplicate now");
        session.close(false).await;
        broker.stop().unwrap();
    }

    /// A prepare whose record is not written leaves its branch active, as
    /// Artemis marks a branch prepared only once its record is: it is not
    /// among the prepared branches, and can be prepared again.
    #[tokio::test]
    async fn a_prepare_that_fails_to_be_written_is_not_prepared() {
        let dir = tempfile::tempdir().unwrap();
        let file = saranga_config::BrokerConfig::parse(
            r#"<configuration xmlns="urn:activemq"><core xmlns="urn:activemq:core">
                 <persistence-enabled>true</persistence-enabled>
                 <journal-file-size>65536</journal-file-size>
               </core></configuration>"#,
        )
        .unwrap();
        let config =
            BrokerConfig::from_file_config(&file, Arc::new(SelectorFilters), dir.path()).unwrap();
        let broker = Broker::start(config).await.unwrap();
        let mut spec = QueueSpec::new("q", "q");
        spec.routing_type = Some(RoutingType::Anycast);
        broker.post_office().create_queue(spec, false).unwrap();
        let conn = Arc::new(ClientConnection::new(
            Transport::internal("test"),
            Arc::default(),
            Vec::new(),
        ));
        let mut session = ServerSession::new(
            broker.clone(),
            conn,
            SessionOptions {
                name: "x".to_owned(),
                username: None,
                password: None,
                xa: true,
                auto_commit_sends: false,
                auto_commit_acks: false,
                pre_acknowledge: false,
                default_address: None,
            },
            Authenticated::default(),
        );
        let xid = Xid {
            format_id: 1,
            branch_qualifier: b"b".to_vec(),
            global_transaction_id: b"g".to_vec(),
        };
        session.xa_start(xid.clone()).unwrap();
        let m = CoreMessage {
            address: Some(SimpleString::from("q")),
            durable: true,
            ..Default::default()
        };
        session.send(m, None).await.unwrap();
        session.xa_end(xid.clone()).unwrap();
        session.take_completion().wait().await.unwrap();
        session.xa_prepare(xid.clone()).unwrap();
        let c = session.take_completion();
        for undo in c.on_failure {
            undo();
        }
        let rm = broker.resource_manager();
        assert!(rm.prepared().is_empty(), "not prepared");
        let tx = rm.get(&xid).unwrap();
        assert_eq!(transaction::lock(&tx).state, TxState::Active);
        session.xa_prepare(xid.clone()).unwrap();
        session.take_completion().wait().await.unwrap();
        assert_eq!(rm.prepared().len(), 1);
        session.xa_rollback(xid).await.unwrap();
        session.close(false).await;
        broker.stop().unwrap();
    }

    /// What reaches a transaction after the timeout reaper rolled it back
    /// is rolled back with it, as `addOperation` runs `afterRollback` on a
    /// rolled-back transaction: an acknowledgement's message is given back
    /// as a rollback gives it, a send never joins its queue, and no second
    /// record is written.
    #[tokio::test]
    async fn what_comes_after_a_rollback_is_rolled_back() {
        let broker = Broker::start(BrokerConfig::new(Arc::new(SelectorFilters)))
            .await
            .unwrap();
        let mut spec = QueueSpec::new("q", "q");
        spec.routing_type = Some(RoutingType::Anycast);
        let q = broker.post_office().create_queue(spec, false).unwrap();
        let tx = Transaction::new_ref(1, None);
        let mut t = transaction::lock(&tx);
        assert!(t.sweep_ended().is_none(), "active");
        t.state = TxState::RolledBack;
        assert!(t.sweep_ended().is_none(), "nothing came");
        let r = MessageRef::new(ServerMessage::new(CoreMessage::default()));
        t.acks.push((q.clone(), r.clone()));
        q.ref_up(&r);
        t.sends.push((q.clone(), r));
        let o = t.sweep_ended().unwrap();
        assert!(o.record.is_none() && o.add.is_empty());
        assert_eq!(o.cancel.len(), 1);
        assert!(t.sends.is_empty() && t.acks.is_empty());
        assert!(t.sweep_ended().is_none(), "swept once");
        drop(t);
        broker.stop().unwrap();
    }

    /// Records each delivery's message ID.
    #[derive(Default)]
    struct Deliveries(std::sync::Mutex<Vec<i64>>);

    impl DeliverySink for Deliveries {
        fn deliver(&self, _: i64, m: &Arc<ServerMessage>, _: i32) -> i64 {
            self.0.lock().unwrap().push(m.message_id());
            1
        }
        fn deliver_large(&self, _: i64, m: &ServerMessage, _: i64, _: i32) -> i64 {
            self.0.lock().unwrap().push(m.message_id());
            1
        }
        fn deliver_continuation(&self, _: i64, _: Vec<u8>, _: bool) -> i64 {
            1
        }
        fn chunk_size(&self) -> usize {
            1024
        }
    }

    /// The XA timeout rolls a branch back after the session found it alive
    /// and before the acknowledgement of a non-destructive queue's copy
    /// joined it: the copy is given back at once, as what reaches a
    /// rolled-back branch is (`afterRollback`), so its consumer gets the
    /// message again rather than never.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_copy_acknowledged_into_a_branch_the_timeout_ended_comes_back() {
        let broker = Broker::start(BrokerConfig::new(Arc::new(SelectorFilters)))
            .await
            .unwrap();
        let mut spec = QueueSpec::new("nd", "nd");
        spec.routing_type = Some(RoutingType::Anycast);
        spec.auto_create_address = Some(true);
        spec.non_destructive = Some(true);
        broker.post_office().create_queue(spec, false).unwrap();
        let conn = Arc::new(ClientConnection::new(
            Transport::internal("test"),
            Arc::default(),
            Vec::new(),
        ));
        let mut session = ServerSession::new(
            broker.clone(),
            conn,
            SessionOptions {
                name: "s".to_owned(),
                username: None,
                password: None,
                xa: true,
                auto_commit_sends: true,
                auto_commit_acks: false,
                pre_acknowledge: false,
                default_address: None,
            },
            Default::default(),
        );
        session
            .send(
                CoreMessage {
                    address: Some(SimpleString::from("nd")),
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        session.take_completion().wait().await.unwrap();
        let sink = Arc::new(Deliveries::default());
        let s2 = sink.clone();
        session
            .create_consumer(1, "nd", None, 0, false, move |_| s2)
            .await
            .unwrap();
        session.consumer_credits(1, -1);
        session.set_started(true).await;
        let delivered = |n: usize| {
            let sink = sink.clone();
            async move {
                tokio::time::timeout(std::time::Duration::from_secs(2), async {
                    while sink.0.lock().unwrap().len() < n {
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    }
                })
                .await
                .is_ok()
            }
        };
        assert!(delivered(1).await, "delivered");
        let id = sink.0.lock().unwrap()[0];

        let tx = session.new_tx(None);
        let (answer, answered) = tokio::sync::oneshot::channel();
        session
            .acknowledge_in_then(1, id, true, &tx, move |p, r| {
                let _ = answer.send((p, r));
            })
            .unwrap();
        let (pending, result) = answered.await.unwrap();
        // The session found the branch alive; the timeout ends it now.
        transaction::lock(&tx).state = TxState::RolledBack;
        session
            .acknowledged_in_tx(pending, Some(tx.clone()), result)
            .unwrap();
        assert!(
            transaction::lock(&tx).browsed.is_empty(),
            "the copy stayed in the ended branch"
        );
        assert!(
            delivered(2).await,
            "the consumer never gets the message again"
        );
        session.close(false).await;
        broker.stop().unwrap();
    }

    /// The same for an acknowledgement that failed holding references it
    /// took (a cumulative one whose last message was not found): in a branch
    /// the timeout ended meanwhile, they go back at once.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failed_acknowledgement_into_a_branch_the_timeout_ended_gives_back() {
        let broker = Broker::start(BrokerConfig::new(Arc::new(SelectorFilters)))
            .await
            .unwrap();
        let mut spec = QueueSpec::new("d", "d");
        spec.routing_type = Some(RoutingType::Anycast);
        spec.auto_create_address = Some(true);
        broker.post_office().create_queue(spec, false).unwrap();
        let conn = Arc::new(ClientConnection::new(
            Transport::internal("test"),
            Arc::default(),
            Vec::new(),
        ));
        let mut session = ServerSession::new(
            broker.clone(),
            conn,
            SessionOptions {
                name: "s".to_owned(),
                username: None,
                password: None,
                xa: true,
                auto_commit_sends: true,
                auto_commit_acks: false,
                pre_acknowledge: false,
                default_address: None,
            },
            Default::default(),
        );
        session
            .send(
                CoreMessage {
                    address: Some(SimpleString::from("d")),
                    ..Default::default()
                },
                None,
            )
            .await
            .unwrap();
        session.take_completion().wait().await.unwrap();
        let sink = Arc::new(Deliveries::default());
        let s2 = sink.clone();
        session
            .create_consumer(1, "d", None, 0, false, move |_| s2)
            .await
            .unwrap();
        session.consumer_credits(1, -1);
        session.set_started(true).await;
        let delivered = |n: usize| {
            let sink = sink.clone();
            async move {
                tokio::time::timeout(std::time::Duration::from_secs(2), async {
                    while sink.0.lock().unwrap().len() < n {
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    }
                })
                .await
                .is_ok()
            }
        };
        assert!(delivered(1).await, "delivered");
        let id = sink.0.lock().unwrap()[0];

        let tx = session.new_tx(None);
        let (answer, answered) = tokio::sync::oneshot::channel();
        session
            .acknowledge_in_then(1, id, true, &tx, move |p, r| {
                let _ = answer.send((p, r));
            })
            .unwrap();
        let (pending, result) = answered.await.unwrap();
        let refs = result.expect("taken");
        transaction::lock(&tx).state = TxState::RolledBack;
        let failed = session.acknowledged_in_tx(
            pending,
            Some(tx.clone()),
            Err(crate::queue::AckError { refs }),
        );
        assert!(failed.is_err());
        assert!(
            transaction::lock(&tx).acks.is_empty(),
            "the references stayed in the ended branch"
        );
        assert!(
            delivered(2).await,
            "the consumer never gets the message again"
        );
        session.close(false).await;
        broker.stop().unwrap();
    }
}
