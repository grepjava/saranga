//! The security store: authenticates clients and checks what they may do
//! against the security settings. Ported from `SecurityStoreImpl`.
//!
//! Successful and failed logins are cached for
//! `security-invalidation-interval` under a hash of the credentials, and
//! granted permissions under the user and check type, as Artemis does. The
//! caches are bounded by `authentication-cache-size` and
//! `authorization-cache-size`; when full, the oldest entry goes (Artemis's
//! Caffeine cache evicts by frequency and recency instead).

use std::collections::{HashMap, HashSet};
use std::hash::Hash;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use saranga_config::{CheckType, HierarchicalRepository, Role, SecuritySetting};
use sha2::{Digest, Sha256};

use crate::audit;
use crate::jaas::Subject;
use crate::manager::{CERT_SUBJECT_DN_UNAVAILABLE, ConnectionInfo, SecurityManager};

/// `ActiveMQSecurityException`: the message, with its `AMQ` ID, that
/// clients receive.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct SecurityError(pub String);

/// Who a session is, for permission checks (`SecurityAuth`).
#[derive(Debug, Clone, Default)]
pub struct SecurityAuth {
    pub username: Option<String>,
    pub password: Option<String>,
    pub connection: Arc<ConnectionInfo>,
    /// The subject the connection authenticated as
    /// (`RemotingConnection.getSubject`), named in error messages when the
    /// client gave no user name.
    pub subject: Option<Arc<Subject>>,
    /// A management caller (`ManagementRemotingConnection`), such as a
    /// web login guarded by `ArtemisRbacMBeanServerBuilder`: without a user
    /// name and password, its subject is authorized as it is.
    pub management: bool,
    /// [`SecurityAuth::credential_key`], worked out once.
    pub credential: std::sync::OnceLock<String>,
}

impl SecurityAuth {
    /// The authentication cache's key for these credentials, which the
    /// authorization cache keys its grants by. Made once: the fields do not
    /// change after a session starts.
    pub fn credential_key(&self) -> &str {
        self.credential.get_or_init(|| {
            authentication_cache_key(
                self.username.as_deref(),
                self.password.as_deref(),
                &self.connection,
            )
        })
    }
}

/// A successful authentication.
#[derive(Debug, Clone, Default)]
pub struct Authenticated {
    /// The user the security manager validated, `None` when security is
    /// disabled.
    pub validated_user: Option<String>,
    pub subject: Option<Arc<Subject>>,
}

/// The settings of [`SecurityStore`], from `broker.xml`.
#[derive(Debug, Clone)]
pub struct SecurityStoreConfig {
    pub enabled: bool,
    pub invalidation_interval: Duration,
    pub authentication_cache_size: usize,
    pub authorization_cache_size: usize,
    pub cluster_user: String,
    pub cluster_password: String,
}

impl SecurityStoreConfig {
    pub fn from_broker(config: &saranga_config::BrokerConfig) -> Self {
        Self {
            enabled: config.security_enabled,
            invalidation_interval: Duration::from_millis(
                config.security_invalidation_interval.max(0) as u64,
            ),
            authentication_cache_size: config.authentication_cache_size.max(0) as usize,
            authorization_cache_size: config.authorization_cache_size.max(0) as usize,
            cluster_user: config.cluster_user.clone(),
            cluster_password: config.cluster_password.clone(),
        }
    }
}

enum ClusterCheck {
    Valid,
    Invalid,
    Ignore,
}

/// Counts of successes and failures, as the management API reports them.
#[derive(Debug, Default)]
pub struct SecurityCounters {
    pub authentication_success: AtomicU64,
    pub authentication_failure: AtomicU64,
    pub authorization_success: AtomicU64,
    pub authorization_failure: AtomicU64,
}

/// A refused login or permission, as management notifications report it
/// (`SECURITY_AUTHENTICATION_VIOLATION`, `SECURITY_PERMISSION_VIOLATION`).
#[derive(Debug, Clone)]
pub enum Violation {
    Authentication {
        user: Option<String>,
        cert_subject_dn: String,
        /// As `RemotingConnection.getRemoteAddress` prints it.
        remote_address: String,
    },
    Permission {
        /// Without a queue name.
        address: String,
        check: CheckType,
        /// `getCaller`.
        user: String,
    },
}

/// Told of each [`Violation`].
pub type ViolationListener = Arc<dyn Fn(Violation) + Send + Sync>;

/// Invoked when re-authentication during an authorization check fails for a
/// non-management connection (`ARTEMIS-6380`): receives `(username, connection_id)`.
pub type ReauthenticationFailureListener = Arc<dyn Fn(Option<&str>, &str) + Send + Sync>;

pub struct SecurityStore {
    /// The broker's notifications (`notificationService`).
    violations: RwLock<Option<ViolationListener>>,
    /// Hook to close a connection when re-authentication fails (`ARTEMIS-6380`).
    reauthentication_failure: RwLock<Option<ReauthenticationFailureListener>>,
    config: SecurityStoreConfig,
    repository: RwLock<HierarchicalRepository<SecuritySetting>>,
    manager: Arc<dyn SecurityManager>,
    /// Credentials hash -> the subject, or `None` for a refused login.
    authentication_cache: Option<TtlCache<String, Option<Arc<Subject>>>>,
    /// `user.CHECK` -> addresses (or FQQNs) granted.
    authorization_cache: Option<TtlCache<String, HashSet<String>>>,
    /// Bumped, under `authorization_lock`, each time the granted
    /// permissions are forgotten: a check caches its grant only if the
    /// settings it read have not changed since.
    authorization_generation: AtomicU64,
    authorization_lock: Mutex<()>,
    pub counters: SecurityCounters,
}

impl SecurityStore {
    pub fn new(
        config: SecurityStoreConfig,
        repository: HierarchicalRepository<SecuritySetting>,
        manager: Arc<dyn SecurityManager>,
    ) -> Self {
        let (enabled, ttl) = (config.enabled, config.invalidation_interval);
        Self {
            authentication_cache: (enabled && config.authentication_cache_size > 0)
                .then(|| TtlCache::new(config.authentication_cache_size, ttl)),
            authorization_cache: (enabled && config.authorization_cache_size > 0)
                .then(|| TtlCache::new(config.authorization_cache_size, ttl)),
            authorization_generation: AtomicU64::new(0),
            authorization_lock: Mutex::new(()),
            config,
            repository: RwLock::new(repository),
            manager,
            counters: SecurityCounters::default(),
            violations: RwLock::default(),
            reauthentication_failure: RwLock::default(),
        }
    }

    /// Who hears of refused logins and permissions.
    pub fn set_violation_listener(&self, listener: ViolationListener) {
        *self.violations.write().unwrap_or_else(|e| e.into_inner()) = Some(listener);
    }

    /// Registers a hook called when re-authentication fails during an
    /// authorization check on a non-management connection with a connection ID.
    pub fn on_reauthentication_failure(&self, listener: ReauthenticationFailureListener) {
        *self
            .reauthentication_failure
            .write()
            .unwrap_or_else(|e| e.into_inner()) = Some(listener);
    }

    fn reauthentication_failed(&self, user: Option<&str>, connection_id: &str) {
        let listener = self
            .reauthentication_failure
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(l) = listener {
            l(user, connection_id);
        }
    }

    fn violation(&self, v: Violation) {
        let listener = self
            .violations
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(l) = listener {
            l(v);
        }
    }

    /// `authenticationFailed`: the notification.
    fn authentication_failed(&self, user: Option<&str>, connection: &ConnectionInfo) {
        self.violation(Violation::Authentication {
            user: user.map(str::to_owned),
            cert_subject_dn: connection.cert_subject_dn().to_owned(),
            remote_address: connection.remote_address.trim_start_matches('/').to_owned(),
        });
    }

    pub fn is_enabled(&self) -> bool {
        self.config.enabled
    }

    pub fn manager(&self) -> &Arc<dyn SecurityManager> {
        &self.manager
    }

    /// `HierarchicalRepository.containsExactMatch` on the security settings.
    pub fn contains_exact_match(&self, m: &str) -> bool {
        self.repository
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .contains_exact_match(m)
    }

    /// Replaces the security settings, as a configuration reload does, and
    /// forgets granted permissions (`onChange`).
    pub fn set_repository(&self, repository: HierarchicalRepository<SecuritySetting>) {
        *self.repository.write().unwrap_or_else(|e| e.into_inner()) = repository;
        self.invalidate_authorization_cache();
    }

    /// `addMatch` on the security settings (management's
    /// `addSecuritySettings`): granted permissions are forgotten.
    pub fn add_match(&self, address_match: &str, setting: SecuritySetting) -> Result<(), String> {
        self.repository
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .add_match(address_match, setting)
            .map_err(|e| e.to_string())?;
        self.invalidate_authorization_cache();
        Ok(())
    }

    /// `removeMatch` on the security settings.
    pub fn remove_match(&self, address_match: &str) {
        self.repository
            .write()
            .unwrap_or_else(|e| e.into_inner())
            .remove_match(address_match);
        self.invalidate_authorization_cache();
    }

    /// Every security setting's match with its roles.
    pub fn entries(&self) -> Vec<(String, Vec<Role>)> {
        self.repository
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .entries()
            .into_iter()
            .map(|(m, s)| (m, s.roles.clone()))
            .collect()
    }

    /// The match whose roles apply to `address` ([`Self::roles`]), if one
    /// does.
    pub fn matching(&self, address: &str) -> Option<String> {
        self.repository
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .named_matches(address)
            .into_iter()
            .next()
            .map(|(m, _)| m)
    }

    /// `getMatch`: the roles of the most specific setting for `address`.
    pub fn roles(&self, address: &str) -> Vec<Role> {
        self.repository
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .get_most_specific(address)
            .map(|s| s.roles.clone())
            .unwrap_or_default()
    }

    /// `getAuthenticationCacheSize`.
    pub fn authentication_cache_size(&self) -> usize {
        self.authentication_cache.as_ref().map_or(0, TtlCache::len)
    }

    /// `getAuthorizationCacheSize`.
    pub fn authorization_cache_size(&self) -> usize {
        self.authorization_cache.as_ref().map_or(0, TtlCache::len)
    }

    pub fn invalidate_authorization_cache(&self) {
        if let Some(c) = &self.authorization_cache {
            let _guard = self
                .authorization_lock
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            self.authorization_generation.fetch_add(1, Ordering::AcqRel);
            c.clear();
        }
    }

    pub fn invalidate_authentication_cache(&self) {
        if let Some(c) = &self.authentication_cache {
            c.clear();
        }
    }

    /// `checkClusterCredentials`: the cluster user logs in with the cluster
    /// password only, and never with the default password.
    fn check_cluster_credentials(
        &self,
        user: Option<&str>,
        password: Option<&str>,
    ) -> ClusterCheck {
        use saranga_config::BrokerConfig as B;
        if user == Some(B::DEFAULT_CLUSTER_USER) && password == Some(B::DEFAULT_CLUSTER_PASSWORD) {
            ClusterCheck::Invalid
        } else if user == Some(self.config.cluster_user.as_str()) {
            if password == Some(self.config.cluster_password.as_str()) {
                ClusterCheck::Valid
            } else {
                ClusterCheck::Invalid
            }
        } else {
            ClusterCheck::Ignore
        }
    }

    /// Whether these are the cluster credentials, the only ones a
    /// `CLUSTER_CONNECT` takes when security is on.
    pub fn is_cluster_user(&self, user: Option<&str>, password: Option<&str>) -> bool {
        !self.config.enabled
            || matches!(
                self.check_cluster_credentials(user, password),
                ClusterCheck::Valid
            )
    }

    /// `authenticate`: the user these credentials validate as. Fails with
    /// `AMQ229031` when they do not.
    pub fn authenticate(
        &self,
        user: Option<&str>,
        password: Option<&str>,
        connection: &ConnectionInfo,
    ) -> Result<Authenticated, SecurityError> {
        if !self.config.enabled {
            return Ok(Authenticated::default());
        }
        match self.check_cluster_credentials(user, password) {
            ClusterCheck::Valid => {
                self.counters
                    .authentication_success
                    .fetch_add(1, Ordering::Relaxed);
                return Ok(Authenticated {
                    validated_user: user.map(str::to_owned),
                    subject: None,
                });
            }
            ClusterCheck::Invalid => {
                self.counters
                    .authentication_failure
                    .fetch_add(1, Ordering::Relaxed);
                self.authentication_failed(user, connection);
                let e = unable_to_validate(connection, user, None);
                audit_failed_authentication(connection, &e);
                return Err(e);
            }
            ClusterCheck::Ignore => {}
        }

        let key = authentication_cache_key(user, password, connection);
        let cached = self.authentication_cache.as_ref().and_then(|c| c.get(&key));
        let (subject, validated_user) = match cached {
            Some(subject) => {
                let user = subject
                    .as_deref()
                    .and_then(|s| self.manager.user_from_subject(s));
                (subject, user)
            }
            None => match self.manager.authenticate(user, password, connection) {
                Ok(subject) => {
                    let subject = subject.map(Arc::new);
                    if self.has_user_principal(subject.as_deref()) {
                        if let Some(c) = &self.authentication_cache {
                            c.put(key, subject.clone());
                        }
                        let user = subject
                            .as_deref()
                            .and_then(|s| self.manager.user_from_subject(s));
                        (subject, user)
                    } else {
                        (subject, None)
                    }
                }
                Err(e) => {
                    tracing::debug!("Skipping authentication cache due to exception: {}", e.0);
                    (None, None)
                }
            },
        };
        let Some(validated_user) = validated_user else {
            self.counters
                .authentication_failure
                .fetch_add(1, Ordering::Relaxed);
            self.authentication_failed(user, connection);
            let e = unable_to_validate(connection, user, Some(connection.cert_subject_dn()));
            tracing::warn!("AMQ222216: Security problem while authenticating: {e}");
            audit_failed_authentication(connection, &e);
            return Err(e);
        };
        if audit::resource_enabled() {
            audit::resource(audit::fill(
                "AMQ601715: User {} successfully authenticated on connection {}",
                &[
                    &audit::caller(subject.as_deref(), Some(&connection.remote_address)),
                    connection.connection_id.as_deref().unwrap_or("null"),
                ],
            ));
        }
        self.counters
            .authentication_success
            .fetch_add(1, Ordering::Relaxed);
        Ok(Authenticated {
            validated_user: Some(validated_user),
            subject,
        })
    }

    /// `authenticate` for a management call made with no user and no
    /// password on a management connection: the subject the call runs as
    /// (`SecurityManagerShim.currentSubject()`, the web console's or
    /// Jolokia's user) is taken as authenticated.
    pub fn authenticate_as(
        &self,
        subject: Arc<Subject>,
        connection: &ConnectionInfo,
    ) -> Authenticated {
        if !self.config.enabled {
            return Authenticated::default();
        }
        let validated_user = self.manager.user_from_subject(&subject);
        if audit::resource_enabled() {
            audit::resource(audit::fill(
                "AMQ601715: User {} successfully authenticated on connection {}",
                &[
                    &audit::caller(Some(&subject), Some(&connection.remote_address)),
                    connection.connection_id.as_deref().unwrap_or("null"),
                ],
            ));
        }
        self.counters
            .authentication_success
            .fetch_add(1, Ordering::Relaxed);
        Authenticated {
            validated_user,
            subject: Some(subject),
        }
    }

    /// `validateExpectedUserPrincipal`: a subject must name its user.
    fn has_user_principal(&self, subject: Option<&Subject>) -> bool {
        match subject {
            None => true,
            Some(s) => {
                let ok = s.user().is_some();
                if !ok {
                    tracing::warn!(
                        "AMQ224141: Illegal implementation(s) of java.security.Principal returned from LoginModule:  {:?}",
                        s.principals()
                    );
                }
                ok
            }
        }
    }

    /// `getSessionSubject`: the subject a session's credentials log in as,
    /// whether or not security is enabled.
    pub fn session_subject(&self, auth: &SecurityAuth) -> Option<Arc<Subject>> {
        self.subject_for_authorization(auth)
    }

    /// `getSubjectForAuthorization`: the cached subject for the session's
    /// credentials, or a fresh login.
    fn subject_for_authorization(&self, auth: &SecurityAuth) -> Option<Arc<Subject>> {
        if auth.management && auth.username.is_none() && auth.password.is_none() {
            return auth.subject.clone();
        }
        let key = auth.credential_key().to_owned();
        if let Some(cached) = self.authentication_cache.as_ref().and_then(|c| c.get(&key)) {
            return cached;
        }
        // A login may take network round trips (LDAP, OIDC, Kubernetes):
        // a permission check made on a runtime worker (a session's send)
        // hands the worker's other tasks on meanwhile.
        let login = off_the_workers(|| {
            self.manager.authenticate(
                auth.username.as_deref(),
                auth.password.as_deref(),
                &auth.connection,
            )
        });
        match login {
            Ok(subject) => {
                let subject = subject.map(Arc::new);
                if let Some(c) = &self.authentication_cache {
                    c.put(key, subject.clone());
                }
                subject
            }
            Err(e) => {
                tracing::debug!("Skipping authentication cache due to exception: {}", e.0);
                None
            }
        }
    }

    /// `hasPermission`: false also when the session's login no longer
    /// succeeds.
    pub fn has_permission(
        &self,
        address: &str,
        queue: Option<&str>,
        check: CheckType,
        auth: &SecurityAuth,
    ) -> bool {
        self.permission(address, queue, check, auth)
            .unwrap_or(false)
    }

    /// `hasPermission`, with `AMQ229031` when the session's credentials no
    /// longer log in: the subject is looked up (and the login made again
    /// once its cache entry has gone) before any granted permission is,
    /// so that a login that stopped working stops at once.
    fn permission(
        &self,
        address: &str,
        queue: Option<&str>,
        check: CheckType,
        auth: &SecurityAuth,
    ) -> Result<bool, SecurityError> {
        if !self.config.enabled {
            return Ok(true);
        }
        let user = auth.username.as_deref();
        match self.check_cluster_credentials(user, auth.password.as_deref()) {
            ClusterCheck::Valid => return Ok(true),
            ClusterCheck::Invalid => return Ok(false),
            ClusterCheck::Ignore => {}
        }
        // A user may log in at first and later, once the cached subject has
        // gone, not (removed, or a token expired): then authorization would
        // always fail, and it is an authentication failure.
        let Some(subject) = self.subject_for_authorization(auth) else {
            self.counters
                .authentication_failure
                .fetch_add(1, Ordering::Relaxed);
            self.authentication_failed(user, &auth.connection);
            let e = unable_to_validate(
                &auth.connection,
                user,
                Some(auth.connection.cert_subject_dn()),
            );
            tracing::warn!("AMQ222216: Security problem while authenticating: {e}");
            audit_failed_authentication(&auth.connection, &e);
            if !auth.management
                && let Some(conn_id) = auth.connection.connection_id.as_deref()
            {
                self.reauthentication_failed(user, conn_id);
            }
            return Err(e);
        };
        let bare_address = saranga_config::extract_address_name(address);
        let bare_queue = queue.map(extract_queue_name);
        let fqqn = bare_queue.map(|q| format!("{bare_address}::{q}"));
        let target = fqqn.as_deref().unwrap_or(bare_address);

        if let (Some(_), Some(cache)) = (user, &self.authorization_cache)
            && with_cache_key(check, auth, |key| {
                cache.test(key, |granted| granted.contains(target))
            })
        {
            return Ok(true);
        }

        // Read before the roles: a change after it keeps this check's grant
        // out of the cache.
        let generation = self.authorization_generation.load(Ordering::Acquire);
        let roles = {
            let repo = self.repository.read().unwrap_or_else(|e| e.into_inner());
            let setting = match &fqqn {
                Some(f) if repo.contains_exact_match(f) => repo.get_most_specific(f),
                _ => repo.get_most_specific(bare_address),
            };
            setting.map(|s| s.roles.clone()).unwrap_or_default()
        };
        let validated = self.manager.authorize(&subject, &roles, check, target);
        if validated && let (Some(_), Some(cache)) = (user, &self.authorization_cache) {
            let _guard = self
                .authorization_lock
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if self.authorization_generation.load(Ordering::Acquire) == generation {
                cache.update(authorization_cache_key(check, auth), |set| {
                    set.get_or_insert_with(HashSet::new)
                        .insert(target.to_owned());
                });
            }
        }
        Ok(validated)
    }

    /// `check`: `has_permission`, or `AMQ229032`/`AMQ229213`.
    pub fn check(
        &self,
        address: &str,
        queue: Option<&str>,
        check: CheckType,
        auth: &SecurityAuth,
    ) -> Result<(), SecurityError> {
        if !self.config.enabled {
            return Ok(());
        }
        if self.permission(address, queue, check, auth)? {
            self.counters
                .authorization_success
                .fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }
        self.counters
            .authorization_failure
            .fetch_add(1, Ordering::Relaxed);
        let bare_address = saranga_config::extract_address_name(address);
        let caller = self.caller(auth);
        self.violation(Violation::Permission {
            address: bare_address.to_owned(),
            check,
            user: caller.clone(),
        });
        let e = SecurityError(match queue.map(extract_queue_name) {
            None => format!(
                "AMQ229032: User: {caller} does not have permission='{check}' on address {bare_address}"
            ),
            Some(q) => format!(
                "AMQ229213: User: {caller} does not have permission='{check}' for queue {q} on address {bare_address}"
            ),
        });
        if audit::base_enabled() {
            audit::base(audit::fill(
                "AMQ601264: User {} gets security check failure, reason = {}",
                &[
                    &audit::caller(
                        auth.subject.as_deref(),
                        Some(&auth.connection.remote_address),
                    ),
                    &e.0,
                ],
            ));
        }
        Err(e)
    }

    /// `getCaller`: the user name given, or the subject's user.
    fn caller(&self, auth: &SecurityAuth) -> String {
        auth.username
            .clone()
            .or_else(|| {
                auth.subject
                    .as_deref()
                    .and_then(|s| self.manager.user_from_subject(s))
            })
            .unwrap_or_else(|| "null".to_owned())
    }
}

/// `CompositeAddress.extractQueueName`.
fn extract_queue_name(name: &str) -> &str {
    match name.find("::") {
        Some(i) => &name[i + 2..],
        None => name,
    }
}

fn unable_to_validate(
    connection: &ConnectionInfo,
    user: Option<&str>,
    cert_dn: Option<&str>,
) -> SecurityError {
    // RemotingConnection.getRemoteAddress: SocketAddressUtil.toString,
    // without InetSocketAddress's leading slash.
    let remote = if connection.remote_address.is_empty() {
        "null"
    } else {
        connection.remote_address.trim_start_matches('/')
    };
    SecurityError(format!(
        "AMQ229031: Unable to validate user from {remote}. Username: {}; SSL certificate subject DN: {}",
        user.unwrap_or("null"),
        cert_dn.unwrap_or("null")
    ))
}

/// `createAuthenticationCacheKey`: SHA-256 of what decides a login's subject
/// (user, password, certificate subject, realm and SASL identity), in hex.
///
/// Each field goes in as whether it is there and its length, then its
/// bytes, so a missing field and an empty one (`GuestLoginModule` with
/// `credentialsInvalidate` tells them apart) never share a key, and neither
/// do fields whose bytes run together differently. Artemis hashes the bytes
/// with a separator only, so there they do.
fn authentication_cache_key(
    user: Option<&str>,
    password: Option<&str>,
    connection: &ConnectionInfo,
) -> String {
    fn field(md: &mut Sha256, value: Option<&[u8]>) {
        match value {
            Some(v) => {
                md.update([1]);
                md.update((v.len() as u64).to_be_bytes());
                md.update(v);
            }
            None => md.update([0]),
        }
    }
    let mut md = Sha256::new();
    field(&mut md, user.map(str::as_bytes));
    field(&mut md, password.map(str::as_bytes));
    let dn = connection.cert_subject_dn();
    field(
        &mut md,
        (dn != CERT_SUBJECT_DN_UNAVAILABLE).then_some(dn.as_bytes()),
    );
    field(
        &mut md,
        connection.security_domain.as_deref().map(str::as_bytes),
    );
    let principals = connection
        .sasl_principals
        .as_ref()
        .map(|p| format!("{p:?}"));
    field(&mut md, principals.as_deref().map(str::as_bytes));
    // The certificate itself, not only its subject: a login module may bind
    // the login to the certificate, and another one with
    // the same subject must not reuse it.
    let cert = connection
        .certificates
        .as_deref()
        .and_then(|c| c.first())
        .map(|c| Sha256::digest(&c.der));
    field(&mut md, cert.as_ref().map(|d| d.as_slice()));
    saranga_config::bytes_to_hex(&md.finalize())
}

/// `createAuthorizationCacheKey`: a grant holds for the login it was made
/// for, so the key is that login's credentials as the authentication cache
/// keys them (user, password or token, realm, certificate, SASL identity),
/// not the user name a client gives: with a token login, two tokens under
/// one name can have different roles.
fn write_authorization_cache_key(key: &mut String, check: CheckType, auth: &SecurityAuth) {
    key.push_str(auth.credential_key());
    key.push('.');
    key.push_str(check.name());
}

fn authorization_cache_key(check: CheckType, auth: &SecurityAuth) -> String {
    let mut key = String::new();
    write_authorization_cache_key(&mut key, check, auth);
    key
}

/// [`authorization_cache_key`] made in a buffer kept for the thread, for a
/// lookup each message makes.
fn with_cache_key<R>(check: CheckType, auth: &SecurityAuth, f: impl FnOnce(&str) -> R) -> R {
    thread_local! {
        static KEY: std::cell::RefCell<String> = const { std::cell::RefCell::new(String::new()) };
    }
    KEY.with_borrow_mut(|key| {
        key.clear();
        write_authorization_cache_key(key, check, auth);
        f(key)
    })
}

/// A bounded map whose entries expire a fixed time after they were written.
/// Runs `f`, which may block, so that it does not hold up a multi-thread
/// runtime's worker (`block_in_place`); elsewhere (no runtime, a
/// current-thread one, a blocking thread) it just runs.
fn off_the_workers<T>(f: impl FnOnce() -> T) -> T {
    match tokio::runtime::Handle::try_current() {
        Ok(h) if h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(f)
        }
        _ => f(),
    }
}

struct TtlCache<K, V> {
    capacity: usize,
    ttl: Duration,
    entries: Mutex<HashMap<K, (Instant, V)>>,
}

impl<K: Eq + Hash + Clone, V: Clone> TtlCache<K, V> {
    fn new(capacity: usize, ttl: Duration) -> Self {
        Self {
            capacity,
            ttl,
            entries: Mutex::new(HashMap::new()),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<K, (Instant, V)>> {
        self.entries.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The entries held, expired ones not yet evicted included
    /// (`estimatedSize`).
    fn len(&self) -> usize {
        self.lock().len()
    }

    /// Whether the live entry for `key` passes `test`, which sees it in place.
    fn test<Q>(&self, key: &Q, test: impl FnOnce(&V) -> bool) -> bool
    where
        K: std::borrow::Borrow<Q>,
        Q: Hash + Eq + ?Sized,
    {
        let mut entries = self.lock();
        match entries.get(key) {
            Some((at, v)) if at.elapsed() < self.ttl => test(v),
            Some(_) => {
                entries.remove(key);
                false
            }
            None => false,
        }
    }

    fn get(&self, key: &K) -> Option<V> {
        let mut entries = self.lock();
        match entries.get(key) {
            Some((at, v)) if at.elapsed() < self.ttl => Some(v.clone()),
            Some(_) => {
                entries.remove(key);
                None
            }
            None => None,
        }
    }

    fn put(&self, key: K, value: V) {
        let mut entries = self.lock();
        self.make_room(&mut entries, &key);
        entries.insert(key, (Instant::now(), value));
    }

    /// Changes the live value under `key` (`None` if absent or expired),
    /// keeping its write time if it was live.
    /// The value is taken out and put back, not copied: a login's set of
    /// granted addresses grows in place (Artemis adds to its set), rather
    /// than costing a copy of the whole set at each grant.
    fn update(&self, key: K, f: impl FnOnce(&mut Option<V>)) {
        let mut entries = self.lock();
        let live = entries
            .remove(&key)
            .filter(|(at, _)| at.elapsed() < self.ttl);
        let was_live = live.is_some();
        let (at, mut value) = match live {
            Some((at, v)) => (at, Some(v)),
            None => (Instant::now(), None),
        };
        f(&mut value);
        if let Some(v) = value {
            if !was_live {
                self.make_room(&mut entries, &key);
            }
            entries.insert(key, (at, v));
        }
    }

    fn make_room(&self, entries: &mut HashMap<K, (Instant, V)>, key: &K) {
        if entries.contains_key(key) || entries.len() < self.capacity {
            return;
        }
        entries.retain(|_, (at, _)| at.elapsed() < self.ttl);
        while entries.len() >= self.capacity {
            let Some(oldest) = entries
                .iter()
                .min_by_key(|(_, (at, _))| *at)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            entries.remove(&oldest);
        }
    }

    fn clear(&self) {
        self.lock().clear();
    }
}

/// `userFailedAuthenticationInAudit`: the failure, for no subject, from the
/// connection's address.
fn audit_failed_authentication(connection: &ConnectionInfo, e: &SecurityError) {
    if audit::resource_enabled() {
        audit::resource(audit::fill(
            "AMQ601716: User {} failed authentication on connection {}, reason: {}",
            &[
                &audit::caller(None, Some(&connection.remote_address)),
                connection.connection_id.as_deref().unwrap_or("null"),
                &e.0,
            ],
        ));
    }
}

#[cfg(test)]
mod tests;
