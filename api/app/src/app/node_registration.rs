//! jobworkerp nodes registering themselves: the conductor side of
//! `jobworkerp_outbound.registry.v1.NodeRegistrationService`.
//!
//! A node is matched by name. A self-registered server keeps a
//! `jobworkerp_node` row, which tells it apart from servers added by hand or
//! by bootstrap; those are never taken over. Registrars (the processes keeping
//! a node registered) and their heartbeats are kept apart from
//! `jobworkerp_server`, whose changes reload every handler.

use crate::app::jobworkerp_server::{JobworkerpServerApp, JobworkerpServerAppImpl};
use async_trait::async_trait;
use command_utils::util::datetime::{now_millis, now_seconds};
use infra::error::UiEventHandlerError;
use infra::infra::jobworkerp_node::rdb::{
    JobworkerpNodeRepository, JobworkerpNodeRepositoryImpl, MAX_KEY_CHARS,
};
use infra::infra::jobworkerp_node::rows::{NodeRecord, RegistrarRecord};
use infra_utils::infra::rdb::UseRdbPool;
use jobworkerp_client::jobworkerp_outbound::registry::v1::{
    NodeHeartbeatRequest, NodeHeartbeatResponse, NodeKind, RegisterNodeRequest,
    RegisterNodeResponse, UnregisterNodeRequest, UnregisterNodeResponse,
};
use proto::jobworkerp_conductor::data::{JobworkerpServerData, JobworkerpServerId};
use shared::grpc_endpoint::{parse_grpc_endpoint, GrpcEndpoint};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

/// A registrar counts as alive for this many heartbeat intervals, the margin
/// the registration contract asks registries to allow.
const LIVENESS_INTERVALS: u32 = 3;

/// The longest heartbeat interval nodes accept.
const MAX_HEARTBEAT_INTERVAL_SECS: u64 = 3600;

// The version and the description are kept short, as both appear in what
// agents read about every server.
const MAX_VERSION_CHARS: usize = 64;
const MAX_DESCRIPTION_CHARS: usize = 1024;

#[derive(Debug, Clone)]
pub struct NodeRegistrationSettings {
    /// Shared by every node. Without one, no node is accepted.
    pub join_token: Option<String>,
    pub heartbeat_interval: Duration,
}

impl Default for NodeRegistrationSettings {
    fn default() -> Self {
        Self {
            join_token: None,
            heartbeat_interval: Duration::from_secs(30),
        }
    }
}

pub const JOIN_TOKEN_ENV: &str = "CONDUCTOR_JOIN_TOKEN";
pub const JOIN_TOKEN_FILE_ENV: &str = "CONDUCTOR_JOIN_TOKEN_FILE";
const HEARTBEAT_INTERVAL_ENV: &str = "CONDUCTOR_NODE_HEARTBEAT_INTERVAL_SEC";

impl NodeRegistrationSettings {
    /// Read at start-up, so a bad setting stops the conductor instead of
    /// turning every node away later.
    pub fn from_env() -> anyhow::Result<Self> {
        let var = |name: &str| std::env::var(name).ok().filter(|v| !v.trim().is_empty());
        Self::resolve(
            var(JOIN_TOKEN_ENV).as_deref(),
            var(JOIN_TOKEN_FILE_ENV).as_deref(),
            var(HEARTBEAT_INTERVAL_ENV).as_deref(),
        )
    }

    fn resolve(
        token: Option<&str>,
        token_file: Option<&str>,
        interval: Option<&str>,
    ) -> anyhow::Result<Self> {
        use anyhow::{bail, Context};
        // Both set is ambiguous; nodes treat it the same way.
        let join_token = match (token, token_file) {
            (Some(_), Some(_)) => {
                bail!("set only one of {JOIN_TOKEN_ENV} and {JOIN_TOKEN_FILE_ENV}, not both")
            }
            (Some(token), None) => Some(token.trim().to_string()),
            (None, Some(path)) => {
                let token = std::fs::read_to_string(path)
                    .with_context(|| format!("cannot read {JOIN_TOKEN_FILE_ENV} '{path}'"))?
                    .trim()
                    .to_string();
                if token.is_empty() {
                    bail!("the join token in {JOIN_TOKEN_FILE_ENV} '{path}' is empty");
                }
                Some(token)
            }
            (None, None) => None,
        };
        let heartbeat_interval = match interval {
            None => Self::default().heartbeat_interval,
            Some(value) => match value.trim().parse::<u64>() {
                Ok(seconds) if (1..=MAX_HEARTBEAT_INTERVAL_SECS).contains(&seconds) => {
                    Duration::from_secs(seconds)
                }
                _ => bail!(
                    "{HEARTBEAT_INTERVAL_ENV} must be 1 to {MAX_HEARTBEAT_INTERVAL_SECS} seconds, \
                     got '{value}'"
                ),
            },
        };
        Ok(Self {
            join_token,
            heartbeat_interval,
        })
    }

    /// Whether nodes can register at all.
    pub fn accepts_nodes(&self) -> bool {
        self.join_token.is_some()
    }

    fn liveness_millis(&self) -> i64 {
        i64::try_from((self.heartbeat_interval * LIVENESS_INTERVALS).as_millis())
            .unwrap_or(i64::MAX)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum NodeRegistrationError {
    #[error("the join token was not accepted")]
    Unauthenticated,
    /// The registration conflicts with the current state, which may change;
    /// the node retries.
    #[error("{0}")]
    Refused(String),
    #[error("{0}")]
    Invalid(String),
    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

/// How a self-registered server is kept alive.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeStatus {
    pub kind: NodeKind,
    pub version: String,
    /// Registrars whose last heartbeat is recent enough. Zero means the node
    /// stopped answering; the server is kept, as schedules may refer to it.
    pub live_registrars: u32,
    /// Latest heartbeat of any registrar (Unix milliseconds).
    pub last_heartbeat_at: Option<i64>,
}

#[async_trait]
pub trait NodeRegistrationApp: Send + Sync {
    async fn register(
        &self,
        request: &RegisterNodeRequest,
    ) -> Result<RegisterNodeResponse, NodeRegistrationError>;
    async fn heartbeat(
        &self,
        request: &NodeHeartbeatRequest,
    ) -> Result<NodeHeartbeatResponse, NodeRegistrationError>;
    async fn unregister(
        &self,
        request: &UnregisterNodeRequest,
    ) -> Result<UnregisterNodeResponse, NodeRegistrationError>;
    /// Status of every self-registered server, by server id.
    async fn node_statuses(&self) -> anyhow::Result<HashMap<JobworkerpServerId, NodeStatus>>;
    /// Status of one server; None when it did not register itself.
    async fn node_status(
        &self,
        server_id: &JobworkerpServerId,
    ) -> anyhow::Result<Option<NodeStatus>>;
}

pub struct NodeRegistrationAppImpl {
    server_app: Arc<JobworkerpServerAppImpl>,
    node_repository: JobworkerpNodeRepositoryImpl,
    settings: NodeRegistrationSettings,
    /// Registrations run one at a time: deciding whether to create, join or
    /// move a server reads state that a concurrent registration would change.
    /// It covers this process only: across conductors the unique server name
    /// still refuses a duplicate server, but two of them may each move a node.
    register_lock: tokio::sync::Mutex<()>,
}

impl NodeRegistrationAppImpl {
    pub fn new(
        server_app: Arc<JobworkerpServerAppImpl>,
        node_repository: JobworkerpNodeRepositoryImpl,
        settings: NodeRegistrationSettings,
    ) -> Self {
        Self {
            server_app,
            node_repository,
            settings,
            register_lock: tokio::sync::Mutex::new(()),
        }
    }

    pub fn accepts_nodes(&self) -> bool {
        self.settings.accepts_nodes()
    }

    /// Heartbeats at or after this time (Unix milliseconds) are recent enough.
    fn live_since(&self) -> i64 {
        now_millis().saturating_sub(self.settings.liveness_millis())
    }

    fn check_token(&self, token: &str) -> Result<(), NodeRegistrationError> {
        match &self.settings.join_token {
            Some(expected)
                if shared::secret::constant_time_eq(expected.as_bytes(), token.as_bytes()) =>
            {
                Ok(())
            }
            _ => Err(NodeRegistrationError::Unauthenticated),
        }
    }

    async fn server_id(
        &self,
        name: &str,
    ) -> Result<Option<JobworkerpServerId>, NodeRegistrationError> {
        Ok(self
            .server_app
            .find_jobworkerp_server_by_name(name, None)
            .await?
            .and_then(|server| server.id))
    }

    /// Records the node and this registrar together.
    async fn record(
        &self,
        server_id: &JobworkerpServerId,
        request: &RegisterNodeRequest,
        now: i64,
    ) -> anyhow::Result<()> {
        let repository = &self.node_repository;
        let mut tx = repository
            .db_pool()
            .begin()
            .await
            .map_err(UiEventHandlerError::DBError)?;
        repository
            .upsert_node_tx(&mut *tx, server_id, request.kind, &request.version, now)
            .await?;
        repository
            .upsert_registrar_tx(&mut *tx, server_id, &request.registrar_id, now)
            .await?;
        // A node restarted after a crash registers under a new registrar id;
        // the old ids are removed here rather than by a sweeper.
        repository
            .delete_stale_registrars_tx(
                &mut *tx,
                server_id,
                now.saturating_sub(self.settings.liveness_millis()),
            )
            .await?;
        tx.commit().await.map_err(UiEventHandlerError::DBError)?;
        Ok(())
    }

    /// Creates the server through the server app (which announces it), then
    /// records the node; if that fails the server is removed again, or it
    /// would look added by hand and refuse the node forever.
    async fn create(
        &self,
        request: &RegisterNodeRequest,
        endpoint: &GrpcEndpoint,
        now: i64,
    ) -> Result<(), NodeRegistrationError> {
        let seconds = now_seconds();
        let data = JobworkerpServerData {
            name: request.name.clone(),
            host: endpoint.host.clone(),
            port: endpoint.port.to_string(),
            ssl_enabled: endpoint.tls,
            description: request.description.clone(),
            enabled: true,
            created_at: seconds,
            updated_at: seconds,
        };
        let id = match self.server_app.create_jobworkerp_server(&data).await {
            Ok(id) => id,
            Err(e)
                if matches!(
                    e.downcast_ref::<UiEventHandlerError>(),
                    Some(UiEventHandlerError::AlreadyExists(_))
                ) =>
            {
                return Err(NodeRegistrationError::Refused(format!(
                    "server '{}' was created by another registration at the same time; retry",
                    request.name
                )));
            }
            Err(e) => return Err(e.into()),
        };
        if let Err(e) = self.record(&id, request, now).await {
            if let Err(undo) = self.server_app.delete_jobworkerp_server(&id).await {
                tracing::error!(
                    "server '{}' was created but its node could not be recorded, and removing it \
                     failed; remove it by hand so the node can register: {undo:#}",
                    request.name
                );
            }
            return Err(e.into());
        }
        Ok(())
    }

    /// Points the server at a new address, which only a node nobody else
    /// keeps alive may do: two live processes disagreeing on the address is
    /// a misconfiguration to surface, not to settle by the last writer.
    async fn relocate(
        &self,
        id: JobworkerpServerId,
        current: JobworkerpServerData,
        request: &RegisterNodeRequest,
        endpoint: &GrpcEndpoint,
        now: i64,
    ) -> Result<(), NodeRegistrationError> {
        let since = now.saturating_sub(self.settings.liveness_millis());
        let others = self
            .node_repository
            .count_other_live_registrars(&id, &request.registrar_id, since)
            .await?;
        if others > 0 {
            return Err(NodeRegistrationError::Refused(format!(
                "node '{}' is kept at {}:{} by {others} other live registrar(s)",
                request.name, current.host, current.port
            )));
        }
        let moved = JobworkerpServerData {
            host: endpoint.host.clone(),
            port: endpoint.port.to_string(),
            ssl_enabled: endpoint.tls,
            updated_at: now_seconds(),
            ..current
        };
        self.server_app
            .update_jobworkerp_server(&id, &Some(moved))
            .await?;
        // Not undone if recording fails: the move was already announced, and
        // undoing it would fail on the same database. The node retries,
        // finds the server at its address, and is recorded then; until then
        // nobody else is alive to be misjudged, as counted above.
        self.record(&id, request, now).await?;
        Ok(())
    }
}

fn validate(request: &RegisterNodeRequest) -> Result<GrpcEndpoint, NodeRegistrationError> {
    for (what, value) in [
        ("node name", &request.name),
        ("registrar id", &request.registrar_id),
    ] {
        if value.trim().is_empty() {
            return Err(NodeRegistrationError::Invalid(format!(
                "the {what} is empty"
            )));
        }
    }
    for (what, value, max) in [
        ("node name", request.name.as_str(), MAX_KEY_CHARS),
        ("registrar id", &request.registrar_id, MAX_KEY_CHARS),
        ("version", &request.version, MAX_VERSION_CHARS),
        (
            "description",
            request.description.as_deref().unwrap_or_default(),
            MAX_DESCRIPTION_CHARS,
        ),
    ] {
        // Stops counting past the limit; the request may be megabytes long.
        if value.chars().nth(max).is_some() {
            return Err(NodeRegistrationError::Invalid(format!(
                "the {what} is longer than {max} characters"
            )));
        }
    }
    parse_grpc_endpoint(&request.url).map_err(|e| {
        NodeRegistrationError::Invalid(format!("invalid node URL '{}': {e:#}", request.url))
    })
}

fn same_endpoint(data: &JobworkerpServerData, endpoint: &GrpcEndpoint) -> bool {
    data.host == endpoint.host
        && data.port == endpoint.port.to_string()
        && data.ssl_enabled == endpoint.tls
}

#[async_trait]
impl NodeRegistrationApp for NodeRegistrationAppImpl {
    async fn register(
        &self,
        request: &RegisterNodeRequest,
    ) -> Result<RegisterNodeResponse, NodeRegistrationError> {
        self.check_token(&request.join_token)?;
        let endpoint = validate(request)?;
        let _registering = self.register_lock.lock().await;
        let now = now_millis();
        let existing = self
            .server_app
            .find_jobworkerp_server_by_name(&request.name, None)
            .await?;
        match existing.and_then(|server| server.id.zip(server.data)) {
            None => self.create(request, &endpoint, now).await?,
            Some((id, data)) => {
                if self.node_repository.find_node(&id).await?.is_none() {
                    return Err(NodeRegistrationError::Refused(format!(
                        "server '{}' was not added by self-registration; rename or remove it to \
                         let the node register",
                        request.name
                    )));
                }
                if same_endpoint(&data, &endpoint) {
                    self.record(&id, request, now).await?;
                } else {
                    self.relocate(id, data, request, &endpoint, now).await?;
                }
            }
        }
        Ok(RegisterNodeResponse {
            heartbeat_interval_sec: u32::try_from(self.settings.heartbeat_interval.as_secs())
                .unwrap_or(u32::MAX)
                .max(1),
        })
    }

    async fn heartbeat(
        &self,
        request: &NodeHeartbeatRequest,
    ) -> Result<NodeHeartbeatResponse, NodeRegistrationError> {
        self.check_token(&request.join_token)?;
        let registered = match self.server_id(&request.name).await? {
            Some(id) => {
                self.node_repository
                    .touch_registrar(&id, &request.registrar_id, now_millis())
                    .await?
            }
            None => false,
        };
        Ok(NodeHeartbeatResponse { registered })
    }

    async fn unregister(
        &self,
        request: &UnregisterNodeRequest,
    ) -> Result<UnregisterNodeResponse, NodeRegistrationError> {
        self.check_token(&request.join_token)?;
        if let Some(id) = self.server_id(&request.name).await? {
            self.node_repository
                .delete_registrar(&id, &request.registrar_id)
                .await?;
        }
        Ok(UnregisterNodeResponse {})
    }

    async fn node_statuses(&self) -> anyhow::Result<HashMap<JobworkerpServerId, NodeStatus>> {
        let since = self.live_since();
        let mut statuses: HashMap<JobworkerpServerId, NodeStatus> = self
            .node_repository
            .find_nodes()
            .await?
            .into_iter()
            .map(|node| (node.jobworkerp_server_id, NodeStatus::of(node)))
            .collect();
        for registrar in self.node_repository.find_registrars().await? {
            // Registrars of a removed server have no node and are ignored.
            if let Some(status) = statuses.get_mut(&registrar.jobworkerp_server_id) {
                status.count(&registrar, since);
            }
        }
        Ok(statuses)
    }

    async fn node_status(
        &self,
        server_id: &JobworkerpServerId,
    ) -> anyhow::Result<Option<NodeStatus>> {
        let Some(node) = self.node_repository.find_node(server_id).await? else {
            return Ok(None);
        };
        let since = self.live_since();
        let mut status = NodeStatus::of(node);
        for registrar in self.node_repository.find_registrars_of(server_id).await? {
            status.count(&registrar, since);
        }
        Ok(Some(status))
    }
}

impl NodeStatus {
    fn of(node: NodeRecord) -> Self {
        Self {
            kind: NodeKind::try_from(node.kind).unwrap_or(NodeKind::Unspecified),
            version: node.version,
            live_registrars: 0,
            last_heartbeat_at: None,
        }
    }

    fn count(&mut self, registrar: &RegistrarRecord, live_since: i64) {
        if registrar.last_heartbeat_at >= live_since {
            self.live_registrars += 1;
        }
        self.last_heartbeat_at = self
            .last_heartbeat_at
            .max(Some(registrar.last_heartbeat_at));
    }
}

#[cfg(test)]
mod settings_tests {
    use super::*;
    use std::io::Write;

    fn resolve(
        token: Option<&str>,
        token_file: Option<&str>,
        interval: Option<&str>,
    ) -> anyhow::Result<NodeRegistrationSettings> {
        NodeRegistrationSettings::resolve(token, token_file, interval)
    }

    #[test]
    fn without_a_token_no_node_is_accepted() {
        let settings = resolve(None, None, None).unwrap();
        assert_eq!(settings.join_token, None);
        assert_eq!(settings.heartbeat_interval, Duration::from_secs(30));
    }

    #[test]
    fn the_token_is_given_as_a_value_or_in_a_file() {
        assert_eq!(
            resolve(Some("secret"), None, None)
                .unwrap()
                .join_token
                .as_deref(),
            Some("secret")
        );
        let mut file = tempfile::NamedTempFile::new().unwrap();
        writeln!(file, "from-file").unwrap();
        let path = file.path().to_str().unwrap();
        assert_eq!(
            resolve(None, Some(path), None)
                .unwrap()
                .join_token
                .as_deref(),
            Some("from-file")
        );
    }

    #[test]
    fn the_token_must_be_given_once_and_be_readable() {
        let both = resolve(Some("a"), Some("/nonexistent"), None).unwrap_err();
        assert!(format!("{both:#}").contains("not both"), "{both:#}");
        let missing = resolve(None, Some("/nonexistent/token"), None).unwrap_err();
        assert!(
            format!("{missing:#}").contains("/nonexistent/token"),
            "{missing:#}"
        );
        let empty = tempfile::NamedTempFile::new().unwrap();
        let blank = resolve(None, Some(empty.path().to_str().unwrap()), None).unwrap_err();
        assert!(format!("{blank:#}").contains("empty"), "{blank:#}");
    }

    #[test]
    fn the_heartbeat_interval_is_a_positive_number_of_seconds_up_to_an_hour() {
        for (value, seconds) in [("5", 5), ("3600", 3600)] {
            assert_eq!(
                resolve(None, None, Some(value)).unwrap().heartbeat_interval,
                Duration::from_secs(seconds)
            );
        }
        for bad in ["0", "-1", "soon", "3601"] {
            assert!(resolve(None, None, Some(bad)).is_err(), "{bad}");
        }
    }
}
