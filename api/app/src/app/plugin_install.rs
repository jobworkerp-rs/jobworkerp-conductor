//! Installing plugins from the plugin registry on the jobworkerp servers conductor manages:
//! reading the registry, judging each server, fetching and checking the plugin files, sending
//! them to the servers' PluginService, and recording what is wanted and how each operation went.

mod artifact;
mod compatibility;
mod facts;
pub mod model;
mod named;
mod operation;
mod registry;
mod report;
mod settings;
mod work_dir;

pub use model::Trust;
pub use named::{
    NamedCatalog, NamedCatalogRequest, NamedCheckReport, NamedInstallReport, NamedInstallRequest,
    NamedJudgment, NamedOperationList, NamedOperationRequest, NamedPluginCheck,
    NamedPluginCheckRequest, NamedPluginOperation, NamedServerStatus, NamedStatusReport,
    NamedUninstallReport, NamedUninstallRequest,
};
pub use report::*;
pub use settings::PluginInstallSettings;

use crate::app::jobworkerp_server::{JobworkerpServerApp, JobworkerpServerAppImpl};
use crate::app::safe_fetch::{ClientLimits, SafeFetcher};
use crate::app::server_names;
use crate::app::server_operation::{
    error_message, failed_precondition, invalid_argument, locate, not_found, runtime_error,
    Located, OperableServer,
};
use anyhow::{Context, Result};
use async_trait::async_trait;
use command_utils::util::datetime::now_millis;
use compatibility::{resolve_version, VersionError};
use futures::future::{join_all, try_join_all};
use infra::error::UiEventHandlerError;
use infra::infra::plugin_install::rdb::{
    NewOperation, PluginInstallRepository, PluginInstallRepositoryImpl,
};
use jobworkerp_client::client::plugin::PluginInstallSpec;
use model::{Artifact, Catalog, CatalogPlugin, CatalogVersion, ServerFacts, ServerProbe, Verdict};
use operation::{InstallGroup, Operations};
use proto::jobworkerp_conductor::data::{
    JobworkerpServerData, JobworkerpServerId, PluginOperation, PluginOperationAction,
    PluginOperationId, PluginOperationSource, PluginOperationStatus, ServerInstalledPlugin,
    ServerPlugin,
};
use registry::Registry;
use shared::validation::validate_cron_scheduler_servers;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{watch, Semaphore};
use work_dir::WorkDir;

/// Fetches of plugin files running at once in this process.
const FETCHES_AT_ONCE: usize = 2;
/// The most characters of a plugin id, as jobworkerp takes them.
const MAX_PLUGIN_ID_CHARS: usize = 64;

/// The one fetcher for the registry and the plugin files, whoever asked (an admin or an
/// agent): the URLs come from the configured registry, not from the caller.
pub fn fetcher(settings: &PluginInstallSettings) -> anyhow::Result<SafeFetcher> {
    let limits = ClientLimits {
        https_only: !settings.allow_private,
        ..ClientLimits::default()
    };
    if settings.allow_private {
        SafeFetcher::new(limits)
    } else {
        SafeFetcher::public_only(limits)
    }
}

#[async_trait]
pub trait PluginInstallApp: Send + Sync + 'static {
    /// The plugins of the registry, read again when `refresh`.
    async fn list_catalog(&self, refresh: bool) -> Result<Arc<Catalog>>;
    /// Whether the plugin can be installed on each server. NOT_FOUND for a plugin or version
    /// the registry lacks, or a server that does not exist.
    async fn check(&self, request: PluginCheckRequest) -> Result<CheckReport>;
    /// Starts installing on every target, or on none: when one cannot be judged, is
    /// incompatible, or has warnings that are not accepted, the judgment is returned instead.
    async fn install(&self, request: InstallRequest) -> Result<InstallReport>;
    /// Starts removing the plugin from the servers; a disabled server is refused.
    async fn uninstall(&self, request: UninstallRequest) -> Result<Vec<PluginOperationId>>;
    /// Every registered server when `server_ids` is empty.
    async fn server_statuses(
        &self,
        server_ids: Vec<JobworkerpServerId>,
    ) -> Result<Vec<ServerPluginStatus>>;
    async fn operations(&self, query: OperationQuery) -> Result<Vec<PluginOperation>>;

    // The same with servers named, for agents. A name that is not registered is NOT_FOUND for
    // the whole call; operations are recorded as the agent's.

    /// The registry without the files' URLs.
    async fn list_catalog_named(&self, request: NamedCatalogRequest) -> Result<NamedCatalog>;
    /// [`Self::check`] with a plugin; [`Self::server_statuses`] without one.
    async fn check_by_name(&self, request: NamedPluginCheckRequest) -> Result<NamedPluginCheck>;
    async fn install_by_name(&self, request: NamedInstallRequest) -> Result<NamedInstallReport>;
    /// Never forced: an agent must not break the workers that use the runner.
    async fn uninstall_by_name(
        &self,
        request: NamedUninstallRequest,
    ) -> Result<NamedUninstallReport>;
    async fn operations_by_name(
        &self,
        request: NamedOperationRequest,
    ) -> Result<NamedOperationList>;
}

/// The background upkeep of the plugin operations of a running process.
pub struct Maintenance {
    stop: watch::Sender<bool>,
    task: tokio::task::JoinHandle<()>,
    operations: Arc<Operations>,
}

impl Maintenance {
    /// Stops the upkeep and ends this process's unfinished operations as interrupted.
    pub async fn stop(self) {
        let _ = self.stop.send(true);
        let _ = self.task.await;
        self.operations.interrupt_own().await;
    }
}

pub struct PluginInstallAppImpl {
    servers: Arc<JobworkerpServerAppImpl>,
    registry: Registry,
    operations: Arc<Operations>,
}

/// One server of a judged request; `server` is None for a server disabled in conductor.
struct Judged {
    server: Option<OperableServer>,
    /// The server's build target, when it answered.
    target: Option<String>,
    judgment: ServerJudgment,
}

/// What an install sends to one server: the variant chosen for its target.
struct Chosen {
    server: OperableServer,
    variant: String,
    target: String,
    artifact: Artifact,
}

/// What is known of a server for the check, and what it has of the plugin.
struct Gathered {
    facts: ServerFacts,
    target: Option<String>,
    installed: Option<ServerInstalledPlugin>,
}

impl Gathered {
    fn only(probe: ServerProbe) -> Self {
        Self {
            facts: ServerFacts {
                probe,
                host: None,
                installed: None,
                runner_names: None,
                workers_using_runner: None,
            },
            target: None,
            installed: None,
        }
    }
}

/// What is wanted on each server and the last operation of each plugin there.
#[derive(Default)]
struct Records {
    desired: HashMap<i64, Vec<ServerPlugin>>,
    last: HashMap<i64, Vec<PluginOperation>>,
}

impl Records {
    fn take(&mut self, server: i64) -> (Vec<ServerPlugin>, Vec<PluginOperation>) {
        (
            self.desired.remove(&server).unwrap_or_default(),
            self.last.remove(&server).unwrap_or_default(),
        )
    }
}

fn group_by_server<T>(
    items: impl IntoIterator<Item = T>,
    server_of: impl Fn(&T) -> i64,
) -> HashMap<i64, Vec<T>> {
    let mut map: HashMap<i64, Vec<T>> = HashMap::new();
    for item in items {
        map.entry(server_of(&item)).or_default().push(item);
    }
    map
}

fn server_of_operation(op: &PluginOperation) -> i64 {
    op.data
        .as_ref()
        .and_then(|d| d.server_id)
        .map(|id| id.value)
        .unwrap_or_default()
}

fn plugin_of_operation(op: &PluginOperation) -> &str {
    op.data
        .as_ref()
        .map(|d| d.plugin_id.as_str())
        .unwrap_or_default()
}

fn is_refused(verdict: Verdict, accept_warnings: bool) -> bool {
    match verdict {
        Verdict::Compatible => false,
        Verdict::CompatibleWithWarnings => !accept_warnings,
        Verdict::Incompatible | Verdict::Undetermined => true,
    }
}

/// jobworkerp's rule for a plugin id, checked here because an uninstall records the id before
/// jobworkerp sees it, and the registry is not asked.
fn require_plugin_id(plugin_id: &str) -> Result<()> {
    let valid = (1..=MAX_PLUGIN_ID_CHARS).contains(&plugin_id.len())
        && !plugin_id.starts_with('.')
        && plugin_id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"._-".contains(&b));
    if !valid {
        return Err(invalid_argument(format!(
            "plugin_id must be 1 to {MAX_PLUGIN_ID_CHARS} characters of [a-z0-9._-], not starting with '.'"
        )));
    }
    Ok(())
}

fn require_servers(ids: &[JobworkerpServerId]) -> Result<()> {
    validate_cron_scheduler_servers(ids).map_err(invalid_argument)
}

/// Empty text means not given, whichever interface the request came through.
fn given(text: &Option<String>) -> Option<&str> {
    text.as_deref().filter(|t| !t.is_empty())
}

fn server_gone(id: &JobworkerpServerId) -> anyhow::Error {
    not_found(format!("jobworkerp server {} does not exist", id.value))
}

fn operation_ids(ids: &[i64]) -> Vec<PluginOperationId> {
    ids.iter()
        .map(|id| PluginOperationId { value: *id })
        .collect()
}

impl PluginInstallAppImpl {
    /// Creates the work directory of this process; a directory another user owns is refused.
    pub fn new(
        servers: Arc<JobworkerpServerAppImpl>,
        repository: PluginInstallRepositoryImpl,
        settings: &PluginInstallSettings,
    ) -> Result<Self> {
        let fetcher = Arc::new(fetcher(settings)?);
        let work = Arc::new(WorkDir::create(&settings.work_dir)?);
        Ok(Self {
            servers,
            registry: Registry::new(settings, fetcher.clone()),
            operations: Arc::new(Operations {
                repository,
                fetcher,
                work,
                max_bytes: settings.max_bytes,
                fetch_slots: Semaphore::new(FETCHES_AT_ONCE),
                running: Default::default(),
            }),
        })
    }

    fn repository(&self) -> &PluginInstallRepositoryImpl {
        &self.operations.repository
    }

    fn owner(&self) -> &str {
        self.operations.owner()
    }

    /// Keeps the operations of this process apart from those of stopped ones until
    /// [`Maintenance::stop`], which the process calls as it stops.
    pub fn start_maintenance(&self) -> Maintenance {
        let (stop, stopped) = watch::channel(false);
        let operations = self.operations.clone();
        let task = tokio::spawn(async move { operations.maintain(stopped).await });
        Maintenance {
            stop,
            task,
            operations: self.operations.clone(),
        }
    }

    async fn catalog(&self, refresh: bool) -> Result<Arc<Catalog>> {
        self.registry
            .catalog(refresh)
            .await
            .map_err(|e| runtime_error(e.to_string()))
    }

    /// Each server, or None when it is disabled in conductor. A server that does not exist
    /// fails the whole request.
    async fn locate_all(&self, ids: &[JobworkerpServerId]) -> Result<Vec<Option<OperableServer>>> {
        try_join_all(ids.iter().map(|id| async move {
            match locate(&self.servers, *id).await? {
                Located::Server(server) => Ok(Some(server)),
                Located::Disabled => Ok(None),
                Located::Deleted => Err(server_gone(id)),
            }
        }))
        .await
    }

    async fn records(&self, servers: &[i64]) -> Result<Records> {
        let desired = self.repository().find_desired(servers).await?;
        let last = self.repository().last_operations(servers).await?;
        Ok(Records {
            desired: group_by_server(desired.into_iter().map(ServerPlugin::from), |d| {
                d.server_id.map(|id| id.value).unwrap_or_default()
            }),
            last: group_by_server(
                last.into_iter().map(PluginOperation::from),
                server_of_operation,
            ),
        })
    }

    /// What the server answers about plugins. A server that cannot install says so in the
    /// probe, and nothing else is asked.
    async fn gather(server: &OperableServer, plugin_id: &str) -> Gathered {
        let connection = match server.connect().await {
            Ok(connection) => connection,
            Err(e) => return Gathered::only(ServerProbe::Unreachable(error_message(&e))),
        };
        let probe = facts::probe_of(connection.plugin_capabilities().await);
        let target = match &probe {
            ServerProbe::Capabilities(c) => Some(c.target.clone()),
            _ => return Gathered::only(probe),
        };
        let (instances, installed, runners) = tokio::join!(
            connection.active_instances(),
            connection.installed_plugins(),
            connection.runner_names(),
        );
        let installed = installed.ok();
        let entry = installed
            .as_deref()
            .and_then(|list| facts::installed_entry(plugin_id, list));
        let workers_using_runner = match entry.and_then(|e| e.runner_id) {
            Some(runner) => connection.workers_using_runner(runner).await.ok(),
            None => None,
        };
        Gathered {
            facts: ServerFacts {
                probe,
                host: instances.ok().and_then(|i| facts::host_facts(&i)),
                installed: entry.map(facts::installed_facts),
                runner_names: facts::runner_names_to_judge(installed.as_deref(), runners.ok()),
                workers_using_runner,
            },
            target,
            installed: entry.map(facts::installed_view),
        }
    }

    fn resolve<'c>(
        catalog: &'c Catalog,
        plugin_id: &str,
        version: Option<&str>,
    ) -> Result<(&'c CatalogPlugin, &'c CatalogVersion)> {
        let plugin = catalog
            .plugin(plugin_id)
            .ok_or_else(|| not_found(format!("plugin '{plugin_id}' is not in the registry")))?;
        let version = resolve_version(plugin, version).map_err(|e| match e {
            VersionError::NotFound(_) => not_found(e.to_string()),
            VersionError::NoDefault => invalid_argument(e.to_string()),
        })?;
        Ok((plugin, version))
    }

    async fn judge_all(
        &self,
        request: &PluginCheckRequest,
    ) -> Result<(Arc<Catalog>, String, Vec<Judged>)> {
        require_plugin_id(&request.plugin_id)?;
        let ids: Vec<JobworkerpServerId> = request.targets.iter().map(|t| t.server_id).collect();
        require_servers(&ids)?;
        let catalog = self.catalog(false).await?;
        let (plugin, version) =
            Self::resolve(&catalog, &request.plugin_id, given(&request.version))?;
        let servers = self.locate_all(&ids).await?;
        let gathered = join_all(servers.iter().map(|server| async move {
            match server {
                Some(server) => Self::gather(server, &plugin.id).await,
                None => Gathered::only(ServerProbe::Disabled),
            }
        }))
        .await;
        let raw: Vec<i64> = ids.iter().map(|id| id.value).collect();
        let mut records = self.records(&raw).await?;
        let judged = request
            .targets
            .iter()
            .zip(servers)
            .zip(gathered)
            .map(|((target, server), gathered)| {
                let compatibility = compatibility::check(
                    &compatibility::CheckRequest {
                        plugin,
                        version,
                        variant: given(&target.variant),
                        conductor_max_bytes: self.operations.max_bytes,
                    },
                    &gathered.facts,
                );
                let (desired, last) = records.take(target.server_id.value);
                Judged {
                    server,
                    target: gathered.target,
                    judgment: ServerJudgment {
                        server_id: target.server_id,
                        compatibility,
                        installed: gathered.installed,
                        desired: desired.into_iter().find(|d| d.plugin_id == plugin.id),
                        last_operation: last
                            .into_iter()
                            .find(|op| plugin_of_operation(op) == plugin.id),
                    },
                }
            })
            .collect();
        Ok((catalog.clone(), version.version.clone(), judged))
    }

    /// The operations of one request with what they make wanted, recorded together. A server
    /// with an operation of the plugin in progress refuses the whole request.
    async fn accept(
        &self,
        plugin_id: &str,
        action: PluginOperationAction,
        source: PluginOperationSource,
        targets: &[(&OperableServer, Option<(&str, &Chosen)>)],
    ) -> Result<Vec<i64>> {
        let now = now_millis();
        let ops: Vec<NewOperation> = targets
            .iter()
            .map(|(server, install)| NewOperation {
                server_id: server.id.value,
                plugin_id,
                action: action as i32,
                version: install.map(|(version, _)| version),
                variant: install.map(|(_, chosen)| chosen.variant.as_str()),
                status: PluginOperationStatus::Pending,
                bytes_total: install.map(|(_, chosen)| chosen.artifact.uncompressed_size),
                source: source as i32,
                owner: self.owner(),
                now,
                server_label: &server.data.name,
            })
            .collect();
        self.repository()
            .accept_operations(&ops)
            .await
            .map_err(|e| match e.downcast_ref::<UiEventHandlerError>() {
                Some(UiEventHandlerError::AlreadyExists(message)) => {
                    failed_precondition(message.clone())
                }
                _ => e,
            })
    }

    async fn status_of(
        id: JobworkerpServerId,
        data: JobworkerpServerData,
        desired: Vec<ServerPlugin>,
        last_operations: Vec<PluginOperation>,
    ) -> ServerPluginStatus {
        let mut status = ServerPluginStatus {
            server_id: id,
            server_name: data.name.clone(),
            enabled: data.enabled,
            reachable: false,
            error: None,
            installed: vec![],
            desired,
            drift: vec![],
            last_operations,
        };
        if !data.enabled {
            return status;
        }
        let server = OperableServer { id, data };
        let listed = match server.connect().await {
            Ok(connection) => connection
                .installed_plugins()
                .await
                .map_err(|e| e.to_string()),
            Err(e) => Err(error_message(&e)),
        };
        match listed {
            Ok(list) => {
                status.reachable = true;
                status.installed = list.iter().map(facts::installed_view).collect();
                status.drift = report::drift(&status.desired, &status.installed);
            }
            Err(e) => status.error = Some(e),
        }
        status
    }
}

#[async_trait]
impl PluginInstallApp for PluginInstallAppImpl {
    async fn list_catalog(&self, refresh: bool) -> Result<Arc<Catalog>> {
        self.catalog(refresh).await
    }

    async fn check(&self, request: PluginCheckRequest) -> Result<CheckReport> {
        let (_, version, judged) = self.judge_all(&request).await?;
        Ok(CheckReport {
            version,
            servers: judged.into_iter().map(|j| j.judgment).collect(),
        })
    }

    async fn install(&self, request: InstallRequest) -> Result<InstallReport> {
        let (catalog, version, judged) = self.judge_all(&request.check).await?;
        let refused = judged
            .iter()
            .any(|j| is_refused(j.judgment.compatibility.verdict, request.accept_warnings));
        let mut servers = Vec::with_capacity(judged.len());
        let mut chosen = Vec::with_capacity(judged.len());
        for j in judged {
            if !refused {
                chosen.push((j.server, j.target, j.judgment.compatibility.variant.clone()));
            }
            servers.push(j.judgment);
        }
        if refused {
            return Ok(InstallReport {
                started: false,
                operation_ids: vec![],
                version,
                servers,
            });
        }
        let (plugin, catalog_version) =
            Self::resolve(&catalog, &request.check.plugin_id, Some(&version))?;
        // A compatible server answered and had a variant chosen for its target.
        let chosen = chosen
            .into_iter()
            .map(|(server, target, variant)| {
                let (Some(server), Some(target), Some(variant)) = (server, target, variant) else {
                    return Err(runtime_error(
                        "a compatible server lacks its variant".to_string(),
                    ));
                };
                let artifact = catalog_version
                    .variants
                    .iter()
                    .find(|v| v.name == variant && v.target == target)
                    .and_then(|v| v.usable.as_ref())
                    .map(|u| u.artifact.clone())
                    .context("the chosen variant is not in the registry")?;
                Ok(Chosen {
                    server,
                    variant,
                    target,
                    artifact,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let targets: Vec<_> = chosen
            .iter()
            .map(|c| (&c.server, Some((version.as_str(), c))))
            .collect();
        let ids = self
            .accept(
                &plugin.id,
                PluginOperationAction::Install,
                request.source,
                &targets,
            )
            .await?;
        // One fetch per variant and target, shared by the servers that take it.
        let mut groups: Vec<InstallGroup> = vec![];
        for (id, c) in ids.iter().zip(chosen) {
            match groups
                .iter_mut()
                .find(|g| g.spec.variant == c.variant && g.target == c.target)
            {
                Some(group) => group.targets.push((*id, c.server)),
                None => groups.push(InstallGroup {
                    spec: PluginInstallSpec {
                        plugin_id: plugin.id.clone(),
                        runner_name: plugin.runner_name.clone(),
                        description: plugin.description.clone().unwrap_or_default(),
                        version: version.clone(),
                        variant: c.variant,
                        file_name: c.artifact.file_name.clone(),
                    },
                    target: c.target,
                    artifact: c.artifact,
                    targets: vec![(*id, c.server)],
                }),
            }
        }
        let tracked = self.operations.track(&ids);
        tokio::spawn(self.operations.clone().install(groups, tracked));
        Ok(InstallReport {
            started: true,
            operation_ids: operation_ids(&ids),
            version,
            servers,
        })
    }

    async fn uninstall(&self, request: UninstallRequest) -> Result<Vec<PluginOperationId>> {
        require_plugin_id(&request.plugin_id)?;
        require_servers(&request.server_ids)?;
        let located = self.locate_all(&request.server_ids).await?;
        let mut servers = Vec::with_capacity(located.len());
        for (id, server) in request.server_ids.iter().zip(located) {
            servers.push(server.ok_or_else(|| {
                failed_precondition(format!("jobworkerp server {} is disabled", id.value))
            })?);
        }
        let targets: Vec<_> = servers.iter().map(|s| (s, None)).collect();
        let ids = self
            .accept(
                &request.plugin_id,
                PluginOperationAction::Uninstall,
                request.source,
                &targets,
            )
            .await?;
        let operation_ids = operation_ids(&ids);
        let tracked = self.operations.track(&ids);
        tokio::spawn(self.operations.clone().uninstall(
            request.plugin_id,
            request.force,
            ids.into_iter().zip(servers).collect(),
            tracked,
        ));
        Ok(operation_ids)
    }

    async fn server_statuses(
        &self,
        server_ids: Vec<JobworkerpServerId>,
    ) -> Result<Vec<ServerPluginStatus>> {
        let servers: Vec<(JobworkerpServerId, JobworkerpServerData)> = if server_ids.is_empty() {
            self.servers
                .find_jobworkerp_server_all_list(None)
                .await?
                .into_iter()
                .filter_map(|s| Some((s.id?, s.data?)))
                .collect()
        } else {
            require_servers(&server_ids)?;
            try_join_all(server_ids.iter().map(|id| async move {
                let data = self
                    .servers
                    .find_jobworkerp_server(id, None)
                    .await?
                    .and_then(|s| s.data)
                    .ok_or_else(|| server_gone(id))?;
                Ok::<_, anyhow::Error>((*id, data))
            }))
            .await?
        };
        let raw: Vec<i64> = servers.iter().map(|(id, _)| id.value).collect();
        let mut records = self.records(&raw).await?;
        Ok(join_all(servers.into_iter().map(|(id, data)| {
            let (desired, last) = records.take(id.value);
            Self::status_of(id, data, desired, last)
        }))
        .await)
    }

    async fn operations(&self, query: OperationQuery) -> Result<Vec<PluginOperation>> {
        let rows = if !query.ids.is_empty() {
            if query.ids.len() > MAX_OPERATION_IDS {
                return Err(invalid_argument(format!(
                    "at most {MAX_OPERATION_IDS} operation ids can be given"
                )));
            }
            let ids: Vec<i64> = query.ids.iter().map(|id| id.value).collect();
            self.repository().find_operations_by_ids(&ids).await?
        } else {
            let limit = query.limit.unwrap_or(DEFAULT_OPERATION_LIMIT);
            if !(1..=MAX_OPERATION_LIMIT).contains(&limit) {
                return Err(invalid_argument(format!(
                    "limit must be 1 to {MAX_OPERATION_LIMIT}, got {limit}"
                )));
            }
            self.repository()
                .find_operations(
                    query.server_id.map(|id| id.value),
                    given(&query.plugin_id),
                    i64::from(limit),
                )
                .await?
        };
        Ok(rows.into_iter().map(PluginOperation::from).collect())
    }

    async fn list_catalog_named(&self, request: NamedCatalogRequest) -> Result<NamedCatalog> {
        Ok(NamedCatalog::from(
            self.list_catalog(request.refresh).await?.as_ref(),
        ))
    }

    async fn check_by_name(&self, request: NamedPluginCheckRequest) -> Result<NamedPluginCheck> {
        let names = server_names::resolve(&self.servers, request.names()?).await?;
        let server_ids = names.ids(&request.servers)?;
        let plugin = request.plugin.clone().unwrap_or_default();
        Ok(match request.into_check(&names)? {
            Some(check) => NamedPluginCheck::Plugin(named::check_report(
                &names,
                plugin,
                self.check(check).await?,
            )),
            None => {
                NamedPluginCheck::Servers(named::statuses(self.server_statuses(server_ids).await?))
            }
        })
    }

    async fn install_by_name(&self, request: NamedInstallRequest) -> Result<NamedInstallReport> {
        let names = server_names::resolve(&self.servers, request.names()?).await?;
        let plugin = request.plugin.clone();
        let report = self.install(request.into_request(&names)?).await?;
        Ok(named::install_report(&names, plugin, report))
    }

    async fn uninstall_by_name(
        &self,
        request: NamedUninstallRequest,
    ) -> Result<NamedUninstallReport> {
        let names = server_names::resolve(&self.servers, request.names()?).await?;
        let request = request.into_request(&names)?;
        let server_ids = request.server_ids.clone();
        let ids = self.uninstall(request).await?;
        Ok(NamedUninstallReport {
            operations: named::operation_refs(&names, &server_ids, &ids),
        })
    }

    async fn operations_by_name(
        &self,
        request: NamedOperationRequest,
    ) -> Result<NamedOperationList> {
        let ids = request.ids()?;
        let found = self
            .operations(OperationQuery {
                ids: ids.clone(),
                ..Default::default()
            })
            .await?;
        let servers: Vec<JobworkerpServerId> = found
            .iter()
            .map(|op| JobworkerpServerId {
                value: server_of_operation(op),
            })
            .collect();
        let names = server_names::name_ids(&self.servers, &servers).await?;
        Ok(named::operation_list(&names, &ids, found))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plugin_ids_follow_jobworkerps_rule() {
        let longest = "a".repeat(MAX_PLUGIN_ID_CHARS);
        for good in ["whisper", "a.b_c-1", "0", longest.as_str()] {
            assert!(require_plugin_id(good).is_ok(), "{good}");
        }
        let too_long = "a".repeat(MAX_PLUGIN_ID_CHARS + 1);
        for bad in [
            "",
            ".hidden",
            "Whisper",
            "a b",
            "a/b",
            "ä",
            too_long.as_str(),
        ] {
            assert!(require_plugin_id(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn empty_texts_are_not_given() {
        assert_eq!(given(&None), None);
        assert_eq!(given(&Some(String::new())), None);
        assert_eq!(given(&Some("1.0.0".to_string())), Some("1.0.0"));
    }
    use crate::app::safe_fetch::test_server::{serve, Reply};
    use crate::app::safe_fetch::{FetchError, RequestLimits};
    use std::path::PathBuf;
    use std::time::Duration;

    fn settings(allow_private: bool) -> PluginInstallSettings {
        PluginInstallSettings::new(
            settings::OFFICIAL_REGISTRY_URL,
            allow_private,
            1024,
            PathBuf::new(),
        )
        .unwrap()
    }

    const LIMITS: RequestLimits = RequestLimits {
        timeout: Duration::from_secs(5),
        max_bytes: 1024,
    };

    #[tokio::test]
    async fn by_default_only_https_to_public_addresses_is_fetched() {
        let server = serve(Reply::Bytes(b"x".to_vec())).await;
        let fetcher = fetcher(&settings(false)).unwrap();
        assert_eq!(
            fetcher.fetch_text(&server.url, LIMITS).await,
            Err(FetchError::SchemeNotAllowed)
        );
        let https = server.url.replace("http://", "https://");
        assert_eq!(
            fetcher.fetch_text(&https, LIMITS).await,
            Err(FetchError::NotAllowed)
        );
    }

    #[tokio::test]
    async fn allowing_private_addresses_allows_http_too() {
        let server = serve(Reply::Bytes(b"x".to_vec())).await;
        let fetcher = fetcher(&settings(true)).unwrap();
        assert_eq!(
            fetcher.fetch_text(&server.url, LIMITS).await,
            Ok("x".to_string())
        );
    }
}
