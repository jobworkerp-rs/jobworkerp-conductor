//! The plugin install app for callers that choose servers by name (the MCP tools). Servers are
//! named in the request and in the answer, with their ids as decimal strings: they exceed the
//! integer range JSON clients keep exact. Operation ids are decimal strings for the same reason.
//! An agent cannot force an uninstall: the workers using the runner would stop working.

use super::model::{AcceleratorType, Catalog, CatalogVariant, Issue, Verdict, Warning};
use super::report::{
    CheckReport, Drift, InstallReport, InstallRequest, PluginCheckRequest, PluginTarget,
    ServerJudgment, ServerPluginStatus, UninstallRequest,
};
use crate::app::server_names::{distinct, ServerNames};
use crate::app::server_operation::{decimal_string, invalid_argument, json_or_text};
use anyhow::Result;
use proto::jobworkerp_conductor::data::{
    JobworkerpServerId, PluginOperation, PluginOperationAction, PluginOperationId,
    PluginOperationPhase, PluginOperationSource, PluginOperationStatus, ServerInstalledPlugin,
    ServerInstalledPluginState, ServerPlugin,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{HashMap, HashSet};

#[derive(Debug, Clone, Default, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct NamedCatalogRequest {
    #[serde(default)]
    pub refresh: bool,
}

/// With a plugin, whether it can be installed on each server; without one, what each server
/// has and where it differs from what is wanted (every server when none is named).
#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct NamedPluginCheckRequest {
    pub plugin: Option<String>,
    pub version: Option<String>,
    /// The same variant on every server; each server's is chosen for its target when None.
    pub variant: Option<String>,
    #[serde(default)]
    pub servers: Vec<String>,
}

impl NamedPluginCheckRequest {
    pub(super) fn names(&self) -> Result<Vec<&str>> {
        if self.plugin.is_none() && (self.version.is_some() || self.variant.is_some()) {
            return Err(invalid_argument(
                "version and variant apply to a plugin; give plugin as well".to_string(),
            ));
        }
        names_of(&self.servers)
    }

    /// The check of the plugin, or None when only the servers' state is asked for.
    pub(super) fn into_check(self, names: &ServerNames) -> Result<Option<PluginCheckRequest>> {
        let Some(plugin_id) = self.plugin else {
            return Ok(None);
        };
        Ok(Some(check_request(
            plugin_id,
            self.version,
            self.variant,
            &self.servers,
            names,
        )?))
    }
}

#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct NamedInstallRequest {
    pub plugin: String,
    pub version: Option<String>,
    pub variant: Option<String>,
    pub servers: Vec<String>,
    #[serde(default)]
    pub accept_warnings: bool,
}

impl NamedInstallRequest {
    pub(super) fn names(&self) -> Result<Vec<&str>> {
        names_of(&self.servers)
    }

    pub(super) fn into_request(self, names: &ServerNames) -> Result<InstallRequest> {
        Ok(InstallRequest {
            check: check_request(
                self.plugin,
                self.version,
                self.variant,
                &self.servers,
                names,
            )?,
            accept_warnings: self.accept_warnings,
            source: PluginOperationSource::Agent,
        })
    }
}

#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct NamedUninstallRequest {
    pub plugin: String,
    pub servers: Vec<String>,
}

impl NamedUninstallRequest {
    pub(super) fn names(&self) -> Result<Vec<&str>> {
        names_of(&self.servers)
    }

    pub(super) fn into_request(self, names: &ServerNames) -> Result<UninstallRequest> {
        Ok(UninstallRequest {
            plugin_id: self.plugin,
            server_ids: names.ids(&self.servers)?,
            force: false,
            source: PluginOperationSource::Agent,
        })
    }
}

#[derive(Debug, Clone, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct NamedOperationRequest {
    pub operation_ids: Vec<String>,
}

impl NamedOperationRequest {
    pub(super) fn ids(&self) -> Result<Vec<PluginOperationId>> {
        if self.operation_ids.is_empty() {
            return Err(invalid_argument(
                "give at least one operation id".to_string(),
            ));
        }
        self.operation_ids
            .iter()
            .map(|text| {
                text.trim()
                    .parse()
                    .map(|value| PluginOperationId { value })
                    .map_err(|_| invalid_argument(format!("operation id '{text}' is not an id")))
            })
            .collect()
    }
}

fn names_of(servers: &[String]) -> Result<Vec<&str>> {
    distinct(servers, "servers")?;
    Ok(servers.iter().map(String::as_str).collect())
}

fn check_request(
    plugin_id: String,
    version: Option<String>,
    variant: Option<String>,
    servers: &[String],
    names: &ServerNames,
) -> Result<PluginCheckRequest> {
    Ok(PluginCheckRequest {
        plugin_id,
        version,
        targets: names
            .ids(servers)?
            .into_iter()
            .map(|server_id| PluginTarget {
                server_id,
                variant: variant.clone(),
            })
            .collect(),
    })
}

// ---- Answers ----

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct NamedCatalog {
    pub plugins: Vec<NamedCatalogPlugin>,
    /// Items of the registry that were skipped or read with caution.
    pub warnings: Vec<Warning>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct NamedCatalogPlugin {
    pub id: String,
    pub runner_name: String,
    pub description: Option<String>,
    pub repository: Option<String>,
    pub license: Option<String>,
    /// Newest first.
    pub versions: Vec<NamedCatalogVersion>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct NamedCatalogVersion {
    pub version: String,
    pub abi: String,
    /// Why the version was withdrawn; it is never chosen by default.
    pub yanked: Option<String>,
    pub variants: Vec<NamedCatalogVariant>,
}

/// No URL: conductor fetches the files itself, and a mirror's URL may carry a token.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct NamedCatalogVariant {
    pub name: String,
    pub target: String,
    /// Requirements this conductor does not know; never installed.
    pub unsupported: bool,
    pub accelerator: Option<NamedAccelerator>,
    pub min_macos: Option<String>,
    /// The x86-64 level it is built for (`v3`); applies to x86_64 servers only.
    pub x86_64_level: Option<String>,
    /// Bytes of the file as fetched.
    pub size: Option<u64>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct NamedAccelerator {
    pub kind: AcceleratorType,
    pub min_compute_capability: Option<String>,
    pub min_driver_version: Option<String>,
    /// The CUDA Toolkit major version whose runtime libraries it links (`13`).
    pub cuda_runtime: Option<String>,
}

impl From<&Catalog> for NamedCatalog {
    fn from(catalog: &Catalog) -> Self {
        Self {
            plugins: catalog
                .plugins
                .iter()
                .map(|plugin| NamedCatalogPlugin {
                    id: plugin.id.clone(),
                    runner_name: plugin.runner_name.clone(),
                    description: plugin.description.clone(),
                    repository: plugin.repository.clone(),
                    license: plugin.license.clone(),
                    versions: plugin
                        .versions
                        .iter()
                        .map(|version| NamedCatalogVersion {
                            version: version.version.clone(),
                            abi: version.abi.to_string(),
                            yanked: version.yanked.clone(),
                            variants: version.variants.iter().map(named_variant).collect(),
                        })
                        .collect(),
                })
                .collect(),
            warnings: catalog.warnings.clone(),
        }
    }
}

fn named_variant(variant: &CatalogVariant) -> NamedCatalogVariant {
    let usable = variant.usable.as_ref();
    NamedCatalogVariant {
        name: variant.name.clone(),
        target: variant.target.clone(),
        unsupported: usable.is_none(),
        accelerator: usable
            .and_then(|u| u.accelerator.as_ref())
            .map(|a| NamedAccelerator {
                kind: a.kind.clone(),
                min_compute_capability: a.min_compute_capability.map(|c| c.to_string()),
                min_driver_version: a.min_driver_version.as_ref().map(|v| v.to_string()),
                cuda_runtime: a.cuda_runtime.map(|major| major.to_string()),
            }),
        min_macos: usable
            .and_then(|u| u.requires.min_macos.as_ref())
            .map(|v| v.to_string()),
        x86_64_level: usable
            .and_then(|u| u.requires.x86_64_level)
            .map(|level| level.to_string()),
        size: usable.map(|u| u.artifact.size),
    }
}

/// The answer of `check_by_name`: judgments with a plugin, the servers' state without one.
#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(untagged)]
pub enum NamedPluginCheck {
    Plugin(NamedCheckReport),
    Servers(NamedStatusReport),
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct NamedCheckReport {
    pub plugin: String,
    /// The version judged.
    pub version: String,
    pub servers: Vec<NamedJudgment>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct NamedJudgment {
    pub server: String,
    #[serde(serialize_with = "decimal_string")]
    pub server_id: i64,
    pub verdict: Verdict,
    /// The variant that would be installed.
    pub variant: Option<String>,
    pub issues: Vec<Issue>,
    pub installed: Option<NamedInstalledPlugin>,
    pub desired: Option<NamedDesiredPlugin>,
    pub last_operation: Option<NamedPluginOperation>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct NamedStatusReport {
    pub servers: Vec<NamedServerStatus>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct NamedServerStatus {
    pub server: String,
    #[serde(serialize_with = "decimal_string")]
    pub server_id: i64,
    pub enabled: bool,
    /// Whether the installed plugins could be read; `installed` and `drift` are empty when not.
    pub reachable: bool,
    pub error: Option<String>,
    pub installed: Vec<NamedInstalledPlugin>,
    pub desired: Vec<NamedDesiredPlugin>,
    pub drift: Vec<Drift>,
    /// The last operation of each plugin on the server.
    pub last_operations: Vec<NamedPluginOperation>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct NamedInstalledPlugin {
    pub plugin_id: String,
    pub runner_name: String,
    /// loaded, not_loaded, loaded_from_other_path, files_only or unspecified.
    pub state: String,
    /// Absent when jobworkerp has no record of what it installed.
    pub version: Option<String>,
    pub variant: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct NamedDesiredPlugin {
    pub plugin_id: String,
    pub version: String,
    pub variant: String,
    /// Unix time in milliseconds.
    pub updated_at: i64,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct NamedPluginOperation {
    #[serde(serialize_with = "decimal_string")]
    pub operation_id: i64,
    pub server: String,
    #[serde(serialize_with = "decimal_string")]
    pub server_id: i64,
    pub plugin_id: String,
    /// install or uninstall.
    pub action: String,
    pub version: Option<String>,
    pub variant: Option<String>,
    /// pending, running, succeeded, failed or interrupted.
    pub status: String,
    /// fetching, transferring or registering: where a running one is, or a failed one stopped.
    pub phase: Option<String>,
    pub bytes_done: u64,
    pub bytes_total: Option<u64>,
    /// admin_api or agent.
    pub source: String,
    /// The version jobworkerp had before an install replaced it.
    pub previous_version: Option<String>,
    /// A jobworkerp reason (such as in_use) or conductor's (such as fetch_failed), as recorded.
    pub error_code: Option<String>,
    /// For example the workers using the runner when it is in use.
    pub error_details: Option<Value>,
    pub error: Option<String>,
    /// The call was cut off without an answer: jobworkerp may have carried it out anyway.
    pub outcome_uncertain: bool,
    /// Unix time in milliseconds.
    pub created_at: i64,
    pub updated_at: i64,
    pub finished_at: Option<i64>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct NamedOperationRef {
    pub server: String,
    #[serde(serialize_with = "decimal_string")]
    pub server_id: i64,
    #[serde(serialize_with = "decimal_string")]
    pub operation_id: i64,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct NamedInstallReport {
    /// False when the judgment refused the install: nothing was started on any server.
    pub started: bool,
    pub plugin: String,
    pub version: String,
    pub operations: Vec<NamedOperationRef>,
    pub servers: Vec<NamedJudgment>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct NamedUninstallReport {
    pub operations: Vec<NamedOperationRef>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct NamedOperationList {
    pub operations: Vec<NamedPluginOperation>,
    /// The ids asked for that no operation has.
    pub not_found: Vec<String>,
}

/// A protobuf enum value's name without its prefix, in lower case; `unspecified` for a value
/// this conductor does not know.
fn spelled<E: TryFrom<i32>>(value: i32, name: fn(&E) -> &'static str, prefix: &str) -> String {
    E::try_from(value)
        .ok()
        .and_then(|e| name(&e).strip_prefix(prefix))
        .unwrap_or("UNSPECIFIED")
        .to_ascii_lowercase()
}

pub(super) fn check_report(
    names: &ServerNames,
    plugin: String,
    report: CheckReport,
) -> NamedCheckReport {
    NamedCheckReport {
        plugin,
        version: report.version,
        servers: judgments(names, report.servers),
    }
}

pub(super) fn install_report(
    names: &ServerNames,
    plugin: String,
    report: InstallReport,
) -> NamedInstallReport {
    let targets: Vec<JobworkerpServerId> = report.servers.iter().map(|s| s.server_id).collect();
    NamedInstallReport {
        started: report.started,
        plugin,
        version: report.version,
        operations: operation_refs(names, &targets, &report.operation_ids),
        servers: judgments(names, report.servers),
    }
}

/// One operation per server, in the order of the servers.
pub(super) fn operation_refs(
    names: &ServerNames,
    servers: &[JobworkerpServerId],
    ids: &[PluginOperationId],
) -> Vec<NamedOperationRef> {
    servers
        .iter()
        .zip(ids)
        .map(|(server, id)| NamedOperationRef {
            server: names.name(*server),
            server_id: server.value,
            operation_id: id.value,
        })
        .collect()
}

fn judgments(names: &ServerNames, servers: Vec<ServerJudgment>) -> Vec<NamedJudgment> {
    servers
        .into_iter()
        .map(|judged| NamedJudgment {
            server: names.name(judged.server_id),
            server_id: judged.server_id.value,
            verdict: judged.compatibility.verdict,
            variant: judged.compatibility.variant,
            issues: judged.compatibility.issues,
            installed: judged.installed.map(installed),
            desired: judged.desired.map(desired),
            last_operation: judged
                .last_operation
                .map(|op| named_operation(op, |id| names.name(id))),
        })
        .collect()
}

/// The operations found, in the order their ids were asked for, and the ids none has.
pub(super) fn operation_list(
    names: &ServerNames,
    asked: &[PluginOperationId],
    found: Vec<PluginOperation>,
) -> NamedOperationList {
    let mut by_id: HashMap<i64, PluginOperation> = found
        .into_iter()
        .filter_map(|op| Some((op.id?.value, op)))
        .collect();
    let mut operations = Vec::with_capacity(by_id.len());
    let mut not_found = vec![];
    let mut seen = HashSet::with_capacity(asked.len());
    for id in asked {
        if !seen.insert(id.value) {
            continue;
        }
        match by_id.remove(&id.value) {
            Some(op) => operations.push(named_operation(op, |server| names.name(server))),
            None => not_found.push(id.value.to_string()),
        }
    }
    NamedOperationList {
        operations,
        not_found,
    }
}

/// An operation with its server named by `name_of`.
fn named_operation(
    operation: PluginOperation,
    name_of: impl FnOnce(JobworkerpServerId) -> String,
) -> NamedPluginOperation {
    let data = operation.data.unwrap_or_default();
    let server_id = data.server_id.unwrap_or_default();
    NamedPluginOperation {
        operation_id: operation.id.map(|id| id.value).unwrap_or_default(),
        server: name_of(server_id),
        server_id: server_id.value,
        plugin_id: data.plugin_id,
        action: spelled(
            data.action,
            PluginOperationAction::as_str_name,
            "PLUGIN_OPERATION_ACTION_",
        ),
        version: data.version,
        variant: data.variant,
        status: spelled(
            data.status,
            PluginOperationStatus::as_str_name,
            "PLUGIN_OPERATION_STATUS_",
        ),
        phase: data.phase.map(|phase| {
            spelled(
                phase,
                PluginOperationPhase::as_str_name,
                "PLUGIN_OPERATION_PHASE_",
            )
        }),
        bytes_done: data.bytes_done,
        bytes_total: data.bytes_total,
        source: spelled(
            data.source,
            PluginOperationSource::as_str_name,
            "PLUGIN_OPERATION_SOURCE_",
        ),
        previous_version: data.previous_version,
        error_code: data.error_code,
        error_details: data.error_details.as_deref().map(json_or_text),
        error: data.error,
        outcome_uncertain: data.outcome_uncertain,
        created_at: data.created_at,
        updated_at: data.updated_at,
        finished_at: data.finished_at,
    }
}

/// Each server is named by its record, so every registered server can be listed.
pub(super) fn statuses(statuses: Vec<ServerPluginStatus>) -> NamedStatusReport {
    NamedStatusReport {
        servers: statuses
            .into_iter()
            .map(|status| NamedServerStatus {
                server: status.server_name.clone(),
                server_id: status.server_id.value,
                enabled: status.enabled,
                reachable: status.reachable,
                error: status.error,
                installed: status.installed.into_iter().map(installed).collect(),
                desired: status.desired.into_iter().map(desired).collect(),
                drift: status.drift,
                last_operations: status
                    .last_operations
                    .into_iter()
                    .map(|op| named_operation(op, |_| status.server_name.clone()))
                    .collect(),
            })
            .collect(),
    }
}

fn installed(plugin: ServerInstalledPlugin) -> NamedInstalledPlugin {
    NamedInstalledPlugin {
        state: spelled(
            plugin.state,
            ServerInstalledPluginState::as_str_name,
            "SERVER_INSTALLED_PLUGIN_STATE_",
        ),
        plugin_id: plugin.plugin_id,
        runner_name: plugin.runner_name,
        version: plugin.version,
        variant: plugin.variant,
    }
}

fn desired(plugin: ServerPlugin) -> NamedDesiredPlugin {
    NamedDesiredPlugin {
        plugin_id: plugin.plugin_id,
        version: plugin.version,
        variant: plugin.variant,
        updated_at: plugin.updated_at,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::plugin_install::model::{Compatibility, IssueCode, Severity};
    use crate::app::server_operation::error_message;
    use proto::jobworkerp_conductor::data::PluginOperationData;
    use serde_json::json;

    const BIG: i64 = 7_532_036_482_370_945_019;

    fn id(value: i64) -> JobworkerpServerId {
        JobworkerpServerId { value }
    }

    fn names(pairs: &[(&str, i64)]) -> ServerNames {
        let mut names = ServerNames::default();
        for (name, value) in pairs {
            names.insert(name, id(*value));
        }
        names
    }

    fn parse<T: serde::de::DeserializeOwned>(value: Value) -> Result<T, serde_json::Error> {
        serde_json::from_value(value)
    }

    #[test]
    fn unknown_and_missing_fields_are_refused() {
        // An agent names neither where the file comes from nor a forced removal.
        assert!(parse::<NamedInstallRequest>(
            json!({"plugin": "p", "servers": ["a"], "url": "https://x/p.so"})
        )
        .is_err());
        assert!(parse::<NamedUninstallRequest>(
            json!({"plugin": "p", "servers": ["a"], "force": true})
        )
        .is_err());
        assert!(parse::<NamedInstallRequest>(json!({"servers": ["a"]})).is_err());
        assert!(parse::<NamedUninstallRequest>(json!({"plugin": "p"})).is_err());
        assert!(parse::<NamedOperationRequest>(json!({})).is_err());
        assert!(parse::<NamedCatalogRequest>(json!({"x": 1})).is_err());
        let defaults: NamedInstallRequest =
            parse(json!({"plugin": "p", "servers": ["a"]})).unwrap();
        assert!(!defaults.accept_warnings);
        let check: NamedPluginCheckRequest = parse(json!({})).unwrap();
        assert!(check.plugin.is_none() && check.servers.is_empty());
    }

    #[test]
    fn servers_named_twice_or_too_many_are_refused_by_name() {
        let twice: NamedInstallRequest =
            parse(json!({"plugin": "p", "servers": ["a", "b", "a"]})).unwrap();
        assert_eq!(
            error_message(&twice.names().unwrap_err()),
            "server 'a' is given more than once in servers"
        );
        let many: Vec<String> = (0..33).map(|i| format!("s{i}")).collect();
        let uninstall: NamedUninstallRequest =
            parse(json!({"plugin": "p", "servers": many})).unwrap();
        assert!(error_message(&uninstall.names().unwrap_err()).contains("at most 32 servers"));
    }

    #[test]
    fn the_requests_are_made_of_the_resolved_ids() {
        let resolved = names(&[("a", 1), ("b", 2)]);
        let install: NamedInstallRequest = parse(json!({
            "plugin": "p", "version": "1.0.0", "variant": "cpu", "servers": ["a", "b"],
            "accept_warnings": true,
        }))
        .unwrap();
        assert_eq!(install.names().unwrap(), ["a", "b"]);
        let request = install.into_request(&resolved).unwrap();
        assert_eq!(request.source, PluginOperationSource::Agent);
        assert!(request.accept_warnings);
        assert_eq!(request.check.plugin_id, "p");
        assert_eq!(request.check.version.as_deref(), Some("1.0.0"));
        assert_eq!(
            request.check.targets,
            [1, 2].map(|v| PluginTarget {
                server_id: id(v),
                variant: Some("cpu".to_string()),
            })
        );

        let uninstall: NamedUninstallRequest =
            parse(json!({"plugin": "p", "servers": ["b"]})).unwrap();
        let request = uninstall.into_request(&resolved).unwrap();
        assert_eq!(request.server_ids, [id(2)]);
        assert!(!request.force);
        assert_eq!(request.source, PluginOperationSource::Agent);

        let gone: NamedUninstallRequest =
            parse(json!({"plugin": "p", "servers": ["a", "gone"]})).unwrap();
        assert_eq!(
            error_message(&gone.into_request(&resolved).unwrap_err()),
            "server 'gone' is not registered"
        );
    }

    #[test]
    fn a_check_without_a_plugin_asks_for_the_servers_state() {
        let resolved = names(&[("a", 1)]);
        let state: NamedPluginCheckRequest = parse(json!({"servers": ["a"]})).unwrap();
        assert_eq!(state.names().unwrap(), ["a"]);
        assert_eq!(state.into_check(&resolved).unwrap(), None);

        let check: NamedPluginCheckRequest =
            parse(json!({"plugin": "p", "servers": ["a"]})).unwrap();
        let request = check.into_check(&resolved).unwrap().unwrap();
        assert_eq!(request.targets[0].variant, None);

        let stray: NamedPluginCheckRequest =
            parse(json!({"version": "1.0.0", "servers": ["a"]})).unwrap();
        assert!(error_message(&stray.names().unwrap_err()).contains("give plugin as well"));
    }

    #[test]
    fn operation_ids_are_numbers_in_strings() {
        let request: NamedOperationRequest =
            parse(json!({"operation_ids": [" 7532036482370945019 ", "2"]})).unwrap();
        assert_eq!(
            request.ids().unwrap(),
            [BIG, 2].map(|value| PluginOperationId { value })
        );
        let bad: NamedOperationRequest = parse(json!({"operation_ids": ["x"]})).unwrap();
        assert_eq!(
            error_message(&bad.ids().unwrap_err()),
            "operation id 'x' is not an id"
        );
        let none: NamedOperationRequest = parse(json!({"operation_ids": []})).unwrap();
        assert!(none.ids().is_err());
    }

    fn operation_with_id(op_id: i64, server_id: i64) -> PluginOperation {
        PluginOperation {
            id: Some(PluginOperationId { value: op_id }),
            data: Some(PluginOperationData {
                server_id: Some(id(server_id)),
                plugin_id: "p".to_string(),
                action: PluginOperationAction::Install as i32,
                status: PluginOperationStatus::Succeeded as i32,
                source: PluginOperationSource::Agent as i32,
                ..Default::default()
            }),
        }
    }

    #[test]
    fn operation_list_preserves_order_separates_missing_and_deduplicates() {
        let resolved = names(&[("a", 1), ("b", 2)]);
        let found = vec![operation_with_id(10, 1), operation_with_id(20, 2)];

        // Normal case: follows asked order and separates missing ids.
        let asked = [20, 99, 10].map(|value| PluginOperationId { value });
        let listed = operation_list(&resolved, &asked, found.clone());
        let op_ids: Vec<(i64, &str)> = listed
            .operations
            .iter()
            .map(|op| (op.operation_id, op.server.as_str()))
            .collect();
        assert_eq!(op_ids, vec![(20, "b"), (10, "a")]);
        assert_eq!(listed.not_found, vec!["99"]);

        // Duplicate existing and missing ids (including trimmed input) are reported once.
        let request: NamedOperationRequest =
            parse(json!({"operation_ids": [" 20 ", "99", "20", "10", "99", "10"]})).unwrap();
        let asked = request.ids().unwrap();
        let listed = operation_list(&resolved, &asked, found);
        let op_ids: Vec<(i64, &str)> = listed
            .operations
            .iter()
            .map(|op| (op.operation_id, op.server.as_str()))
            .collect();
        assert_eq!(op_ids, vec![(20, "b"), (10, "a")]);
        assert_eq!(listed.not_found, vec!["99"]);
    }

    fn operation() -> PluginOperation {
        PluginOperation {
            id: Some(PluginOperationId { value: BIG }),
            data: Some(PluginOperationData {
                server_id: Some(id(BIG)),
                plugin_id: "p".to_string(),
                action: PluginOperationAction::Uninstall as i32,
                status: PluginOperationStatus::Failed as i32,
                phase: Some(PluginOperationPhase::Registering as i32),
                source: PluginOperationSource::Agent as i32,
                error_code: Some("IN_USE".to_string()),
                error_details: Some(r#"{"workers":["w"]}"#.to_string()),
                error: Some("in use".to_string()),
                created_at: 1,
                updated_at: 2,
                finished_at: Some(3),
                ..Default::default()
            }),
        }
    }

    #[test]
    fn an_operation_is_named_and_spelled() {
        let named = |op| named_operation(op, |id| names(&[("a", BIG)]).name(id));
        let json = serde_json::to_value(named(operation())).unwrap();
        assert_eq!(
            json,
            json!({
                "operation_id": "7532036482370945019",
                "server": "a",
                "server_id": "7532036482370945019",
                "plugin_id": "p",
                "action": "uninstall",
                "version": null,
                "variant": null,
                "status": "failed",
                "phase": "registering",
                "bytes_done": 0,
                "bytes_total": null,
                "source": "agent",
                "previous_version": null,
                "error_code": "IN_USE",
                "error_details": {"workers": ["w"]},
                "error": "in use",
                "outcome_uncertain": false,
                "created_at": 1,
                "updated_at": 2,
                "finished_at": 3,
            })
        );
        // Details that are not JSON are kept as text; a deleted server is named by its id.
        let mut odd = operation();
        odd.data.as_mut().unwrap().error_details = Some("plain".to_string());
        odd.data.as_mut().unwrap().status = 99;
        let named = named_operation(odd, |id| ServerNames::default().name(id));
        assert_eq!(named.error_details, Some(json!("plain")));
        assert_eq!(named.status, "unspecified");
        assert_eq!(named.server, BIG.to_string());
    }

    #[test]
    fn an_install_report_pairs_each_server_with_its_operation() {
        let judgment = |server: i64| ServerJudgment {
            server_id: id(server),
            compatibility: Compatibility {
                verdict: Verdict::CompatibleWithWarnings,
                variant: Some("cpu".to_string()),
                issues: vec![Issue {
                    code: IssueCode::NoNvidiaGpu,
                    severity: Severity::Warning,
                    message: "no GPU".to_string(),
                }],
            },
            installed: Some(ServerInstalledPlugin {
                plugin_id: "p".to_string(),
                runner_name: "P".to_string(),
                state: ServerInstalledPluginState::LoadedFromOtherPath as i32,
                version: Some("0.9.0".to_string()),
                variant: Some("cpu".to_string()),
                sha256: Some("s".to_string()),
                runner_id: Some(5),
            }),
            desired: None,
            last_operation: None,
        };
        let report = InstallReport {
            started: true,
            operation_ids: vec![
                PluginOperationId { value: 10 },
                PluginOperationId { value: 20 },
            ],
            version: "1.0.0".to_string(),
            servers: vec![judgment(1), judgment(2)],
        };
        let json = serde_json::to_value(install_report(
            &names(&[("a", 1), ("b", 2)]),
            "p".to_string(),
            report,
        ))
        .unwrap();
        assert_eq!(
            json["operations"],
            json!([
                {"server": "a", "server_id": "1", "operation_id": "10"},
                {"server": "b", "server_id": "2", "operation_id": "20"},
            ])
        );
        let first = &json["servers"][0];
        assert_eq!(first["verdict"], "compatible_with_warnings");
        assert_eq!(
            first["issues"],
            json!([{"code": "no_nvidia_gpu", "severity": "warning", "message": "no GPU"}])
        );
        assert_eq!(
            first["installed"],
            json!({
                "plugin_id": "p", "runner_name": "P", "state": "loaded_from_other_path",
                "version": "0.9.0", "variant": "cpu",
            })
        );
    }

    #[test]
    fn the_catalog_has_no_url() {
        use crate::app::plugin_install::model::{
            AbiVersion, Accelerator, AcceleratorType, Artifact, CatalogPlugin, CatalogVersion,
            Compression, Requirements, UsableVariant, X86Level,
        };
        let catalog = Catalog {
            plugins: vec![CatalogPlugin {
                id: "p".to_string(),
                runner_name: "P".to_string(),
                description: None,
                repository: None,
                license: Some("MIT".to_string()),
                versions: vec![CatalogVersion {
                    version: "1.0.0".to_string(),
                    abi: AbiVersion { major: 1, minor: 1 },
                    yanked: None,
                    variants: vec![
                        CatalogVariant {
                            name: "cpu".to_string(),
                            target: "x86_64-unknown-linux-gnu".to_string(),
                            usable: Some(UsableVariant {
                                accelerator: Some(Accelerator {
                                    kind: AcceleratorType::NvidiaCuda,
                                    min_compute_capability: None,
                                    min_driver_version: None,
                                    cuda_runtime: Some(13),
                                }),
                                requires: Requirements {
                                    min_macos: None,
                                    x86_64_level: Some(X86Level::V3),
                                },
                                artifact: Artifact {
                                    url: "https://mirror.example/p.so.xz?token=secret"
                                        .parse()
                                        .unwrap(),
                                    compression: Compression::Xz,
                                    sha256: "a".repeat(64),
                                    size: 100,
                                    file_name: "libp.so".to_string(),
                                    uncompressed_sha256: "b".repeat(64),
                                    uncompressed_size: 400,
                                },
                            }),
                        },
                        CatalogVariant {
                            name: "npu".to_string(),
                            target: "x86_64-unknown-linux-gnu".to_string(),
                            usable: None,
                        },
                    ],
                }],
            }],
            warnings: vec![],
        };
        let json = serde_json::to_value(NamedCatalog::from(&catalog)).unwrap();
        assert!(!json.to_string().contains("secret"), "{json}");
        let version = &json["plugins"][0]["versions"][0];
        assert_eq!(version["abi"], "1.1");
        assert_eq!(version["variants"][0]["size"], 100);
        assert_eq!(version["variants"][0]["x86_64_level"], "v3");
        assert_eq!(version["variants"][0]["accelerator"]["cuda_runtime"], "13");
        assert_eq!(version["variants"][1]["unsupported"], true);
    }
}
