//! The requests and answers of the plugin install app. Servers are named by their ids; the
//! records (wanted plugins, operations, what a server has) are the admin API's data messages.

use super::model::Compatibility;
use proto::jobworkerp_conductor::data::{
    JobworkerpServerId, PluginOperation, PluginOperationId, PluginOperationSource,
    ServerInstalledPlugin, ServerPlugin,
};
use serde::Serialize;

/// A server to install on, and the variant when it is not to be chosen.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginTarget {
    pub server_id: JobworkerpServerId,
    pub variant: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginCheckRequest {
    pub plugin_id: String,
    /// The newest version not withdrawn when None.
    pub version: Option<String>,
    pub targets: Vec<PluginTarget>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstallRequest {
    pub check: PluginCheckRequest,
    pub accept_warnings: bool,
    pub source: PluginOperationSource,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UninstallRequest {
    pub plugin_id: String,
    pub server_ids: Vec<JobworkerpServerId>,
    /// Remove the runner even when workers or function sets use it.
    pub force: bool,
    pub source: PluginOperationSource,
}

/// The judgment for one server, with what it has of the plugin, what is wanted on it and the
/// last operation there.
#[derive(Debug, Clone, PartialEq)]
pub struct ServerJudgment {
    pub server_id: JobworkerpServerId,
    pub compatibility: Compatibility,
    pub installed: Option<ServerInstalledPlugin>,
    pub desired: Option<ServerPlugin>,
    pub last_operation: Option<PluginOperation>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CheckReport {
    /// The version judged.
    pub version: String,
    /// In the order of the targets.
    pub servers: Vec<ServerJudgment>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct InstallReport {
    /// False when the judgment refused the install; nothing was started then.
    pub started: bool,
    /// One per target, in their order, when started.
    pub operation_ids: Vec<PluginOperationId>,
    pub version: String,
    pub servers: Vec<ServerJudgment>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DriftKind {
    /// Wanted but not installed.
    Missing,
    /// Installed in another version or variant than wanted.
    Different,
    /// Installed as wanted, but its runner is not loaded from it.
    NotLoaded,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Drift {
    pub plugin_id: String,
    pub kind: DriftKind,
}

/// What a server has installed, what is wanted on it, and the last operation per plugin.
#[derive(Debug, Clone, PartialEq)]
pub struct ServerPluginStatus {
    pub server_id: JobworkerpServerId,
    pub server_name: String,
    pub enabled: bool,
    /// Whether the installed plugins could be read; `installed` and `drift` are empty when not.
    pub reachable: bool,
    pub error: Option<String>,
    pub installed: Vec<ServerInstalledPlugin>,
    pub desired: Vec<ServerPlugin>,
    pub drift: Vec<Drift>,
    pub last_operations: Vec<PluginOperation>,
}

/// The operations listed when no limit is given, and the most that can be asked for.
pub const DEFAULT_OPERATION_LIMIT: i32 = 100;
pub const MAX_OPERATION_LIMIT: i32 = 1000;
/// The most operation ids one query can name.
pub const MAX_OPERATION_IDS: usize = 1000;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OperationQuery {
    /// These operations; or, when empty, the newest matching the filters.
    pub ids: Vec<PluginOperationId>,
    pub server_id: Option<JobworkerpServerId>,
    pub plugin_id: Option<String>,
    pub limit: Option<i32>,
}

/// Where what a server has differs from what is wanted on it. Files left without a runner do
/// not count as installed; a version jobworkerp has no record of is not taken as different.
pub(crate) fn drift(desired: &[ServerPlugin], installed: &[ServerInstalledPlugin]) -> Vec<Drift> {
    use proto::jobworkerp_conductor::data::ServerInstalledPluginState as State;
    desired
        .iter()
        .filter_map(|wanted| {
            let entry = installed
                .iter()
                .filter(|i| i.plugin_id == wanted.plugin_id)
                .find(|i| i.state != State::FilesOnly as i32);
            let kind = match entry {
                None => DriftKind::Missing,
                Some(e)
                    if e.version.is_some()
                        && (e.version.as_deref() != Some(wanted.version.as_str())
                            || e.variant.as_deref() != Some(wanted.variant.as_str())) =>
                {
                    DriftKind::Different
                }
                Some(e) if e.state != State::Loaded as i32 => DriftKind::NotLoaded,
                Some(_) => return None,
            };
            Some(Drift {
                plugin_id: wanted.plugin_id.clone(),
                kind,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use proto::jobworkerp_conductor::data::ServerInstalledPluginState as State;

    fn wanted(plugin: &str, version: &str) -> ServerPlugin {
        ServerPlugin {
            server_id: Some(JobworkerpServerId { value: 1 }),
            plugin_id: plugin.to_string(),
            version: version.to_string(),
            variant: "cpu".to_string(),
            updated_at: 0,
        }
    }

    fn has(plugin: &str, version: Option<&str>, state: State) -> ServerInstalledPlugin {
        ServerInstalledPlugin {
            plugin_id: plugin.to_string(),
            runner_name: plugin.to_string(),
            state: state as i32,
            version: version.map(str::to_string),
            variant: version.map(|_| "cpu".to_string()),
            sha256: None,
            runner_id: None,
        }
    }

    fn kinds(
        desired: &[ServerPlugin],
        installed: &[ServerInstalledPlugin],
    ) -> Vec<(String, DriftKind)> {
        drift(desired, installed)
            .into_iter()
            .map(|d| (d.plugin_id, d.kind))
            .collect()
    }

    #[test]
    fn what_is_wanted_and_missing_different_or_not_loaded_is_drift() {
        let desired = [
            wanted("same", "1.0.0"),
            wanted("missing", "1.0.0"),
            wanted("files", "1.0.0"),
            wanted("older", "2.0.0"),
            wanted("unloaded", "1.0.0"),
            wanted("unrecorded", "1.0.0"),
        ];
        let installed = [
            has("same", Some("1.0.0"), State::Loaded),
            has("files", Some("1.0.0"), State::FilesOnly),
            has("older", Some("1.0.0"), State::Loaded),
            has("unloaded", Some("1.0.0"), State::NotLoaded),
            has("unrecorded", None, State::Loaded),
            has("unwanted", Some("1.0.0"), State::Loaded),
        ];
        assert_eq!(
            kinds(&desired, &installed),
            [
                ("missing".to_string(), DriftKind::Missing),
                ("files".to_string(), DriftKind::Missing),
                ("older".to_string(), DriftKind::Different),
                ("unloaded".to_string(), DriftKind::NotLoaded),
            ]
        );
    }

    #[test]
    fn another_variant_is_different() {
        let mut gpu = has("p", Some("1.0.0"), State::Loaded);
        gpu.variant = Some("cuda".to_string());
        assert_eq!(
            kinds(&[wanted("p", "1.0.0")], &[gpu]),
            [("p".to_string(), DriftKind::Different)]
        );
    }
}
