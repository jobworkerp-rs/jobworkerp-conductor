use proto::jobworkerp_conductor::data::{
    JobworkerpServerId, PluginOperation, PluginOperationData, PluginOperationId, ServerPlugin,
};

/// A plugin wanted on a server.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct ServerPluginRow {
    pub jobworkerp_server_id: i64,
    pub plugin_id: String,
    pub version: String,
    pub variant: String,
    pub updated_at: i64,
}

impl From<ServerPluginRow> for ServerPlugin {
    fn from(row: ServerPluginRow) -> Self {
        Self {
            server_id: Some(JobworkerpServerId {
                value: row.jobworkerp_server_id,
            }),
            plugin_id: row.plugin_id,
            version: row.version,
            variant: row.variant,
            updated_at: row.updated_at,
        }
    }
}

/// An install or uninstall of a plugin on a server. `active` is left out: it only keeps the
/// unfinished operations unique, and `status` says the same.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
pub struct PluginOperationRow {
    pub id: i64,
    pub jobworkerp_server_id: i64,
    pub plugin_id: String,
    pub action: i32,
    pub version: Option<String>,
    pub variant: Option<String>,
    pub status: i32,
    pub phase: Option<i32>,
    pub bytes_done: i64,
    pub bytes_total: Option<i64>,
    pub source: i32,
    pub sha256: Option<String>,
    pub previous_version: Option<String>,
    pub runner_id: Option<i64>,
    pub error_code: Option<String>,
    pub error_details: Option<String>,
    pub error: Option<String>,
    pub outcome_uncertain: bool,
    pub owner: String,
    pub created_at: i64,
    pub updated_at: i64,
    pub finished_at: Option<i64>,
}

impl From<PluginOperationRow> for PluginOperation {
    fn from(row: PluginOperationRow) -> Self {
        let bytes = |b: i64| u64::try_from(b).unwrap_or_default();
        Self {
            id: Some(PluginOperationId { value: row.id }),
            data: Some(PluginOperationData {
                server_id: Some(JobworkerpServerId {
                    value: row.jobworkerp_server_id,
                }),
                plugin_id: row.plugin_id,
                action: row.action,
                version: row.version,
                variant: row.variant,
                status: row.status,
                phase: row.phase,
                bytes_done: bytes(row.bytes_done),
                bytes_total: row.bytes_total.map(bytes),
                source: row.source,
                sha256: row.sha256,
                previous_version: row.previous_version,
                runner_id: row.runner_id,
                error_code: row.error_code,
                error_details: row.error_details,
                error: row.error,
                outcome_uncertain: row.outcome_uncertain,
                created_at: row.created_at,
                updated_at: row.updated_at,
                finished_at: row.finished_at,
            }),
        }
    }
}
