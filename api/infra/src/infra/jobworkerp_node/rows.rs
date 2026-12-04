use proto::jobworkerp_conductor::data::JobworkerpServerId;

/// A jobworkerp server created by self-registration. Its presence is what
/// tells a self-registered server from one added by hand or by bootstrap.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeRecord {
    pub jobworkerp_server_id: JobworkerpServerId,
    /// `jobworkerp_outbound.registry.v1.NodeKind`
    pub kind: i32,
    pub version: String,
    pub created_at: i64,
    pub updated_at: i64,
}

/// One process keeping a node registered.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegistrarRecord {
    pub jobworkerp_server_id: JobworkerpServerId,
    pub registrar_id: String,
    pub registered_at: i64,
    pub last_heartbeat_at: i64,
}

// db row definitions
#[derive(sqlx::FromRow)]
pub struct NodeRow {
    pub jobworkerp_server_id: i64,
    pub kind: i32,
    pub version: String,
    pub created_at: i64,
    pub updated_at: i64,
}

impl From<NodeRow> for NodeRecord {
    fn from(row: NodeRow) -> Self {
        Self {
            jobworkerp_server_id: JobworkerpServerId {
                value: row.jobworkerp_server_id,
            },
            kind: row.kind,
            version: row.version,
            created_at: row.created_at,
            updated_at: row.updated_at,
        }
    }
}

#[derive(sqlx::FromRow)]
pub struct RegistrarRow {
    pub jobworkerp_server_id: i64,
    pub registrar_id: String,
    pub registered_at: i64,
    pub last_heartbeat_at: i64,
}

impl From<RegistrarRow> for RegistrarRecord {
    fn from(row: RegistrarRow) -> Self {
        Self {
            jobworkerp_server_id: JobworkerpServerId {
                value: row.jobworkerp_server_id,
            },
            registrar_id: row.registrar_id,
            registered_at: row.registered_at,
            last_heartbeat_at: row.last_heartbeat_at,
        }
    }
}
