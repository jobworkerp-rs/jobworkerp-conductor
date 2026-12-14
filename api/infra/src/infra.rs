pub mod config_management;
pub mod cron_scheduler;
pub mod execution_ref;
pub mod jobworkerp_node;
pub mod jobworkerp_server;
pub mod module;
pub mod notification;
pub mod plugin_install;
pub(in crate::infra) mod resource;
pub mod slack_event_handler;
#[cfg(not(feature = "mysql"))]
pub(in crate::infra) mod sqlite_migration;
pub mod worker_result_handler;

use crate::error::UiEventHandlerError;
use anyhow::Result;
use command_utils::util::id_generator::{self, IDGenerator};
use infra_utils::infra::rdb::Rdb;
use std::sync::{Arc, Mutex};

#[derive(Clone)]
pub struct IdGeneratorWrapper {
    id_generator: Arc<Mutex<IDGenerator>>,
}

impl Default for IdGeneratorWrapper {
    fn default() -> Self {
        Self::new()
    }
}

impl IdGeneratorWrapper {
    pub fn new() -> Self {
        IdGeneratorWrapper {
            id_generator: Arc::new(Mutex::new(id_generator::new_generator_by_ip())),
        }
    }
    // thread safe
    pub fn generate_id(&self) -> Result<i64> {
        self.id_generator
            .lock()
            .map_err(|e| UiEventHandlerError::GenerateIdError(e.to_string()).into())
            .and_then(|mut g| g.generate())
    }
}

/// A transaction's connection: what writes spanning several statements run on.
pub type Connection = <Rdb as sqlx::Database>::Connection;

pub trait UseIdGenerator {
    fn id_generator(&self) -> &IdGeneratorWrapper;
}
