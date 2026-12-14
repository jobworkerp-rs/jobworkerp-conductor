//! The plugin install app over the test RDB, reading a registry served from 127.0.0.1.
#![allow(dead_code)]

#[path = "plugin_registry_server.rs"]
mod registry_server;
pub use registry_server::*;

use app::app::jobworkerp_server::JobworkerpServerAppImpl;
use app::app::notification::ConfigChangeNotificationServiceImpl;
use app::app::plugin_install::{PluginInstallAppImpl, PluginInstallSettings};
use infra::error::UiEventHandlerError;
use infra::infra::jobworkerp_server::rdb::JobworkerpServerRepositoryImpl;
use infra::infra::plugin_install::rdb::PluginInstallRepositoryImpl;
use infra::infra::IdGeneratorWrapper;
use infra_utils::infra::rdb::RdbPool;
use memory_utils::cache::stretto::{new_memory_cache, MemoryCacheConfig};
use std::sync::Arc;
use tempfile::TempDir;

/// The app over the test RDB, reading `registry`.
pub fn plugin_app(
    pool: &'static RdbPool,
    registry: &RegistryServer,
    work: &TempDir,
) -> PluginInstallAppImpl {
    let notification = Arc::new(
        ConfigChangeNotificationServiceImpl::new_memory_default().expect("in-memory notification"),
    );
    let servers = Arc::new(JobworkerpServerAppImpl::new(
        JobworkerpServerRepositoryImpl::new(IdGeneratorWrapper::new(), pool),
        new_memory_cache(&MemoryCacheConfig::default()),
        notification,
    ));
    let settings = PluginInstallSettings::new(
        &registry.url,
        true,
        64 * 1024 * 1024,
        work.path().join("plugins"),
    )
    .unwrap();
    PluginInstallAppImpl::new(
        servers,
        PluginInstallRepositoryImpl::new(IdGeneratorWrapper::new(), pool),
        &settings,
    )
    .unwrap()
}

/// The kind of an app error, as the admin API and MCP tell them apart.
pub fn kind(error: &anyhow::Error) -> &'static str {
    match error.downcast_ref::<UiEventHandlerError>() {
        Some(UiEventHandlerError::InvalidArgument(_)) => "invalid argument",
        Some(UiEventHandlerError::NotFound(_)) => "not found",
        Some(UiEventHandlerError::FailedPrecondition(_)) => "failed precondition",
        _ => "other",
    }
}
