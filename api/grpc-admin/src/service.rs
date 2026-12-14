pub mod config_management;
pub mod cron_scheduler;
pub mod error_handle;
pub mod execution_status;
pub mod jobworkerp_server;
pub mod node_registration;
pub mod plugin;
pub mod slack_event_handler;
pub mod target_readiness;
pub mod worker_result_handler;

use proto::jobworkerp_conductor::data::JobworkerpServerId;

/// Id 0 is the protobuf default, so it means a server id that was not set. The rest of the
/// request's shape is checked by the app, for every interface alike.
pub(crate) fn no_unset_ids<'a>(
    ids: impl IntoIterator<Item = &'a JobworkerpServerId>,
    field: &str,
) -> Result<(), String> {
    match ids.into_iter().any(|id| id.value == 0) {
        true => Err(format!("{field} must not contain an unset server id")),
        false => Ok(()),
    }
}
