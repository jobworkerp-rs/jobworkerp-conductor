use anyhow::Result;
use proto::jobworkerp_conductor::data::{
    CronSchedulerData, JobworkerpServerId, WorkerExecution, WorkflowExecution,
};
use std::collections::HashSet;

/// Validate oneof execution_target for Create/Update requests.
///
/// Each proto Data type has its own ExecutionTarget enum (different Rust types due to
/// different oneof field numbers), but the variant structure is identical: Workflow(WorkflowExecution)
/// and Worker(WorkerExecution). This macro generates a type-specific validation function
/// to avoid duplicating the same logic across CronScheduler, SlackEventHandler, and
/// WorkerResultHandler gRPC services.
///
/// Usage in gRPC service modules:
/// ```ignore
/// shared::define_validate_execution_target!(
///     CronSchedulerData,
///     proto::jobworkerp_conductor::data::cron_scheduler_data
/// );
/// ```
#[macro_export]
macro_rules! define_validate_execution_target {
    ($data_type:ty, $et_mod:path) => {
        #[allow(dead_code)]
        fn validate_execution_target(data: &$data_type) -> Result<(), tonic::Status> {
            use $et_mod as et;
            shared::validation::validate_execution_target_impl(
                data.execution_target.as_ref().map(|t| match t {
                    et::ExecutionTarget::Workflow(wf) => {
                        shared::validation::ExecutionTargetRef::Workflow(wf)
                    }
                    et::ExecutionTarget::Worker(w) => {
                        shared::validation::ExecutionTargetRef::Worker(w)
                    }
                }),
                &data.workflow_url,
            )
            .map_err(|msg| tonic::Status::invalid_argument(msg))
        }
    };
}

/// App-layer variant: returns anyhow::Result instead of tonic::Status.
/// Used in App layer (CronSchedulerApp, WorkerResultHandlerApp) where tonic is not available.
/// Errors are `infra::error::UiEventHandlerError::InvalidArgument` so that they reach clients
/// as invalid input, so the calling crate must depend on `infra`.
///
/// Usage in App layer impl blocks:
/// ```ignore
/// shared::define_validate_execution_target_app!(
///     CronSchedulerData,
///     proto::jobworkerp_conductor::data::cron_scheduler_data
/// );
/// ```
#[macro_export]
macro_rules! define_validate_execution_target_app {
    ($data_type:ty, $et_mod:path) => {
        /// Validate execution_target: either worker_name or workflow_url must be specified.
        /// App layer should be independently safe even without gRPC layer validation.
        #[allow(dead_code)]
        fn validate_execution_target(data: &$data_type) -> anyhow::Result<()> {
            use $et_mod as et;
            shared::validation::validate_execution_target_impl(
                data.execution_target.as_ref().map(|t| match t {
                    et::ExecutionTarget::Workflow(wf) => {
                        shared::validation::ExecutionTargetRef::Workflow(wf)
                    }
                    et::ExecutionTarget::Worker(w) => {
                        shared::validation::ExecutionTargetRef::Worker(w)
                    }
                }),
                &data.workflow_url,
            )
            .map_err(|msg| infra::error::UiEventHandlerError::InvalidArgument(msg).into())
        }
    };
}

/// Normalized execution target reference for validation
pub enum ExecutionTargetRef<'a> {
    Workflow(&'a WorkflowExecution),
    Worker(&'a WorkerExecution),
}

/// Shared validation logic for execution_target oneof.
/// Returns Ok(()) or Err(error_message).
/// Called via the `define_validate_execution_target!` macro.
pub fn validate_execution_target_impl(
    execution_target: Option<ExecutionTargetRef>,
    deprecated_workflow_url: &str,
) -> Result<(), String> {
    match execution_target {
        Some(ExecutionTargetRef::Workflow(wf)) => {
            if wf.workflow_url.is_empty() {
                return Err("WorkflowExecution.workflow_url must not be empty".to_string());
            }
            if !deprecated_workflow_url.is_empty() {
                tracing::warn!(
                    "Both execution_target and deprecated workflow_url are set; execution_target takes precedence"
                );
            }
            Ok(())
        }
        Some(ExecutionTargetRef::Worker(w)) => {
            if w.worker_name.is_empty() {
                return Err("WorkerExecution.worker_name must not be empty".to_string());
            }
            if !deprecated_workflow_url.is_empty() {
                tracing::warn!(
                    "Both execution_target(worker) and deprecated workflow_url are set; execution_target takes precedence"
                );
            }
            Ok(())
        }
        None => {
            if !deprecated_workflow_url.is_empty() {
                Ok(())
            } else {
                Err("execution_target or workflow_url must be specified".to_string())
            }
        }
    }
}

/// Validate a crontab expression with the same parser the scheduler uses at runtime
/// (`Job::new_async_tz`), so that an expression accepted here can always be scheduled.
/// The timezone does not affect syntax, so UTC is used.
pub fn validate_crontab(crontab: &str) -> Result<(), String> {
    if crontab.trim().is_empty() {
        return Err("crontab must not be empty".to_string());
    }
    tokio_cron_scheduler::Job::new_async_tz(crontab, chrono::Utc, |_, _| Box::pin(async {}))
        .map(|_| ())
        .map_err(|e| format!("Invalid crontab '{crontab}': {e}"))
}

/// Most servers a cron scheduler may run on: each firing enqueues on all of them at once.
pub const MAX_CRON_SCHEDULER_SERVERS: usize = 32;

/// Brings the scheduler's servers into one shape before they are checked or stored.
///
/// Id 0 is the proto default and means "not set". Old clients only send the deprecated single
/// server (field 2), so it becomes the list when the list is empty; otherwise the list wins.
/// Field 2 then mirrors the first of the list, which is what old clients read.
pub fn normalize_cron_scheduler_servers(data: &mut CronSchedulerData) {
    data.jobworkerp_server_ids.retain(|id| id.value != 0);
    if data.jobworkerp_server_ids.is_empty() {
        if let Some(id) = data.jobworkerp_server_id.filter(|id| id.value != 0) {
            data.jobworkerp_server_ids.push(id);
        }
    }
    data.jobworkerp_server_id = data.jobworkerp_server_ids.first().copied();
}

/// Validate a normalized server list (see [`normalize_cron_scheduler_servers`]).
pub fn validate_cron_scheduler_servers(ids: &[JobworkerpServerId]) -> Result<(), String> {
    if ids.is_empty() {
        return Err("at least one jobworkerp server must be specified".to_string());
    }
    if ids.len() > MAX_CRON_SCHEDULER_SERVERS {
        return Err(format!(
            "at most {MAX_CRON_SCHEDULER_SERVERS} jobworkerp servers can be specified, got {}",
            ids.len()
        ));
    }
    let mut seen = HashSet::new();
    match ids.iter().find(|id| !seen.insert(id.value)) {
        Some(id) => Err(format!(
            "jobworkerp server {} is specified more than once",
            id.value
        )),
        None => Ok(()),
    }
}

/// 引数文字列のバリデーション
///
/// argsの内容の正否は処理側が判断するため、空であってもエラーではない。
/// 最大容量チェックのみを実施する。
pub fn validate_args(args: &Option<String>) -> Result<()> {
    const MAX_ARGS_SIZE: usize = 65536; // 64KB

    if let Some(args_str) = args {
        if args_str.len() > MAX_ARGS_SIZE {
            return Err(anyhow::anyhow!(
                "Arguments size ({} bytes) exceeds maximum allowed size ({} bytes)",
                args_str.len(),
                MAX_ARGS_SIZE
            ));
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_validate_args_none() {
        let result = validate_args(&None);
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_args_empty_string() {
        let result = validate_args(&Some(String::new()));
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_args_valid_size() {
        let args = Some("a".repeat(1024));
        let result = validate_args(&args);
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_args_boundary_size() {
        let args = Some("a".repeat(65536)); // Exactly 64KB
        let result = validate_args(&args);
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_args_exceeds_size() {
        let args = Some("a".repeat(65537)); // 64KB + 1
        let result = validate_args(&args);
        assert!(result.is_err());

        let error_msg = result.unwrap_err().to_string();
        assert!(error_msg
            .contains("Arguments size (65537 bytes) exceeds maximum allowed size (65536 bytes)"));
    }

    #[test]
    fn test_validate_args_json_format() {
        let args = Some(r#"{"key": "value", "number": 42}"#.to_string());
        let result = validate_args(&args);
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_args_plain_text() {
        let args = Some("env=production,batch_size=100".to_string());
        let result = validate_args(&args);
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_args_utf8_content() {
        let args = Some("日本語テキスト😀".to_string());
        let result = validate_args(&args);
        assert!(result.is_ok());
    }

    #[test]
    fn test_validate_crontab_accepts_six_fields() {
        assert!(validate_crontab("0 */5 * * * *").is_ok());
        assert!(validate_crontab("*/10 * * * * *").is_ok());
    }

    #[test]
    fn test_validate_crontab_rejects_invalid() {
        for expr in ["invalid", "", "   ", "* *", "99 * * * * *"] {
            assert!(validate_crontab(expr).is_err(), "should reject {expr:?}");
        }
    }

    fn server(value: i64) -> JobworkerpServerId {
        JobworkerpServerId { value }
    }

    fn normalized(
        single: Option<i64>,
        list: &[i64],
    ) -> (Option<JobworkerpServerId>, Vec<JobworkerpServerId>) {
        let mut data = CronSchedulerData {
            jobworkerp_server_id: single.map(server),
            jobworkerp_server_ids: list.iter().copied().map(server).collect(),
            ..Default::default()
        };
        normalize_cron_scheduler_servers(&mut data);
        (data.jobworkerp_server_id, data.jobworkerp_server_ids)
    }

    #[test]
    fn normalize_turns_the_deprecated_single_server_into_the_list() {
        assert_eq!(normalized(Some(3), &[]), (Some(server(3)), vec![server(3)]));
    }

    #[test]
    fn normalize_prefers_the_list_and_sets_its_first_as_the_single_server() {
        assert_eq!(
            normalized(Some(9), &[4, 5]),
            (Some(server(4)), vec![server(4), server(5)])
        );
    }

    #[test]
    fn normalize_drops_unset_ids() {
        assert_eq!(normalized(Some(0), &[0]), (None, vec![]));
        assert_eq!(
            normalized(Some(7), &[0, 2]),
            (Some(server(2)), vec![server(2)])
        );
        assert_eq!(
            normalized(Some(7), &[0]),
            (Some(server(7)), vec![server(7)])
        );
    }

    #[test]
    fn validate_servers_accepts_one_to_the_maximum() {
        assert!(validate_cron_scheduler_servers(&[server(1)]).is_ok());
        let max: Vec<_> = (1..=MAX_CRON_SCHEDULER_SERVERS as i64)
            .map(server)
            .collect();
        assert!(validate_cron_scheduler_servers(&max).is_ok());
    }

    #[test]
    fn validate_servers_rejects_empty_duplicated_and_too_many() {
        let empty = validate_cron_scheduler_servers(&[]).unwrap_err();
        assert!(empty.contains("at least one"), "{empty}");
        let duplicated =
            validate_cron_scheduler_servers(&[server(1), server(2), server(1)]).unwrap_err();
        assert!(duplicated.contains("server 1"), "{duplicated}");
        let too_many: Vec<_> = (1..=MAX_CRON_SCHEDULER_SERVERS as i64 + 1)
            .map(server)
            .collect();
        let error = validate_cron_scheduler_servers(&too_many).unwrap_err();
        assert!(error.contains("at most 32"), "{error}");
    }

    // validate_execution_target_impl tests

    #[test]
    fn test_execution_target_workflow_ok() {
        let wf = WorkflowExecution {
            workflow_url: "https://example.com/wf.yml".to_string(),
            channel: None,
        };
        let result = validate_execution_target_impl(Some(ExecutionTargetRef::Workflow(&wf)), "");
        assert!(result.is_ok());
    }

    #[test]
    fn test_execution_target_worker_ok() {
        let w = WorkerExecution {
            worker_name: "my-worker".to_string(),
            r#using: Some("run".to_string()),
        };
        let result = validate_execution_target_impl(Some(ExecutionTargetRef::Worker(&w)), "");
        assert!(result.is_ok());
    }

    #[test]
    fn test_execution_target_workflow_empty_url_error() {
        let wf = WorkflowExecution {
            workflow_url: "".to_string(),
            channel: None,
        };
        let result = validate_execution_target_impl(Some(ExecutionTargetRef::Workflow(&wf)), "");
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .contains("workflow_url must not be empty"));
    }

    #[test]
    fn test_execution_target_worker_empty_name_error() {
        let w = WorkerExecution {
            worker_name: "".to_string(),
            r#using: None,
        };
        let result = validate_execution_target_impl(Some(ExecutionTargetRef::Worker(&w)), "");
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .contains("worker_name must not be empty"));
    }

    #[test]
    fn test_execution_target_none_with_fallback_ok() {
        let result = validate_execution_target_impl(None, "https://example.com/wf.yml");
        assert!(result.is_ok());
    }

    #[test]
    fn test_execution_target_none_without_fallback_error() {
        let result = validate_execution_target_impl(None, "");
        assert!(result.is_err());
        assert!(result
            .unwrap_err()
            .contains("execution_target or workflow_url must be specified"));
    }
}
