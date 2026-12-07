//! Workers as the readiness check shows them: everything but the runner settings, which may
//! hold secrets such as API keys and are decoded only to be compared and shown as keyed digests.

use super::model::{RetryPolicySummary, WorkerSummary};
use super::requirements::WorkerFacts;
use command_utils::protobuf::ProtobufDescriptor;
use hmac::{Hmac, KeyInit, Mac};
use jobworkerp_client::jobworkerp::data::{
    QueueType, ResponseType, RetryType, RunnerData, WorkerData,
};
use jobworkerp_client::proto::JobworkerpProto;
use serde_json::Value;
use sha2::Sha256;

/// Marks the description of a worker the conductor UI manages; the UI defines it
/// (`managed-worker.ts`), so a change there must be made here too.
pub(crate) const MANAGED_WORKER_MARKER: &str = "[jobworkerp-conductor-ui]";

/// The settings as JSON under the runner's own schema, or None when they cannot be decoded.
pub(crate) fn decode_settings(runner: &RunnerData, settings: &[u8]) -> Option<Value> {
    let descriptor = JobworkerpProto::parse_runner_settings_schema_descriptor(runner).ok()??;
    let message = ProtobufDescriptor::get_message_from_bytes(descriptor, settings).ok()?;
    ProtobufDescriptor::message_to_json_value(&message).ok()
}

/// A keyed digest: with a key made for each response, digests match only within it, so short
/// secret values cannot be guessed by hashing candidates elsewhere.
pub(crate) fn digest(key: &[u8; 32], parts: &[&[u8]]) -> String {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC takes keys of any size");
    for part in parts {
        // The length keeps ("ab", "c") apart from ("a", "bc").
        mac.update(&(part.len() as u64).to_be_bytes());
        mac.update(part);
    }
    mac.finalize()
        .into_bytes()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// Equal settings get equal digests: decoded values hash as their JSON (serde_json sorts object
/// keys), so two encodings of one message agree. The schema is part of it, as settings under
/// different schemas are not the same settings.
pub(crate) fn settings_digest(key: &[u8; 32], worker: &WorkerFacts) -> String {
    let schema = worker.settings_schema.as_bytes();
    match &worker.settings_json {
        Some(value) => digest(key, &[schema, value.to_string().as_bytes()]),
        None => digest(key, &[schema, &worker.data.runner_settings]),
    }
}

/// jobworkerp's name for an enum value; the number itself for one this build does not know.
fn enum_name<E: TryFrom<i32>>(value: i32, name: impl Fn(&E) -> &'static str) -> String {
    E::try_from(value)
        .map(|e| name(&e).to_string())
        .unwrap_or_else(|_| value.to_string())
}

pub(crate) fn summary(worker: &WorkerFacts, key: &[u8; 32]) -> WorkerSummary {
    let data: &WorkerData = &worker.data;
    WorkerSummary {
        runner_name: worker.runner_name.clone(),
        channel: worker.channel().into_name(),
        retry_policy: data.retry_policy.as_ref().map(|p| RetryPolicySummary {
            kind: enum_name(p.r#type, RetryType::as_str_name),
            interval: p.interval,
            max_interval: p.max_interval,
            max_retry: p.max_retry,
            basis: p.basis,
        }),
        queue_type: enum_name(data.queue_type, QueueType::as_str_name),
        response_type: enum_name(data.response_type, ResponseType::as_str_name),
        store_success: data.store_success,
        store_failure: data.store_failure,
        use_static: data.use_static,
        broadcast_results: data.broadcast_results,
        periodic_interval: data.periodic_interval,
        settings_digest: settings_digest(key, worker),
        settings_schema_digest: digest(key, &[worker.settings_schema.as_bytes()]),
        managed: data.description.starts_with(MANAGED_WORKER_MARKER),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use jobworkerp_client::jobworkerp::data::RetryPolicy;
    use serde_json::json;

    const KEY: [u8; 32] = [7; 32];

    #[test]
    fn digests_differ_by_key_and_by_schema() {
        let worker = facts(Some(json!({"x": 1})), vec![1]);
        assert_ne!(
            settings_digest(&KEY, &worker),
            settings_digest(&[8; 32], &worker)
        );
        let mut other_schema = worker.clone();
        other_schema.settings_schema = "message T {}".to_string();
        assert_ne!(
            settings_digest(&KEY, &worker),
            settings_digest(&KEY, &other_schema)
        );
    }

    fn facts(settings_json: Option<Value>, bytes: Vec<u8>) -> WorkerFacts {
        WorkerFacts {
            data: WorkerData {
                name: "w".to_string(),
                description: format!("{MANAGED_WORKER_MARKER} inline"),
                runner_settings: bytes,
                channel: Some("llm".to_string()),
                retry_policy: Some(RetryPolicy {
                    r#type: RetryType::Exponential as i32,
                    max_retry: 2,
                    ..Default::default()
                }),
                queue_type: QueueType::WithBackup as i32,
                response_type: ResponseType::Direct as i32,
                ..Default::default()
            },
            runner_name: "WORKFLOW".to_string(),
            settings_schema: "message S {}".to_string(),
            settings_json,
        }
    }

    #[test]
    fn equal_settings_have_equal_digests_and_different_ones_differ() {
        let a = facts(Some(json!({"x": 1, "y": "s"})), vec![1]);
        let reencoded = facts(Some(json!({"y": "s", "x": 1})), vec![2]);
        let other = facts(Some(json!({"x": 2, "y": "s"})), vec![1]);
        assert_eq!(settings_digest(&KEY, &a), settings_digest(&KEY, &reencoded));
        assert_ne!(settings_digest(&KEY, &a), settings_digest(&KEY, &other));
        assert_eq!(
            settings_digest(&KEY, &facts(None, vec![7])),
            settings_digest(&KEY, &facts(None, vec![7]))
        );
        assert_ne!(
            settings_digest(&KEY, &facts(None, vec![7])),
            settings_digest(&KEY, &facts(None, vec![8]))
        );
    }

    #[test]
    fn the_digest_is_keyed_and_hides_the_settings() {
        let worker = facts(Some(json!({"api_key": "secret"})), vec![]);
        let digest = settings_digest(&KEY, &worker);
        assert_eq!(digest.len(), 64);
        assert!(!digest.contains("secret"));
        // A plain SHA-256 of the same JSON would let a guess be checked offline.
        use sha2::Digest;
        let plain: String = Sha256::digest(json!({"api_key": "secret"}).to_string().as_bytes())
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        assert_ne!(digest, plain);
    }

    #[test]
    fn the_summary_names_enums_and_tells_managed_workers() {
        let summary = summary(&facts(Some(json!({})), vec![]), &KEY);
        assert_eq!(summary.runner_name, "WORKFLOW");
        assert_eq!(summary.channel.as_deref(), Some("llm"));
        assert_eq!(summary.queue_type, "WITH_BACKUP");
        assert_eq!(summary.response_type, "DIRECT");
        let retry = summary.retry_policy.unwrap();
        assert_eq!(retry.kind, "EXPONENTIAL");
        assert_eq!(retry.max_retry, 2);
        assert!(summary.managed);
    }
}
