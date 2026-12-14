//! The calls to a server's `PluginService`, and the server facts the plugin compatibility
//! check reads. Every call has its own deadline, so a host that stops answering cannot keep a
//! plugin operation, or its record, from finishing.

use super::Connection;
use crate::app::server_operation::model::WorkerInstanceInfo;
use anyhow::Result;
use jobworkerp_client::client::plugin::{
    self, default_install_timeout, ArtifactDigest, PluginInstallSpec, PluginServiceError,
};
use jobworkerp_client::jobworkerp::data::{InstalledPlugin, PluginInstallCapabilities, RunnerId};
use jobworkerp_client::jobworkerp::service::{
    CountWorkerRequest, FindInstanceListRequest, FindRunnerListRequest, InstallPluginResponse,
    UninstallPluginResponse,
};
use std::collections::HashMap;
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, ReadBuf};

/// For the calls that only read (capabilities, the installed list, runners, workers).
const QUERY_LIMIT: Duration = Duration::from_secs(10);
/// jobworkerp removes the runner and its files; a minute is far more than it needs.
const UNINSTALL_LIMIT: Duration = Duration::from_secs(60);
/// Past the install deadline jobworkerp itself enforces, before taking the server as gone.
const INSTALL_GRACE: Duration = Duration::from_secs(5);
/// The most runners `RunnerService.FindListBy` returns at once.
const RUNNER_PAGE: i32 = 1000;
/// Where `RunnerService.FindListBy` stops paging.
const MAX_RUNNER_OFFSET: i64 = 10_000;

/// A call cut off at `limit` reads like jobworkerp's own deadline: the server may still have
/// carried it out ([`PluginServiceError::outcome_may_have_completed`]).
async fn within<T>(
    limit: Duration,
    call: impl Future<Output = Result<T, PluginServiceError>>,
) -> Result<T, PluginServiceError> {
    tokio::time::timeout(limit, call).await.unwrap_or_else(|_| {
        Err(PluginServiceError::from_status(
            tonic::Status::deadline_exceeded(format!(
                "no answer within {} seconds",
                limit.as_secs()
            )),
        ))
    })
}

fn no_metadata() -> HashMap<String, String> {
    HashMap::new()
}

impl Connection {
    fn plugin_client(&self) -> &jobworkerp_client::client::JobworkerpClient {
        &self.client.jobworkerp_client
    }

    pub(crate) async fn plugin_capabilities(
        &self,
    ) -> Result<PluginInstallCapabilities, PluginServiceError> {
        within(
            QUERY_LIMIT,
            plugin::get_capabilities(self.plugin_client(), &no_metadata()),
        )
        .await
    }

    pub(crate) async fn installed_plugins(
        &self,
    ) -> Result<Vec<InstalledPlugin>, PluginServiceError> {
        within(
            QUERY_LIMIT,
            plugin::find_installed_list(self.plugin_client(), &no_metadata()),
        )
        .await
    }

    pub(crate) async fn uninstall_plugin(
        &self,
        plugin_id: &str,
        force: bool,
    ) -> Result<UninstallPluginResponse, PluginServiceError> {
        within(
            UNINSTALL_LIMIT,
            plugin::uninstall(self.plugin_client(), &no_metadata(), plugin_id, force),
        )
        .await
    }

    /// Sends the file at `path`, whose size and digest were checked when it was prepared, and
    /// counts the bytes read for sending into `sent` (the operation's progress).
    pub(crate) async fn install_plugin(
        &self,
        spec: &PluginInstallSpec,
        path: &Path,
        digest: ArtifactDigest,
        sent: Arc<AtomicU64>,
    ) -> Result<InstallPluginResponse, PluginServiceError> {
        let limit = default_install_timeout(digest.size);
        let file = tokio::fs::File::open(path).await?;
        within(
            limit + INSTALL_GRACE,
            plugin::install_from_reader(
                self.plugin_client(),
                &no_metadata(),
                spec,
                digest,
                CountingReader { inner: file, sent },
                Some(limit),
            ),
        )
        .await
    }

    /// The worker instances that answer now: what the host is, for the compatibility check.
    pub(crate) async fn active_instances(&self) -> Result<Vec<WorkerInstanceInfo>> {
        limited(self.instances(FindInstanceListRequest {
            active_only: Some(true),
            ..Default::default()
        }))
        .await
    }

    /// The names of the server's runners. jobworkerp leaves out runners whose file is gone, so
    /// this may miss a name; its own install catches what is missed here.
    pub(crate) async fn runner_names(&self) -> Result<Vec<String>> {
        limited(async {
            let action = "listing runners";
            let mut names = Vec::new();
            let mut offset = 0;
            loop {
                let mut stream = self
                    .plugin_client()
                    .runner_client()
                    .await
                    .find_list_by(FindRunnerListRequest {
                        limit: Some(RUNNER_PAGE),
                        offset: Some(offset),
                        ..Default::default()
                    })
                    .await
                    .map_err(|s| self.failed(action, &s))?
                    .into_inner();
                let mut page = 0;
                while let Some(runner) = stream
                    .message()
                    .await
                    .map_err(|s| self.failed(action, &s))?
                {
                    page += 1;
                    names.extend(runner.data.map(|d| d.name));
                }
                offset += i64::from(page);
                if page < RUNNER_PAGE || offset >= MAX_RUNNER_OFFSET {
                    return Ok(names);
                }
            }
        })
        .await
    }

    pub(crate) async fn workers_using_runner(&self, runner: RunnerId) -> Result<u32> {
        limited(async {
            let count = self
                .plugin_client()
                .worker_client()
                .await
                .count_by(CountWorkerRequest {
                    runner_ids: vec![runner],
                    ..Default::default()
                })
                .await
                .map_err(|s| self.failed("counting the workers of the runner", &s))?
                .into_inner()
                .total;
            Ok(u32::try_from(count).unwrap_or(u32::MAX))
        })
        .await
    }
}

async fn limited<T>(call: impl Future<Output = Result<T>>) -> Result<T> {
    tokio::time::timeout(QUERY_LIMIT, call)
        .await
        .unwrap_or_else(|_| {
            Err(super::runtime_error(format!(
                "no answer within {} seconds",
                QUERY_LIMIT.as_secs()
            )))
        })
}

/// Counts what is read from the file into the operation's progress as it is sent.
struct CountingReader {
    inner: tokio::fs::File,
    sent: Arc<AtomicU64>,
}

impl AsyncRead for CountingReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let before = buf.filled().len();
        let polled = Pin::new(&mut self.inner).poll_read(cx, buf);
        if let Poll::Ready(Ok(())) = polled {
            let read = (buf.filled().len() - before) as u64;
            self.sent.fetch_add(read, Ordering::Relaxed);
        }
        polled
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    #[tokio::test]
    async fn the_bytes_read_for_sending_are_counted() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lib.so");
        std::fs::write(&path, vec![7u8; 300_000]).unwrap();
        let sent = Arc::new(AtomicU64::new(0));
        let mut reader = CountingReader {
            inner: tokio::fs::File::open(&path).await.unwrap(),
            sent: sent.clone(),
        };
        let mut first = vec![0u8; 1000];
        reader.read_exact(&mut first).await.unwrap();
        assert_eq!(sent.load(Ordering::Relaxed), 1000);
        let mut rest = Vec::new();
        reader.read_to_end(&mut rest).await.unwrap();
        assert_eq!(sent.load(Ordering::Relaxed), 300_000);
    }

    #[tokio::test]
    async fn a_call_past_its_limit_may_have_been_carried_out() {
        let err = within(Duration::from_millis(10), async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok::<(), PluginServiceError>(())
        })
        .await
        .unwrap_err();
        assert_eq!(err.code(), Some(tonic::Code::DeadlineExceeded));
        assert!(err.outcome_may_have_completed());
    }
}
