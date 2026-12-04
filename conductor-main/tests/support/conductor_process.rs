//! Runs the built conductor-main (and, for some tests, a jobworkerp all-in-one
//! binary) as child processes with their own SQLite file and port. Integration
//! tests exercise the real binaries this way, and each test gets a fresh
//! database even though the RDB pool is process-wide.
#![allow(dead_code)]

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::ExitStatus;
use std::time::Duration;

use conductor_main::bootstrap::connect_jobworkerp_server_service;
use grpc_admin::proto::jobworkerp_conductor::data::{JobworkerpServer, JobworkerpServerData};
use grpc_admin::proto::jobworkerp_conductor::service::{
    jobworkerp_server_service_client::JobworkerpServerServiceClient, FindByNameRequest,
};
use tempfile::TempDir;
use tonic::transport::Channel;

#[path = "jobworkerp_process.rs"]
mod jobworkerp_process;
use jobworkerp_process::{
    accepts_connections, clean_command, output_to, sqlite_url, STARTUP_TIMEOUT,
};
// Each test file uses only some of these.
#[allow(unused_imports)]
pub use jobworkerp_process::{
    all_in_one_binary, free_port, local_addr, poll_until, send_signal, ChildGuard,
    JobworkerpProcess,
};

pub const STOP_TIMEOUT: Duration = Duration::from_secs(15);
/// Retry budget of the admin client; the process is already listening by then.
pub const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

pub struct ConductorProcess {
    process: ChildGuard,
    addr: SocketAddr,
    log_path: PathBuf,
}

impl ConductorProcess {
    /// Starts `conductor-main` in its default serve mode.
    pub fn spawn() -> Self {
        Self::spawn_with_env(&[])
    }

    /// Like [`Self::spawn`], with extra environment variables.
    pub fn spawn_with_env(envs: &[(&str, &str)]) -> Self {
        Self::spawn_with_args(TempDir::new().expect("create workspace"), &[], envs)
    }

    /// Starts `conductor-main serve --legacy-mode` with `workflows_toml` as
    /// its settings file. Legacy mode serves no admin API, so use
    /// [`Self::wait_for_log`] instead of [`Self::wait_until_ready`].
    pub fn spawn_legacy(workflows_toml: &str) -> Self {
        Self::spawn_legacy_with_env(workflows_toml, &[])
    }

    /// Like [`Self::spawn_legacy`], with extra environment variables.
    pub fn spawn_legacy_with_env(workflows_toml: &str, envs: &[(&str, &str)]) -> Self {
        let workspace = TempDir::new().expect("create workspace");
        let settings = workspace.path().join("workflows.toml");
        std::fs::write(&settings, workflows_toml).expect("write workflows.toml");
        let settings = settings.to_str().expect("utf-8 path").to_string();
        Self::spawn_with_args(
            workspace,
            &["serve", "--legacy-mode", "--file-settings-toml", &settings],
            envs,
        )
    }

    fn spawn_with_args(workspace: TempDir, args: &[&str], envs: &[(&str, &str)]) -> Self {
        let addr = local_addr();
        let log_path = workspace.path().join("stdout.log");
        let mut command = clean_command(
            Path::new(env!("CARGO_BIN_EXE_conductor-main")),
            workspace.path(),
        );
        command
            .args(args)
            .env("GRPC_ADDR", addr.to_string())
            .env(
                "SQLITE_URL",
                sqlite_url(workspace.path(), "conductor.sqlite3"),
            )
            .env("SQLITE_MAX_CONNECTIONS", "5")
            .env("NOTIFICATION_TYPE", "channel")
            // conductor-main refuses to start without the memory cache settings.
            .env("MEMORY_CACHE_NUM_COUNTERS", "12960")
            .env("MEMORY_CACHE_MAX_COST", "1000000")
            .env("MEMORY_CACHE_USE_METRICS", "false")
            // Without RUST_LOG the tracing filter passes errors only.
            .env("RUST_LOG", "info")
            .envs(envs.iter().copied());
        let child = output_to(&mut command, &log_path)
            .spawn()
            .expect("spawn conductor-main");

        Self {
            process: ChildGuard { child, workspace },
            addr,
            log_path,
        }
    }

    pub fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    /// Waits until `ready` holds; fails at once if the process exits first
    /// instead of waiting out the timeout.
    fn wait_for(&mut self, what: &str, mut ready: impl FnMut(&Self) -> bool) {
        let done = poll_until(STARTUP_TIMEOUT, || {
            if let Some(status) = self.try_wait() {
                panic!("conductor-main exited with {status:?}:\n{}", self.log());
            }
            ready(self).then_some(())
        });
        assert!(
            done.is_some(),
            "conductor-main never {what}:\n{}",
            self.log()
        );
    }

    /// Waits until the admin gRPC port accepts connections.
    pub fn wait_until_ready(&mut self) {
        let addr = self.addr;
        self.wait_for(&format!("listened on {addr}"), |_| {
            accepts_connections(addr)
        });
    }

    /// Waits until the log contains `needle`.
    pub fn wait_for_log(&mut self, needle: &str) {
        self.wait_for(&format!("logged {needle:?}"), |process| {
            process.log().contains(needle)
        });
    }

    /// Sends `signal` and asserts that the process exits with 0 in time.
    pub fn assert_stops_cleanly_on(&mut self, signal: &str) {
        self.signal(signal);
        let status = self
            .wait_for_exit(STOP_TIMEOUT)
            .unwrap_or_else(|| panic!("SIG{signal} did not stop conductor-main:\n{}", self.log()));
        assert!(
            status.success(),
            "SIG{signal} must exit with 0, got {status:?}:\n{}",
            self.log()
        );
    }

    /// Waits until ready, then connects to the JobworkerpServer service.
    pub async fn admin_client(&mut self) -> JobworkerpServerServiceClient<Channel> {
        self.wait_until_ready();
        connect_jobworkerp_server_service(&self.url(), CONNECT_TIMEOUT)
            .await
            .expect("connect to the conductor admin API")
    }

    /// Sends a signal by name (e.g. "TERM", "INT") with the system `kill`.
    pub fn signal(&self, name: &str) {
        send_signal(self.process.child.id(), name);
    }

    fn try_wait(&mut self) -> Option<ExitStatus> {
        self.process.child.try_wait().expect("poll conductor-main")
    }

    /// The exit status, or None if the process is still running after `timeout`.
    pub fn wait_for_exit(&mut self, timeout: Duration) -> Option<ExitStatus> {
        poll_until(timeout, || self.try_wait())
    }

    /// Everything the process wrote to stdout and stderr so far.
    pub fn log(&self) -> String {
        std::fs::read_to_string(&self.log_path).unwrap_or_default()
    }
}

/// A JobworkerpServer record with the given name and port on 127.0.0.1.
pub fn server_data(name: &str, port: &str) -> JobworkerpServerData {
    JobworkerpServerData {
        name: name.to_string(),
        host: "127.0.0.1".to_string(),
        port: port.to_string(),
        ssl_enabled: false,
        description: None,
        enabled: true,
        created_at: 0,
        updated_at: 0,
    }
}

pub async fn find_server_by_name(
    client: &mut JobworkerpServerServiceClient<Channel>,
    name: &str,
) -> Option<JobworkerpServer> {
    client
        .find_by_name(FindByNameRequest {
            name: name.to_string(),
        })
        .await
        .expect("find_by_name")
        .into_inner()
        .data
}
