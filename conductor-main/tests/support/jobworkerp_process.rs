//! Runs a jobworkerp all-in-one binary as a child process with its own SQLite
//! file and port. Shared by the integration tests of several crates through
//! `#[path]`, so it depends on nothing but std and tempfile.
#![allow(dead_code)]

use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};

use tempfile::TempDir;

pub const STARTUP_TIMEOUT: Duration = Duration::from_secs(30);
pub const POLL_INTERVAL: Duration = Duration::from_millis(50);
/// Where a jobworkerp process writes its output, inside its workspace.
const OUTPUT_FILE: &str = "all-in-one.out";

/// A port that was free when asked; the OS does not reuse it immediately.
pub fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .expect("reserve a local port")
        .port()
}

/// Calls `check` until it returns Some, or returns None after `timeout`.
pub fn poll_until<T>(timeout: Duration, mut check: impl FnMut() -> Option<T>) -> Option<T> {
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(value) = check() {
            return Some(value);
        }
        if Instant::now() >= deadline {
            return None;
        }
        sleep(POLL_INTERVAL);
    }
}

pub fn accepts_connections(addr: SocketAddr) -> bool {
    TcpStream::connect_timeout(&addr, POLL_INTERVAL).is_ok()
}

/// A command for `binary` running in `workspace` with nothing inherited but
/// PATH, so settings of the developer's shell or a `.env` in a parent
/// directory cannot leak into the test. Logs go to `workspace`.
pub fn clean_command(binary: &Path, workspace: &Path) -> Command {
    let mut command = Command::new(binary);
    command
        .current_dir(workspace)
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        // Both must be set, or the whole LOG_ config falls back to defaults.
        .env("LOG_USE_STDOUT", "true")
        .env("LOG_USE_JSON", "false")
        .env("LOG_FILE_DIR", workspace.join("log"));
    command
}

/// Sends stdout and stderr of `command` to a new file at `path`, so a failing
/// test can show what the process said.
pub fn output_to<'a>(command: &'a mut Command, path: &Path) -> &'a mut Command {
    let file = std::fs::File::create(path).expect("create the output file");
    command
        .stdout(Stdio::from(
            file.try_clone().expect("share the output file"),
        ))
        .stderr(Stdio::from(file))
}

/// Sends a signal by name (e.g. "TERM", "STOP") with the system `kill`.
pub fn send_signal(pid: u32, name: &str) {
    let status = Command::new("kill")
        .arg(format!("-{name}"))
        .arg(pid.to_string())
        .status()
        .expect("run kill");
    assert!(status.success(), "kill -{name} failed");
}

pub fn sqlite_url(workspace: &Path, file: &str) -> String {
    format!("sqlite://{}", workspace.join(file).display())
}

pub fn local_addr() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], free_port()))
}

/// A child process killed when dropped, together with its workspace.
pub struct ChildGuard {
    pub child: Child,
    pub workspace: TempDir,
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// A jobworkerp all-in-one process started the way the all-in-one image
/// starts it: a clean environment with Standalone storage in a temp dir.
pub struct JobworkerpProcess {
    process: ChildGuard,
    addr: SocketAddr,
    url: String,
}

impl JobworkerpProcess {
    pub fn spawn(binary: &Path) -> Self {
        Self::spawn_with_env(binary, &[])
    }

    /// Like [`Self::spawn`], with extra environment variables (for example
    /// `WORKER_CHANNELS`) on top of the Standalone defaults.
    pub fn spawn_with_env(binary: &Path, envs: &[(&str, &str)]) -> Self {
        let workspace = TempDir::new().expect("create workspace");
        // jobworkerp searches parent directories for a .env when its own is missing.
        std::fs::write(workspace.path().join(".env"), "").expect("write empty .env");
        let addr = local_addr();
        let output_path = workspace.path().join(OUTPUT_FILE);
        let child = output_to(
            clean_command(binary, workspace.path())
                .env("STORAGE_TYPE", "Standalone")
                .env("GRPC_ADDR", addr.to_string())
                .env(
                    "SQLITE_URL",
                    sqlite_url(workspace.path(), "jobworkerp.sqlite3"),
                )
                .env("PLUGINS_RUNNER_DIR", workspace.path().join("plugins"))
                .envs(envs.iter().copied()),
            &output_path,
        )
        .spawn()
        .expect("spawn jobworkerp all-in-one");
        let mut process = ChildGuard { child, workspace };
        let listening = poll_until(STARTUP_TIMEOUT, || {
            if accepts_connections(addr) {
                return Some(true);
            }
            // An early exit is final; no point waiting out the timeout.
            matches!(process.child.try_wait(), Ok(Some(_))).then_some(false)
        });
        assert!(
            listening == Some(true),
            "jobworkerp all-in-one did not listen on {addr}:\n{}",
            std::fs::read_to_string(&output_path).unwrap_or_default()
        );
        Self {
            process,
            addr,
            url: format!("http://{addr}"),
        }
    }

    pub fn url(&self) -> &str {
        &self.url
    }

    pub fn port(&self) -> u16 {
        self.addr.port()
    }

    /// Sends a signal by name; "STOP" leaves the port open but unanswered,
    /// like a host that hangs.
    pub fn signal(&self, name: &str) {
        send_signal(self.process.child.id(), name);
    }

    /// The directory the process runs in; commands it executes start here.
    pub fn workspace(&self) -> &Path {
        self.process.workspace.path()
    }
}

/// The jobworkerp all-in-one binary the ignored tests run against.
pub fn all_in_one_binary() -> PathBuf {
    std::env::var_os("TEST_JOBWORKERP_ALL_IN_ONE_BIN")
        .map(PathBuf::from)
        .expect("set TEST_JOBWORKERP_ALL_IN_ONE_BIN to a jobworkerp all-in-one binary")
}
