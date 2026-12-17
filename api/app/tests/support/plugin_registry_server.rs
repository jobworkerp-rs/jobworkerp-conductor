//! A plugin registry served over plain HTTP on 127.0.0.1 with test plugins, for the plugin
//! install tests of app and of conductor-main's MCP server (shared through `#[path]`).
//! Depends on tokio, serde_json, sha2 and lzma-rust2 (with its encoder) only.
#![allow(dead_code)]

use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::io::Write;
use std::path::Path;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::watch;

pub const PLUGIN_ID: &str = "conductor-install-test";
pub const RUNNER_NAME: &str = "ConductorInstallTest";

pub fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn xz(bytes: &[u8]) -> Vec<u8> {
    let mut writer =
        lzma_rust2::XzWriter::new(Vec::new(), lzma_rust2::XzOptions::with_preset(6)).unwrap();
    writer.write_all(bytes).unwrap();
    writer.finish().unwrap()
}

/// A test plugin built by `test-plugins/install-test`, found from whichever crate's tests use
/// this file.
fn plugin_library(version: &str) -> Vec<u8> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .find(|dir| dir.join("test-plugins").is_dir())
        .expect("test-plugins is in the workspace");
    let path = root.join(format!(
        "test-plugins/install-test/target/release/libplugin_runner_conductor_install_test_{version}.so"
    ));
    std::fs::read(&path).unwrap_or_else(|e| {
        panic!(
            "{}: {e}; build it with: cargo build --release --manifest-path test-plugins/install-test/Cargo.toml",
            path.display()
        )
    })
}

/// A plugin file as a release carries it, and what it is once decompressed.
pub struct Release {
    pub file: String,
    pub compressed: Vec<u8>,
    pub library: Vec<u8>,
}

impl Release {
    /// A file that is not a plugin, for tests that never send it.
    pub fn fake(name: &str) -> Self {
        let library = format!("not a plugin: {name}").into_bytes();
        Self {
            file: format!("{name}.so.xz"),
            compressed: xz(&library),
            library,
        }
    }

    pub fn of(build: &str) -> Self {
        let library = plugin_library(build);
        Self {
            file: format!("conductor_install_test-{build}.so.xz"),
            compressed: xz(&library),
            library,
        }
    }
}

/// Serves the registry and the plugin files over plain HTTP on 127.0.0.1. A held file is not
/// answered until it is released, so a test can act while an install is fetching it.
pub struct RegistryServer {
    pub url: String,
    held: watch::Sender<bool>,
}

impl RegistryServer {
    pub async fn start(releases: &[(&str, &Release)], hold: Option<&str>) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        // Every x86_64 CPU a test runs on meets v2: declaring it has the install go through the
        // CPU level the server reports.
        let requires = if std::env::consts::ARCH == "x86_64" {
            json!({ "x86_64_level": "v2" })
        } else {
            json!({})
        };
        let versions: Vec<_> = releases
            .iter()
            .map(|(version, release)| {
                json!({
                    "version": version,
                    "abi": { "major": 1, "minor": 1 },
                    "yanked": null,
                    "variants": [{
                        "name": "cpu",
                        "target": format!("{}-unknown-linux-gnu", std::env::consts::ARCH),
                        "requires": requires,
                        "asset": release.file,
                        "url": format!("{base}/{}", release.file),
                        "compression": "xz",
                        "sha256": sha256_hex(&release.compressed),
                        "size": release.compressed.len(),
                        "file_name": "libconductor_install_test.so",
                        "uncompressed_sha256": sha256_hex(&release.library),
                        "uncompressed_size": release.library.len()
                    }]
                })
            })
            .collect();
        let index = json!({
            "schema_version": 1,
            "plugins": [{
                "id": PLUGIN_ID,
                "runner_name": RUNNER_NAME,
                "description": "conductor plugin install test",
                "repository": "https://github.com/jobworkerp-rs/jobworkerp-conductor",
                "license": "Apache-2.0",
                "versions": versions
            }]
        });
        let mut files: HashMap<String, Vec<u8>> = releases
            .iter()
            .map(|(_, r)| (format!("/{}", r.file), r.compressed.clone()))
            .collect();
        files.insert("/index.json".to_string(), index.to_string().into_bytes());
        let files = Arc::new(files);
        let held_path = hold.map(|file| format!("/{file}"));
        let (held, release) = watch::channel(held_path.is_some());
        tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                let (files, held_path, mut release) =
                    (files.clone(), held_path.clone(), release.clone());
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    let mut buf = [0u8; 1024];
                    while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                        match stream.read(&mut buf).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => request.extend_from_slice(&buf[..n]),
                        }
                    }
                    let path = String::from_utf8_lossy(&request)
                        .split_whitespace()
                        .nth(1)
                        .unwrap_or_default()
                        .to_string();
                    if held_path.as_deref() == Some(path.as_str()) {
                        let _ = release.wait_for(|held| !held).await;
                    }
                    let response = match files.get(&path) {
                        Some(body) => {
                            let mut r = format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                                body.len()
                            )
                            .into_bytes();
                            r.extend_from_slice(body);
                            r
                        }
                        None => b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec(),
                    };
                    let _ = stream.write_all(&response).await;
                    let _ = stream.shutdown().await;
                });
            }
        });
        Self {
            url: format!("{base}/index.json"),
            held,
        }
    }

    pub fn release_held(&self) {
        let _ = self.held.send(false);
    }
}
