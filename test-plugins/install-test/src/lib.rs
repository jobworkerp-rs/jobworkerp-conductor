//! Small V2 plugins for the plugin install e2e test.
//!
//! One source built as two packages: each answers jobs with its package's version, so the test
//! sees which version runs after an update. Kept small (no proto, no runtime) because conductor
//! sends the whole library to jobworkerp.

use jobworkerp_plugin_abi::register_plugin_v2;
use jobworkerp_plugin_abi::v2::{CancelToken, HighLevelSink, PluginV2};
use std::collections::HashMap;

/// `v1` or `v2`, from the package name.
fn version() -> &'static str {
    let package = env!("CARGO_PKG_NAME");
    package.rsplit('_').next().unwrap_or(package)
}

pub struct InstallTestPlugin;

#[async_trait::async_trait]
impl PluginV2 for InstallTestPlugin {
    fn name(&self) -> String {
        "conductor_install_test".to_string()
    }
    fn description(&self) -> String {
        format!("conductor plugin install test ({})", version())
    }
    fn settings_schema(&self) -> String {
        String::new()
    }
    fn method_proto_map(&self) -> HashMap<String, Vec<u8>> {
        // "run" (the default method) with an empty MethodSchema, whose protobuf encoding is
        // empty: a single-method plugin taking raw bytes.
        HashMap::from([("run".to_string(), Vec::new())])
    }

    fn set_cancellation_token(&mut self, _token: CancelToken) {}

    async fn load(&mut self, _settings: Vec<u8>) -> Result<(), String> {
        Ok(())
    }

    async fn run(
        &mut self,
        _args: Vec<u8>,
        metadata: HashMap<String, String>,
        _using: Option<String>,
    ) -> (Result<Vec<u8>, String>, HashMap<String, String>) {
        (Ok(version().as_bytes().to_vec()), metadata)
    }

    async fn run_stream(
        &mut self,
        _args: Vec<u8>,
        metadata: HashMap<String, String>,
        _using: Option<String>,
        _output: HighLevelSink,
    ) -> Result<HashMap<String, String>, String> {
        Ok(metadata)
    }
}

register_plugin_v2!(InstallTestPlugin, InstallTestPlugin);
