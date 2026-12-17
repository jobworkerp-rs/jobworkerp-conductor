use crate::proto::jobworkerp_conductor::service::plugin_service_server::PluginService;
use crate::proto::jobworkerp_conductor::service::{
    CheckPluginCompatibilityRequest, CheckPluginCompatibilityResponse,
    FindPluginOperationListRequest, FindServerPluginListRequest, InstallPluginRequest,
    InstallPluginResponse, ListPluginCatalogRequest, ListPluginCatalogResponse,
    PluginCatalogWarning, PluginCatalogWarningCode, PluginCompatibilityIssue,
    PluginCompatibilityVerdict, PluginDrift, PluginDriftKind, PluginIssueCode, PluginIssueSeverity,
    ServerPluginCompatibility, ServerPluginStatus, UninstallPluginRequest, UninstallPluginResponse,
};
use crate::service::error_handle::handle_error;
use crate::service::no_unset_ids;
use app::app::plugin_install::model::{
    AcceleratorType, Catalog, CatalogPlugin, CatalogVariant, IssueCode, Severity, Verdict,
    WarningCode,
};
use app::app::plugin_install::{
    self as plugin, DriftKind, InstallRequest, OperationQuery, PluginCheckRequest,
    PluginInstallApp, PluginInstallAppImpl, PluginTarget, ServerJudgment, UninstallRequest,
};
use command_utils::trace::Tracing;
use debug_stub_derive::DebugStub;
use futures::stream::BoxStream;
use proto::jobworkerp_conductor::data::{
    PluginAbiVersion, PluginAccelerator, PluginAcceleratorType, PluginCatalogEntry,
    PluginCatalogVariant, PluginCatalogVersion, PluginOperation, PluginOperationSource,
};
use std::fmt::Debug;
use std::sync::Arc;
use tonic::{Response, Status};

pub trait PluginGrpc {
    fn app(&self) -> &PluginInstallAppImpl;
}

#[tonic::async_trait]
impl<T: PluginGrpc + Tracing + Send + Debug + Sync + 'static> PluginService for T {
    type FindServerPluginListStream = BoxStream<'static, Result<ServerPluginStatus, Status>>;
    type FindOperationListStream = BoxStream<'static, Result<PluginOperation, Status>>;

    #[tracing::instrument]
    async fn list_catalog(
        &self,
        request: tonic::Request<ListPluginCatalogRequest>,
    ) -> Result<Response<ListPluginCatalogResponse>, Status> {
        let _s = Self::trace_request("plugin", "list_catalog", &request);
        match self.app().list_catalog(request.into_inner().refresh).await {
            Ok(catalog) => Ok(Response::new(to_catalog_response(&catalog))),
            Err(e) => Err(handle_error(&e)),
        }
    }

    #[tracing::instrument]
    async fn check_compatibility(
        &self,
        request: tonic::Request<CheckPluginCompatibilityRequest>,
    ) -> Result<Response<CheckPluginCompatibilityResponse>, Status> {
        let _s = Self::trace_request("plugin", "check_compatibility", &request);
        let request = request.into_inner();
        let check = to_check_request(request.plugin_id, request.version, request.targets)?;
        match self.app().check(check).await {
            Ok(report) => Ok(Response::new(CheckPluginCompatibilityResponse {
                version: report.version,
                servers: report.servers.into_iter().map(to_judgment).collect(),
            })),
            Err(e) => Err(handle_error(&e)),
        }
    }

    #[tracing::instrument]
    async fn install(
        &self,
        request: tonic::Request<InstallPluginRequest>,
    ) -> Result<Response<InstallPluginResponse>, Status> {
        let _s = Self::trace_request("plugin", "install", &request);
        let request = request.into_inner();
        let install = InstallRequest {
            check: to_check_request(request.plugin_id, request.version, request.targets)?,
            accept_warnings: request.accept_warnings,
            source: PluginOperationSource::AdminApi,
        };
        match self.app().install(install).await {
            Ok(report) => Ok(Response::new(InstallPluginResponse {
                started: report.started,
                operation_ids: report.operation_ids,
                version: report.version,
                servers: report.servers.into_iter().map(to_judgment).collect(),
            })),
            Err(e) => Err(handle_error(&e)),
        }
    }

    #[tracing::instrument]
    async fn uninstall(
        &self,
        request: tonic::Request<UninstallPluginRequest>,
    ) -> Result<Response<UninstallPluginResponse>, Status> {
        let _s = Self::trace_request("plugin", "uninstall", &request);
        let request = request.into_inner();
        no_unset_ids(&request.server_ids, "server_ids").map_err(Status::invalid_argument)?;
        let uninstall = UninstallRequest {
            plugin_id: request.plugin_id,
            server_ids: request.server_ids,
            force: request.force,
            source: PluginOperationSource::AdminApi,
        };
        match self.app().uninstall(uninstall).await {
            Ok(operation_ids) => Ok(Response::new(UninstallPluginResponse { operation_ids })),
            Err(e) => Err(handle_error(&e)),
        }
    }

    #[tracing::instrument]
    async fn find_server_plugin_list(
        &self,
        request: tonic::Request<FindServerPluginListRequest>,
    ) -> Result<Response<Self::FindServerPluginListStream>, Status> {
        let _s = Self::trace_request("plugin", "find_server_plugin_list", &request);
        let server_ids = request.into_inner().server_ids;
        no_unset_ids(&server_ids, "server_ids").map_err(Status::invalid_argument)?;
        match self.app().server_statuses(server_ids).await {
            Ok(statuses) => Ok(Response::new(Box::pin(futures::stream::iter(
                statuses.into_iter().map(|s| Ok(to_status(s))),
            )))),
            Err(e) => Err(handle_error(&e)),
        }
    }

    #[tracing::instrument]
    async fn find_operation_list(
        &self,
        request: tonic::Request<FindPluginOperationListRequest>,
    ) -> Result<Response<Self::FindOperationListStream>, Status> {
        let _s = Self::trace_request("plugin", "find_operation_list", &request);
        let request = request.into_inner();
        no_unset_ids(&request.server_id, "server_id").map_err(Status::invalid_argument)?;
        if request.ids.iter().any(|id| id.value == 0) {
            return Err(Status::invalid_argument("ids must not contain an unset id"));
        }
        let query = OperationQuery {
            ids: request.ids,
            server_id: request.server_id,
            plugin_id: request.plugin_id,
            limit: request.limit,
        };
        match self.app().operations(query).await {
            Ok(operations) => Ok(Response::new(Box::pin(futures::stream::iter(
                operations.into_iter().map(Ok),
            )))),
            Err(e) => Err(handle_error(&e)),
        }
    }
}

fn to_check_request(
    plugin_id: String,
    version: Option<String>,
    targets: Vec<crate::proto::jobworkerp_conductor::service::PluginTarget>,
) -> Result<PluginCheckRequest, Status> {
    let targets = targets
        .into_iter()
        .map(|t| {
            let server_id = t
                .server_id
                .filter(|id| id.value != 0)
                .ok_or_else(|| Status::invalid_argument("a target's server id is not set"))?;
            Ok(PluginTarget {
                server_id,
                variant: t.variant,
            })
        })
        .collect::<Result<_, Status>>()?;
    Ok(PluginCheckRequest {
        plugin_id,
        version,
        targets,
    })
}

fn to_catalog_response(catalog: &Catalog) -> ListPluginCatalogResponse {
    ListPluginCatalogResponse {
        plugins: catalog.plugins.iter().map(to_entry).collect(),
        warnings: catalog
            .warnings
            .iter()
            .map(|w| PluginCatalogWarning {
                plugin_id: w.plugin_id.clone(),
                version: w.version.clone(),
                variant: w.variant.clone(),
                code: warning_code(w.code) as i32,
                message: w.message.clone(),
            })
            .collect(),
    }
}

fn to_entry(plugin: &CatalogPlugin) -> PluginCatalogEntry {
    PluginCatalogEntry {
        id: plugin.id.clone(),
        runner_name: plugin.runner_name.clone(),
        description: plugin.description.clone(),
        repository: plugin.repository.clone(),
        license: plugin.license.clone(),
        versions: plugin
            .versions
            .iter()
            .map(|v| PluginCatalogVersion {
                version: v.version.clone(),
                abi: Some(PluginAbiVersion {
                    major: v.abi.major,
                    minor: v.abi.minor,
                }),
                yanked_reason: v.yanked.clone(),
                variants: v.variants.iter().map(to_variant).collect(),
            })
            .collect(),
    }
}

fn to_variant(variant: &CatalogVariant) -> PluginCatalogVariant {
    let mut out = PluginCatalogVariant {
        name: variant.name.clone(),
        target: variant.target.clone(),
        unsupported: variant.usable.is_none(),
        ..Default::default()
    };
    if let Some(usable) = &variant.usable {
        out.accelerator = usable.accelerator.as_ref().map(|a| PluginAccelerator {
            r#type: match a.kind {
                AcceleratorType::NvidiaCuda => PluginAcceleratorType::NvidiaCuda,
            } as i32,
            min_compute_capability: a.min_compute_capability.map(|c| c.to_string()),
            min_driver_version: a.min_driver_version.as_ref().map(|d| d.to_string()),
            cuda_runtime: a.cuda_runtime.map(|major| major.to_string()),
        });
        out.min_macos = usable.requires.min_macos.as_ref().map(|v| v.to_string());
        out.x86_64_level = usable.requires.x86_64_level.map(|level| level.to_string());
        let artifact = &usable.artifact;
        out.sha256 = artifact.sha256.clone();
        out.size = artifact.size;
        out.uncompressed_sha256 = artifact.uncompressed_sha256.clone();
        out.uncompressed_size = artifact.uncompressed_size;
    }
    out
}

fn warning_code(code: WarningCode) -> PluginCatalogWarningCode {
    use PluginCatalogWarningCode as P;
    match code {
        WarningCode::InvalidPlugin => P::InvalidPlugin,
        WarningCode::InvalidVersion => P::InvalidVersion,
        WarningCode::InvalidVariant => P::InvalidVariant,
        WarningCode::DuplicatePlugin => P::DuplicatePlugin,
        WarningCode::DuplicateVersion => P::DuplicateVersion,
        WarningCode::DuplicateVariant => P::DuplicateVariant,
        WarningCode::UnreadableYanked => P::UnreadableYanked,
        WarningCode::ValueTooLong => P::ValueTooLong,
        WarningCode::WarningsOmitted => P::WarningsOmitted,
    }
}

fn verdict(verdict: Verdict) -> PluginCompatibilityVerdict {
    match verdict {
        Verdict::Compatible => PluginCompatibilityVerdict::Compatible,
        Verdict::CompatibleWithWarnings => PluginCompatibilityVerdict::CompatibleWithWarnings,
        Verdict::Incompatible => PluginCompatibilityVerdict::Incompatible,
        Verdict::Undetermined => PluginCompatibilityVerdict::Undetermined,
    }
}

fn severity(severity: Severity) -> PluginIssueSeverity {
    match severity {
        Severity::Info => PluginIssueSeverity::Info,
        Severity::Warning => PluginIssueSeverity::Warning,
        Severity::Incompatible => PluginIssueSeverity::Incompatible,
        Severity::Undetermined => PluginIssueSeverity::Undetermined,
    }
}

fn issue_code(code: IssueCode) -> PluginIssueCode {
    use PluginIssueCode as P;
    match code {
        IssueCode::Unreachable => P::Unreachable,
        IssueCode::AuthRequired => P::AuthRequired,
        IssueCode::ServerDisabled => P::ServerDisabled,
        IssueCode::UnsupportedServer => P::UnsupportedServer,
        IssueCode::InstallDisabled => P::InstallDisabled,
        IssueCode::Scalable => P::Scalable,
        IssueCode::AbiMismatch => P::AbiMismatch,
        IssueCode::NoVariantForTarget => P::NoVariantForTarget,
        IssueCode::VariantNotFound => P::VariantNotFound,
        IssueCode::VariantTargetMismatch => P::VariantTargetMismatch,
        IssueCode::UnsupportedVariant => P::UnsupportedVariant,
        IssueCode::VariantAmbiguous => P::VariantAmbiguous,
        IssueCode::TooLarge => P::TooLarge,
        IssueCode::GpuTooOld => P::GpuTooOld,
        IssueCode::OsTooOld => P::OsTooOld,
        IssueCode::RunnerNameTaken => P::RunnerNameTaken,
        IssueCode::RunnerNameChanged => P::RunnerNameChanged,
        IssueCode::NoNvidiaGpu => P::NoNvidiaGpu,
        IssueCode::Yanked => P::Yanked,
        IssueCode::GpuUnverified => P::GpuUnverified,
        IssueCode::OsUnverified => P::OsUnverified,
        IssueCode::RunnerInUse => P::RunnerInUse,
        IssueCode::AlreadyInstalled => P::AlreadyInstalled,
        IssueCode::Upgrade => P::Upgrade,
        IssueCode::Downgrade => P::Downgrade,
        IssueCode::VariantChange => P::VariantChange,
        IssueCode::NotInRegistry => P::NotInRegistry,
        IssueCode::CpuLevelTooLow => P::CpuLevelTooLow,
        IssueCode::CpuLevelUnverified => P::CpuLevelUnverified,
        IssueCode::CudaRuntimeMissing => P::CudaRuntimeMissing,
        IssueCode::CudaRuntimeUnverified => P::CudaRuntimeUnverified,
    }
}

fn to_judgment(judgment: ServerJudgment) -> ServerPluginCompatibility {
    let compatibility = judgment.compatibility;
    ServerPluginCompatibility {
        server_id: Some(judgment.server_id),
        verdict: verdict(compatibility.verdict) as i32,
        variant: compatibility.variant,
        issues: compatibility
            .issues
            .into_iter()
            .map(|i| PluginCompatibilityIssue {
                code: issue_code(i.code) as i32,
                severity: severity(i.severity) as i32,
                message: i.message,
            })
            .collect(),
        installed: judgment.installed,
        desired: judgment.desired,
        last_operation: judgment.last_operation,
    }
}

fn to_status(status: plugin::ServerPluginStatus) -> ServerPluginStatus {
    ServerPluginStatus {
        server_id: Some(status.server_id),
        enabled: status.enabled,
        reachable: status.reachable,
        error: status.error,
        installed: status.installed,
        desired: status.desired,
        drift: status
            .drift
            .into_iter()
            .map(|d| PluginDrift {
                plugin_id: d.plugin_id,
                kind: match d.kind {
                    DriftKind::Missing => PluginDriftKind::Missing,
                    DriftKind::Different => PluginDriftKind::Different,
                    DriftKind::NotLoaded => PluginDriftKind::NotLoaded,
                } as i32,
            })
            .collect(),
        last_operations: status.last_operations,
    }
}

#[derive(DebugStub)]
pub(crate) struct PluginGrpcImpl {
    #[debug_stub = "PluginInstallAppImpl"]
    plugin_install_app: Arc<PluginInstallAppImpl>,
}

impl PluginGrpcImpl {
    pub fn new(plugin_install_app: Arc<PluginInstallAppImpl>) -> Self {
        Self { plugin_install_app }
    }
}

impl PluginGrpc for PluginGrpcImpl {
    fn app(&self) -> &PluginInstallAppImpl {
        &self.plugin_install_app
    }
}

impl Tracing for PluginGrpcImpl {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::jobworkerp_conductor::service::PluginTarget as ProtoTarget;
    use proto::jobworkerp_conductor::data::JobworkerpServerId;

    use app::app::plugin_install::model::{
        AbiVersion, Accelerator, Artifact, CatalogVersion, Compatibility, Compression,
        ComputeCapability, DottedVersion, Issue, Requirements, UsableVariant, Warning, X86Level,
    };
    use app::app::plugin_install::{Drift, ServerPluginStatus as AppStatus};

    fn usable() -> CatalogVariant {
        CatalogVariant {
            name: "cuda".to_string(),
            target: "x86_64-unknown-linux-gnu".to_string(),
            usable: Some(UsableVariant {
                accelerator: Some(Accelerator {
                    kind: AcceleratorType::NvidiaCuda,
                    min_compute_capability: ComputeCapability::parse("8.9"),
                    min_driver_version: DottedVersion::parse("570"),
                    cuda_runtime: Some(13),
                }),
                requires: Requirements {
                    min_macos: DottedVersion::parse("14.0"),
                    x86_64_level: Some(X86Level::V3),
                },
                artifact: Artifact {
                    url: url::Url::parse("https://mirror.example/p.so.xz?token=secret").unwrap(),
                    compression: Compression::Xz,
                    sha256: "a".repeat(64),
                    size: 10,
                    file_name: "libp.so".to_string(),
                    uncompressed_sha256: "b".repeat(64),
                    uncompressed_size: 40,
                },
            }),
        }
    }

    #[test]
    fn the_catalog_shows_each_variant_without_its_url() {
        let catalog = Catalog {
            plugins: vec![CatalogPlugin {
                id: "p".to_string(),
                runner_name: "P".to_string(),
                description: None,
                repository: None,
                license: Some("MIT".to_string()),
                versions: vec![CatalogVersion {
                    version: "1.0.0".to_string(),
                    abi: AbiVersion { major: 1, minor: 1 },
                    yanked: Some("broken".to_string()),
                    variants: vec![
                        usable(),
                        CatalogVariant {
                            name: "future".to_string(),
                            target: "x86_64-unknown-linux-gnu".to_string(),
                            usable: None,
                        },
                    ],
                }],
            }],
            warnings: vec![Warning {
                plugin_id: Some("q".to_string()),
                version: None,
                variant: None,
                code: WarningCode::InvalidPlugin,
                message: "skipped".to_string(),
            }],
        };
        let response = to_catalog_response(&catalog);
        let shown = format!("{response:?}");
        assert!(
            !shown.contains("secret") && !shown.contains("mirror.example"),
            "{shown}"
        );
        let version = &response.plugins[0].versions[0];
        assert_eq!(version.yanked_reason.as_deref(), Some("broken"));
        let cuda = &version.variants[0];
        let accelerator = cuda.accelerator.as_ref().unwrap();
        assert_eq!(accelerator.r#type, PluginAcceleratorType::NvidiaCuda as i32);
        assert_eq!(accelerator.min_compute_capability.as_deref(), Some("8.9"));
        assert_eq!(cuda.min_macos.as_deref(), Some("14.0"));
        assert_eq!(accelerator.cuda_runtime.as_deref(), Some("13"));
        assert_eq!(cuda.x86_64_level.as_deref(), Some("v3"));
        assert_eq!((cuda.size, cuda.uncompressed_size), (10, 40));
        assert!(!cuda.unsupported);
        let future = &version.variants[1];
        assert!(future.unsupported && future.sha256.is_empty() && future.accelerator.is_none());
        assert_eq!(
            response.warnings[0].code,
            PluginCatalogWarningCode::InvalidPlugin as i32
        );
    }

    #[test]
    fn a_judgment_and_a_status_keep_their_codes() {
        let judgment = to_judgment(ServerJudgment {
            server_id: JobworkerpServerId { value: 3 },
            compatibility: Compatibility {
                verdict: Verdict::CompatibleWithWarnings,
                variant: Some("cpu".to_string()),
                issues: vec![Issue {
                    code: IssueCode::NoNvidiaGpu,
                    severity: Severity::Warning,
                    message: "no GPU".to_string(),
                }],
            },
            installed: None,
            desired: None,
            last_operation: None,
        });
        assert_eq!(
            judgment.verdict,
            PluginCompatibilityVerdict::CompatibleWithWarnings as i32
        );
        assert_eq!(judgment.issues[0].code, PluginIssueCode::NoNvidiaGpu as i32);
        assert_eq!(
            judgment.issues[0].severity,
            PluginIssueSeverity::Warning as i32
        );
        assert_eq!(judgment.variant.as_deref(), Some("cpu"));
        for (code, expected) in [
            (IssueCode::CpuLevelTooLow, PluginIssueCode::CpuLevelTooLow),
            (
                IssueCode::CpuLevelUnverified,
                PluginIssueCode::CpuLevelUnverified,
            ),
            (
                IssueCode::CudaRuntimeMissing,
                PluginIssueCode::CudaRuntimeMissing,
            ),
            (
                IssueCode::CudaRuntimeUnverified,
                PluginIssueCode::CudaRuntimeUnverified,
            ),
        ] {
            assert_eq!(issue_code(code), expected);
        }

        let status = to_status(AppStatus {
            server_id: JobworkerpServerId { value: 3 },
            server_name: "c".to_string(),
            enabled: true,
            reachable: true,
            error: None,
            installed: vec![],
            desired: vec![],
            drift: vec![Drift {
                plugin_id: "p".to_string(),
                kind: DriftKind::NotLoaded,
            }],
            last_operations: vec![],
        });
        assert_eq!(status.drift[0].kind, PluginDriftKind::NotLoaded as i32);
        assert!(status.reachable && status.enabled);
    }

    #[test]
    fn unset_server_ids_are_refused() {
        let target = |id: i64| ProtoTarget {
            server_id: Some(JobworkerpServerId { value: id }),
            variant: Some("cpu".to_string()),
        };
        let request = to_check_request("whisper".to_string(), None, vec![target(2)]).unwrap();
        assert_eq!(request.targets[0].variant.as_deref(), Some("cpu"));
        let unset = to_check_request("whisper".to_string(), None, vec![target(0)]);
        assert_eq!(unset.unwrap_err().code(), tonic::Code::InvalidArgument);
        let missing = to_check_request(
            "whisper".to_string(),
            None,
            vec![ProtoTarget {
                server_id: None,
                variant: None,
            }],
        );
        assert_eq!(missing.unwrap_err().code(), tonic::Code::InvalidArgument);
    }
}
