//! Whether a plugin version can be installed on a server, judged from what is known about the
//! server. A pure function: the facts are gathered elsewhere. Installing still ends with
//! jobworkerp loading the plugin, which has the last word.

use super::model::{
    AbiVersion, Accelerator, Artifact, Capabilities, CatalogPlugin, CatalogVariant, CatalogVersion,
    Compatibility, ComputeCapability, DottedVersion, GpuFacts, HostFacts, InstalledFacts,
    InstalledState, Issue, IssueCode, ServerFacts, ServerProbe, Severity, Stage, Unavailable,
    UsableVariant, Verdict,
};
use super::settings::MAX_BYTES_ENV;

/// Why no version can be judged at all; the whole request fails, before any server is judged.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum VersionError {
    #[error("version {0} of the plugin is not in the registry")]
    NotFound(String),
    #[error("every version of the plugin is withdrawn; name the version to install")]
    NoDefault,
}

/// The requested version, or by default the first (newest) one that is not withdrawn, so every
/// server of a request is judged against the same version.
pub fn resolve_version<'a>(
    plugin: &'a CatalogPlugin,
    requested: Option<&str>,
) -> Result<&'a CatalogVersion, VersionError> {
    match requested {
        Some(requested) => plugin
            .versions
            .iter()
            .find(|v| v.version == requested)
            .ok_or_else(|| VersionError::NotFound(requested.to_string())),
        None => plugin
            .versions
            .iter()
            .find(|v| !v.is_yanked())
            .ok_or(VersionError::NoDefault),
    }
}

/// What is being installed, the same for every server of a request.
#[derive(Debug, Clone, Copy)]
pub struct CheckRequest<'a> {
    pub plugin: &'a CatalogPlugin,
    /// From [`resolve_version`].
    pub version: &'a CatalogVersion,
    pub variant: Option<&'a str>,
    /// The largest file conductor fetches ([`MAX_BYTES_ENV`]).
    pub conductor_max_bytes: u64,
}

fn issue(code: IssueCode, message: impl Into<String>) -> Issue {
    Issue {
        code,
        severity: code.severity(),
        message: message.into(),
    }
}

fn finish(issues: Vec<Issue>, variant: Option<&CatalogVariant>) -> Compatibility {
    let verdict = match issues.iter().map(|i| i.severity).max() {
        None | Some(Severity::Info) => Verdict::Compatible,
        Some(Severity::Warning) => Verdict::CompatibleWithWarnings,
        Some(Severity::Incompatible) => Verdict::Incompatible,
        Some(Severity::Undetermined) => Verdict::Undetermined,
    };
    Compatibility {
        verdict,
        variant: variant.map(|v| v.name.clone()),
        issues,
    }
}

/// The judgment for one server. Steps run in a fixed order; the server's own state and the
/// choice of a variant end the check early, and everything about the chosen variant is
/// collected.
pub fn check(request: &CheckRequest, server: &ServerFacts) -> Compatibility {
    let capabilities = match usable_server(&server.probe) {
        Ok(capabilities) => capabilities,
        Err(issue) => return finish(vec![issue], None),
    };
    let version = request.version;
    let mut issues = Vec::new();
    if let Some(reason) = &version.yanked {
        issues.push(issue(
            IssueCode::Yanked,
            format!("version {} is withdrawn: {reason}", version.version),
        ));
    }
    if let Some(mismatch) = abi_issue(version.abi, capabilities.abi) {
        issues.push(mismatch);
        return finish(issues, None);
    }
    let gpus = server.host.as_ref().map_or(&[][..], |h| h.gpus.as_slice());
    let chosen = match request.variant {
        Some(name) => named_variant(version, name, &capabilities.target),
        None => default_variant(version, &capabilities.target, gpus),
    };
    let Chosen {
        variant,
        usable,
        fallback_note,
    } = match chosen {
        Ok(chosen) => chosen,
        Err(refusal) => {
            issues.push(refusal);
            return finish(issues, None);
        }
    };
    issues.extend(fallback_note);
    issues.extend(size_issues(
        &usable.artifact,
        capabilities,
        request.conductor_max_bytes,
    ));
    if let Some(accelerator) = &usable.accelerator {
        issues.extend(gpu_issue(accelerator, gpus));
    }
    issues.extend(os_issue(usable, capabilities, server.host.as_ref()));
    issues.extend(installed_issues(request, variant, usable, server));
    finish(issues, Some(variant))
}

/// The capabilities of a server that can install plugins, or the one item saying why not.
fn usable_server(probe: &ServerProbe) -> Result<&Capabilities, Issue> {
    match probe {
        ServerProbe::Capabilities(capabilities) if capabilities.enabled => Ok(capabilities),
        ServerProbe::Capabilities(capabilities) => {
            Err(unavailable_issue(capabilities.unavailable.as_ref()))
        }
        ServerProbe::Disabled => Err(issue(
            IssueCode::ServerDisabled,
            "the server is disabled in conductor",
        )),
        ServerProbe::Unreachable(reason) => Err(issue(
            IssueCode::Unreachable,
            format!("the server cannot be asked: {reason}"),
        )),
        ServerProbe::AuthRequired => Err(issue(
            IssueCode::AuthRequired,
            "jobworkerp requires an auth token, which conductor does not send",
        )),
        ServerProbe::Unsupported => Err(issue(
            IssueCode::UnsupportedServer,
            "this jobworkerp is too old to install plugins",
        )),
    }
}

/// Why a server that answered cannot install plugins.
fn unavailable_issue(unavailable: Option<&Unavailable>) -> Issue {
    match unavailable {
        Some(Unavailable::Scalable) => issue(
            IssueCode::Scalable,
            "a scalable jobworkerp (with Redis) cannot install plugins",
        ),
        Some(Unavailable::Other(reason)) => issue(
            IssueCode::InstallDisabled,
            format!("plugin installation is not available on the server: {reason}"),
        ),
        Some(Unavailable::InstallDisabled) | None => issue(
            IssueCode::InstallDisabled,
            "plugin installation is disabled on the server",
        ),
    }
}

/// A plugin loads where the major ABI version is the same and the minor one no newer.
fn abi_issue(plugin: AbiVersion, server: AbiVersion) -> Option<Issue> {
    (plugin.major != server.major || plugin.minor > server.minor).then(|| {
        issue(
            IssueCode::AbiMismatch,
            format!("the plugin is built for plugin ABI {plugin}, and the server loads {server}"),
        )
    })
}

struct Chosen<'a> {
    variant: &'a CatalogVariant,
    usable: &'a UsableVariant,
    /// Set when every CUDA variant was ruled out by the GPUs and one without a GPU requirement
    /// was chosen instead.
    fallback_note: Option<Issue>,
}

fn named_variant<'a>(
    version: &'a CatalogVersion,
    name: &str,
    target: &str,
) -> Result<Chosen<'a>, Issue> {
    // A name is unique only within a target.
    let Some(variant) = version
        .variants
        .iter()
        .find(|v| v.name == name && v.target == target)
    else {
        return Err(if version.variants.iter().any(|v| v.name == name) {
            issue(
                IssueCode::VariantTargetMismatch,
                format!("variant {name} is not built for the server's target {target}"),
            )
        } else {
            issue(
                IssueCode::VariantNotFound,
                format!("version {} has no variant {name}", version.version),
            )
        });
    };
    let Some(usable) = &variant.usable else {
        return Err(issue(
            IssueCode::UnsupportedVariant,
            format!("variant {name} has requirements this conductor does not know"),
        ));
    };
    Ok(Chosen {
        variant,
        usable,
        fallback_note: None,
    })
}

type Candidate<'a> = (&'a CatalogVariant, &'a UsableVariant);

/// A variant with a GPU requirement, and how the server's GPUs meet it.
struct CudaCandidate<'a> {
    variant: &'a CatalogVariant,
    usable: &'a UsableVariant,
    accelerator: &'a Accelerator,
    fit: GpuFit,
}

fn default_variant<'a>(
    version: &'a CatalogVersion,
    target: &str,
    gpus: &[GpuFacts],
) -> Result<Chosen<'a>, Issue> {
    let mut cuda: Vec<CudaCandidate> = Vec::new();
    let mut plain: Vec<Candidate> = Vec::new();
    // Variants with unknown requirements are not candidates, and are not counted.
    let candidates = version
        .variants
        .iter()
        .filter(|v| v.target == target)
        .filter_map(|v| v.usable.as_ref().map(|u| (v, u)));
    for (variant, usable) in candidates {
        match &usable.accelerator {
            Some(accelerator) => cuda.push(CudaCandidate {
                variant,
                usable,
                accelerator,
                fit: gpu_fit(accelerator, gpus),
            }),
            None => plain.push((variant, usable)),
        }
    }
    if cuda.is_empty() && plain.is_empty() {
        return Err(issue(
            IssueCode::NoVariantForTarget,
            format!(
                "version {} has no variant for the server's target {target}",
                version.version
            ),
        ));
    }
    let mut fallback_note = None;
    if !cuda.is_empty() {
        cuda.retain(|c| c.fit != GpuFit::TooOld);
        if cuda.is_empty() {
            let message = "no GPU of the server meets the minimums of the CUDA variants";
            if plain.is_empty() {
                return Err(issue(IssueCode::GpuTooOld, message));
            }
            fallback_note = Some(Issue {
                severity: Severity::Info,
                ..issue(
                    IssueCode::GpuTooOld,
                    format!("{message}; the variant without a GPU requirement is chosen"),
                )
            });
        }
    }
    // Without host facts the server is taken to have no GPU. A version with CUDA variants only
    // still gets one: a GPU may be there without being reported.
    let has_gpu = !gpus.is_empty();
    let use_cuda = plain.is_empty() || (has_gpu && !cuda.is_empty());
    let chosen = if use_cuda {
        match cuda.as_slice() {
            [only] => Some((only.variant, only.usable)),
            several => highest_fitting(several),
        }
    } else {
        match plain.as_slice() {
            [only] => Some(*only),
            _ => None,
        }
    };
    let Some((variant, usable)) = chosen else {
        return Err(issue(
            IssueCode::VariantAmbiguous,
            format!(
                "more than one variant of version {} fits the server; name the variant",
                version.version
            ),
        ));
    };
    Ok(Chosen {
        variant,
        usable,
        fallback_note,
    })
}

/// Among CUDA variants a GPU of the server is known to meet, the one needing the highest
/// compute capability; None when no GPU reports values or the highest is shared.
fn highest_fitting<'a>(cuda: &[CudaCandidate<'a>]) -> Option<Candidate<'a>> {
    let capability = |c: &CudaCandidate| c.accelerator.min_compute_capability.unwrap_or_default();
    let fitting = || cuda.iter().filter(|c| c.fit == GpuFit::Satisfied);
    let highest = fitting().map(capability).max()?;
    let mut top = fitting().filter(|c| capability(c) == highest);
    match (top.next(), top.next()) {
        (Some(only), None) => Some((only.variant, only.usable)),
        _ => None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum GpuFit {
    /// A GPU is known to meet every minimum.
    Satisfied,
    /// Every GPU is known to fall below a minimum.
    TooOld,
    /// No GPU is known to meet the minimums, and at least one could not be verified.
    Unverified,
    NoGpu,
}

/// Whether one GPU meets the minimums: None when a value it needs is missing or unreadable.
fn gpu_meets(accelerator: &Accelerator, gpu: &GpuFacts) -> Option<bool> {
    fn reported(value: &Option<String>) -> Option<&str> {
        value.as_deref().map(str::trim)
    }
    let capability = accelerator.min_compute_capability.map(|min| {
        reported(&gpu.compute_capability)
            .and_then(ComputeCapability::parse)
            .map(|cc| cc >= min)
    });
    let driver = accelerator.min_driver_version.as_ref().map(|min| {
        reported(&gpu.driver_version)
            .and_then(DottedVersion::parse)
            .map(|v| v >= *min)
    });
    let checks: Vec<Option<bool>> = [capability, driver].into_iter().flatten().collect();
    if checks.contains(&Some(false)) {
        Some(false)
    } else if checks.iter().all(Option::is_some) {
        Some(true)
    } else {
        None
    }
}

fn gpu_fit(accelerator: &Accelerator, gpus: &[GpuFacts]) -> GpuFit {
    if gpus.is_empty() {
        return GpuFit::NoGpu;
    }
    let meets: Vec<Option<bool>> = gpus.iter().map(|g| gpu_meets(accelerator, g)).collect();
    // One GPU meeting the minimums is enough.
    if meets.contains(&Some(true)) {
        GpuFit::Satisfied
    } else if meets.iter().all(|m| *m == Some(false)) {
        GpuFit::TooOld
    } else {
        GpuFit::Unverified
    }
}

fn gpu_issue(accelerator: &Accelerator, gpus: &[GpuFacts]) -> Option<Issue> {
    let minimums = || {
        let mut parts = Vec::new();
        if let Some(cc) = accelerator.min_compute_capability {
            parts.push(format!("compute capability {cc}"));
        }
        if let Some(driver) = &accelerator.min_driver_version {
            parts.push(format!("driver {driver}"));
        }
        parts.join(" and ")
    };
    match gpu_fit(accelerator, gpus) {
        GpuFit::Satisfied => None,
        // nvidia-smi may be missing where a GPU is: not a reason to refuse.
        GpuFit::NoGpu => Some(issue(
            IssueCode::NoNvidiaGpu,
            "the variant needs an NVIDIA GPU, and the server reports none",
        )),
        GpuFit::TooOld => Some(issue(
            IssueCode::GpuTooOld,
            format!("no GPU of the server meets the minimum {}", minimums()),
        )),
        GpuFit::Unverified => Some(issue(
            IssueCode::GpuUnverified,
            format!(
                "the server's GPUs do not report what the minimum {} needs",
                minimums()
            ),
        )),
    }
}

fn size_issues(
    artifact: &Artifact,
    capabilities: &Capabilities,
    conductor_max_bytes: u64,
) -> Vec<Issue> {
    let too_large = |size: u64, stage: Stage, whose: &str, limit: u64| {
        issue(
            IssueCode::TooLarge,
            format!("the plugin is {size} bytes {stage}, more than {whose} ({limit} bytes)"),
        )
    };
    let uncompressed = artifact.uncompressed_size;
    let server = [
        Some((capabilities.max_bytes, "the server accepts")),
        capabilities
            .free_bytes
            .map(|free| (free, "the free space on the server")),
    ]
    .into_iter()
    .flatten()
    .filter(|(limit, _)| uncompressed > *limit)
    .map(|(limit, whose)| too_large(uncompressed, Stage::Uncompressed, whose, limit));
    let conductor = format!("conductor fetches ({MAX_BYTES_ENV})");
    let over_conductor = artifact
        .over_conductor_limit(conductor_max_bytes)
        .map(|(stage, size)| too_large(size, stage, &conductor, conductor_max_bytes));
    server.chain(over_conductor).collect()
}

/// The macOS minimum applies to macOS servers only.
fn os_issue(
    usable: &UsableVariant,
    capabilities: &Capabilities,
    host: Option<&HostFacts>,
) -> Option<Issue> {
    let min = usable.requires.min_macos.as_ref()?;
    if !capabilities.target.ends_with("-apple-darwin") {
        return None;
    }
    match host.and_then(|h| DottedVersion::parse(h.os_version.trim())) {
        None => Some(issue(
            IssueCode::OsUnverified,
            format!("the variant needs macOS {min}, and the server's macOS version is unknown"),
        )),
        Some(version) if version < *min => Some(issue(
            IssueCode::OsTooOld,
            format!("the variant needs macOS {min}, and the server runs {version}"),
        )),
        Some(_) => None,
    }
}

fn installed_issues(
    request: &CheckRequest,
    variant: &CatalogVariant,
    usable: &UsableVariant,
    server: &ServerFacts,
) -> Vec<Issue> {
    let plugin = request.plugin;
    let mut issues: Vec<Issue> = runner_name_issue(plugin, server).into_iter().collect();
    let Some(installed) = &server.installed else {
        return issues;
    };
    let already_installed = installed.state == InstalledState::Loaded
        && installed
            .sha256
            .as_deref()
            .is_some_and(|sha| sha.eq_ignore_ascii_case(&usable.artifact.uncompressed_sha256));
    if already_installed {
        issues.push(issue(
            IssueCode::AlreadyInstalled,
            "the same plugin file is already installed and loaded",
        ));
    } else if let Some(workers) = server.workers_using_runner.filter(|n| *n > 0) {
        issues.push(issue(
            IssueCode::RunnerInUse,
            format!(
                "{workers} worker(s) use runner {}; a new version may change its settings",
                plugin.runner_name
            ),
        ));
    }
    issues.extend(version_issue(plugin, request.version, installed));
    issues.extend(variant_change_issue(installed, variant));
    issues
}

/// The runner name the plugin registers, against the server's runners. A runner of the plugin
/// itself is not a conflict, and a runner left without files is not one.
fn runner_name_issue(plugin: &CatalogPlugin, server: &ServerFacts) -> Option<Issue> {
    let own_runner = server
        .installed
        .as_ref()
        .filter(|i| i.state != InstalledState::FilesOnly);
    match own_runner {
        Some(own) => (own.runner_name != plugin.runner_name).then(|| {
            issue(
                IssueCode::RunnerNameChanged,
                format!(
                    "the installed plugin runs as runner {}, and the registry names it {}",
                    own.runner_name, plugin.runner_name
                ),
            )
        }),
        None => server
            .runner_names
            .as_ref()?
            .iter()
            .any(|n| n.eq_ignore_ascii_case(&plugin.runner_name))
            .then(|| {
                issue(
                    IssueCode::RunnerNameTaken,
                    format!(
                        "the server already has another runner named {}",
                        plugin.runner_name
                    ),
                )
            }),
    }
}

fn variant_change_issue(installed: &InstalledFacts, chosen: &CatalogVariant) -> Option<Issue> {
    let installed_variant = installed.variant.as_deref().filter(|v| *v != chosen.name)?;
    Some(issue(
        IssueCode::VariantChange,
        format!(
            "variant {installed_variant} is installed and would be replaced by {}",
            chosen.name
        ),
    ))
}

/// Newer and older follow the registry's order of versions, newest first.
fn version_issue(
    plugin: &CatalogPlugin,
    version: &CatalogVersion,
    installed: &InstalledFacts,
) -> Option<Issue> {
    let installed_version = installed
        .version
        .as_deref()
        .filter(|v| *v != version.version)?;
    let position = |v: &str| plugin.versions.iter().position(|c| c.version == v);
    let Some(installed_at) = position(installed_version) else {
        return Some(issue(
            IssueCode::NotInRegistry,
            format!("the installed version {installed_version} is not in the registry"),
        ));
    };
    let chosen_at = position(&version.version)?;
    Some(if chosen_at < installed_at {
        issue(
            IssueCode::Upgrade,
            format!("upgrades {installed_version} to {}", version.version),
        )
    } else {
        issue(
            IssueCode::Downgrade,
            format!("downgrades {installed_version} to {}", version.version),
        )
    })
}

#[cfg(test)]
mod tests {
    use super::super::model::{AcceleratorType, Compression, Requirements};
    use super::*;
    use url::Url;

    const LINUX: &str = "x86_64-unknown-linux-gnu";
    const DARWIN: &str = "aarch64-apple-darwin";
    const GIB: u64 = 1024 * 1024 * 1024;
    const CONTENT: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";

    fn artifact() -> Artifact {
        Artifact {
            url: Url::parse("https://example.com/p.so.xz").unwrap(),
            compression: Compression::Xz,
            sha256: "a".repeat(64),
            size: 1000,
            file_name: "libp.so".to_string(),
            uncompressed_sha256: CONTENT.to_string(),
            uncompressed_size: 4000,
        }
    }

    fn plain(name: &str, target: &str) -> CatalogVariant {
        CatalogVariant {
            name: name.to_string(),
            target: target.to_string(),
            usable: Some(UsableVariant {
                accelerator: None,
                requires: Requirements::default(),
                artifact: artifact(),
            }),
        }
    }

    fn cuda(name: &str, min_cc: Option<&str>, min_driver: Option<&str>) -> CatalogVariant {
        let mut variant = plain(name, LINUX);
        variant.usable.as_mut().unwrap().accelerator = Some(Accelerator {
            kind: AcceleratorType::NvidiaCuda,
            min_compute_capability: min_cc.map(|c| ComputeCapability::parse(c).unwrap()),
            min_driver_version: min_driver.map(|d| DottedVersion::parse(d).unwrap()),
        });
        variant
    }

    fn metal() -> CatalogVariant {
        let mut variant = plain("metal", DARWIN);
        variant.usable.as_mut().unwrap().requires.min_macos = DottedVersion::parse("14.0");
        variant
    }

    fn unsupported(name: &str, target: &str) -> CatalogVariant {
        CatalogVariant {
            name: name.to_string(),
            target: target.to_string(),
            usable: None,
        }
    }

    fn version(version: &str, variants: Vec<CatalogVariant>) -> CatalogVersion {
        CatalogVersion {
            version: version.to_string(),
            abi: AbiVersion { major: 1, minor: 1 },
            yanked: None,
            variants,
        }
    }

    fn usual_variants() -> Vec<CatalogVariant> {
        vec![
            plain("cpu", LINUX),
            cuda("cuda-cc89", Some("8.9"), Some("570")),
            cuda("cuda-cc120", Some("12.0"), Some("570")),
            metal(),
            unsupported("future", LINUX),
        ]
    }

    fn plugin_with(versions: Vec<CatalogVersion>) -> CatalogPlugin {
        CatalogPlugin {
            id: "whisper".to_string(),
            runner_name: "Whisper".to_string(),
            description: None,
            repository: None,
            license: None,
            versions,
        }
    }

    fn plugin() -> CatalogPlugin {
        plugin_with(vec![
            version("0.3.0", usual_variants()),
            version("0.2.0", usual_variants()),
            version("0.1.0", usual_variants()),
        ])
    }

    fn capabilities(target: &str) -> Capabilities {
        Capabilities {
            enabled: true,
            unavailable: None,
            target: target.to_string(),
            abi: AbiVersion { major: 1, minor: 1 },
            max_bytes: GIB,
            free_bytes: None,
        }
    }

    fn server() -> ServerFacts {
        ServerFacts {
            probe: ServerProbe::Capabilities(capabilities(LINUX)),
            host: Some(HostFacts {
                os_name: "Ubuntu".to_string(),
                os_version: "24.04".to_string(),
                gpus: vec![],
            }),
            installed: None,
            runner_names: Some(vec!["COMMAND".to_string()]),
            workers_using_runner: Some(0),
        }
    }

    fn with_gpus(gpus: Vec<GpuFacts>) -> ServerFacts {
        let mut s = server();
        s.host.as_mut().unwrap().gpus = gpus;
        s
    }

    fn gpu(cc: Option<&str>, driver: Option<&str>) -> GpuFacts {
        GpuFacts {
            name: "RTX".to_string(),
            compute_capability: cc.map(str::to_string),
            driver_version: driver.map(str::to_string),
        }
    }

    fn darwin(os_version: &str) -> ServerFacts {
        let mut s = server();
        s.probe = ServerProbe::Capabilities(capabilities(DARWIN));
        s.host.as_mut().unwrap().os_version = os_version.to_string();
        s
    }

    fn with_capabilities(edit: impl FnOnce(&mut Capabilities)) -> ServerFacts {
        let mut caps = capabilities(LINUX);
        edit(&mut caps);
        ServerFacts {
            probe: ServerProbe::Capabilities(caps),
            ..server()
        }
    }

    fn installed(
        state: InstalledState,
        version: Option<&str>,
        variant: Option<&str>,
        sha256: Option<&str>,
    ) -> ServerFacts {
        ServerFacts {
            installed: Some(InstalledFacts {
                runner_name: "Whisper".to_string(),
                state,
                version: version.map(str::to_string),
                variant: variant.map(str::to_string),
                sha256: sha256.map(str::to_string),
            }),
            runner_names: Some(vec!["Whisper".to_string()]),
            ..server()
        }
    }

    /// Judges `plugin` at `version` (the default when None) with `variant` named or not.
    fn judge_in(
        plugin: &CatalogPlugin,
        version: Option<&str>,
        variant: Option<&str>,
        server: &ServerFacts,
    ) -> Compatibility {
        let version = resolve_version(plugin, version).unwrap();
        check(
            &CheckRequest {
                plugin,
                version,
                variant,
                conductor_max_bytes: GIB,
            },
            server,
        )
    }

    fn judge(variant: Option<&str>, server: &ServerFacts) -> Compatibility {
        judge_in(&plugin(), None, variant, server)
    }

    fn codes(result: &Compatibility) -> Vec<IssueCode> {
        result.issues.iter().map(|i| i.code).collect()
    }

    fn summary(result: &Compatibility) -> (Verdict, Option<&str>, Vec<IssueCode>) {
        (result.verdict, result.variant.as_deref(), codes(result))
    }

    #[test]
    fn a_server_that_cannot_install_ends_the_check_with_that_item_alone() {
        let probes = [
            (
                ServerProbe::Disabled,
                IssueCode::ServerDisabled,
                Verdict::Incompatible,
            ),
            (
                ServerProbe::Unreachable("connection refused".to_string()),
                IssueCode::Unreachable,
                Verdict::Undetermined,
            ),
            (
                ServerProbe::AuthRequired,
                IssueCode::AuthRequired,
                Verdict::Undetermined,
            ),
            (
                ServerProbe::Unsupported,
                IssueCode::UnsupportedServer,
                Verdict::Incompatible,
            ),
        ];
        let disabled = |unavailable| {
            let mut caps = capabilities(LINUX);
            caps.enabled = false;
            caps.unavailable = unavailable;
            ServerProbe::Capabilities(caps)
        };
        let unavailable = [
            (
                disabled(Some(Unavailable::InstallDisabled)),
                IssueCode::InstallDisabled,
            ),
            (disabled(Some(Unavailable::Scalable)), IssueCode::Scalable),
            (
                disabled(Some(Unavailable::Other("no dir".to_string()))),
                IssueCode::InstallDisabled,
            ),
            (disabled(None), IssueCode::InstallDisabled),
        ];
        let all = probes.into_iter().chain(
            unavailable
                .into_iter()
                .map(|(probe, code)| (probe, code, Verdict::Incompatible)),
        );
        // A withdrawn version and a busy runner would add items if the check went on.
        let yanked_plugin = {
            let mut p = plugin();
            p.versions[1].yanked = Some("broken".to_string());
            p
        };
        for (probe, code, verdict) in all {
            let mut facts = installed(InstalledState::Loaded, Some("0.1.0"), Some("gpu"), None);
            facts.probe = probe.clone();
            facts.workers_using_runner = Some(3);
            let result = judge_in(&yanked_plugin, Some("0.2.0"), None, &facts);
            assert_eq!(summary(&result), (verdict, None, vec![code]), "{probe:?}");
        }
        let unreachable = judge(
            None,
            &ServerFacts {
                probe: ServerProbe::Unreachable("connection refused".to_string()),
                ..server()
            },
        );
        assert!(unreachable.issues[0].message.contains("connection refused"));
        let other = judge(
            None,
            &ServerFacts {
                probe: disabled(Some(Unavailable::Other("no dir".to_string()))),
                ..server()
            },
        );
        assert!(other.issues[0].message.contains("no dir"));
    }

    #[test]
    fn the_default_version_is_the_newest_not_withdrawn() {
        let mut p = plugin();
        assert_eq!(resolve_version(&p, None).unwrap().version, "0.3.0");
        p.versions[0].yanked = Some("broken".to_string());
        assert_eq!(resolve_version(&p, None).unwrap().version, "0.2.0");
        let result = judge_in(&p, None, None, &server());
        assert_eq!(summary(&result), (Verdict::Compatible, Some("cpu"), vec![]));

        let named = judge_in(&p, Some("0.3.0"), None, &server());
        assert_eq!(
            summary(&named),
            (
                Verdict::CompatibleWithWarnings,
                Some("cpu"),
                vec![IssueCode::Yanked]
            )
        );
        assert!(named.issues[0].message.contains("broken"));

        for v in &mut p.versions {
            v.yanked = Some("gone".to_string());
        }
        assert_eq!(resolve_version(&p, None), Err(VersionError::NoDefault));
        assert_eq!(
            resolve_version(&plugin_with(vec![]), None),
            Err(VersionError::NoDefault)
        );
        assert_eq!(
            resolve_version(&p, Some("9.9.9")),
            Err(VersionError::NotFound("9.9.9".to_string()))
        );
    }

    #[test]
    fn the_abi_must_have_the_same_major_and_no_newer_minor() {
        let at = |major, minor| with_capabilities(|c| c.abi = AbiVersion { major, minor });
        let mismatch = (Verdict::Incompatible, None, vec![IssueCode::AbiMismatch]);
        assert_eq!(summary(&judge(None, &at(2, 1))), mismatch);
        assert_eq!(summary(&judge(None, &at(0, 1))), mismatch);
        assert_eq!(summary(&judge(None, &at(1, 0))), mismatch);
        assert_eq!(summary(&judge(None, &at(1, 1))).0, Verdict::Compatible);
        assert_eq!(summary(&judge(None, &at(1, 5))).0, Verdict::Compatible);
    }

    #[test]
    fn without_a_gpu_the_variant_without_a_gpu_requirement_is_chosen() {
        assert_eq!(
            summary(&judge(None, &server())),
            (Verdict::Compatible, Some("cpu"), vec![])
        );
        let no_host = ServerFacts {
            host: None,
            ..server()
        };
        assert_eq!(
            summary(&judge(None, &no_host)),
            (Verdict::Compatible, Some("cpu"), vec![])
        );
    }

    #[test]
    fn with_a_gpu_the_cuda_variant_needing_the_most_it_meets_is_chosen() {
        let ada = with_gpus(vec![gpu(Some("8.9"), Some("575.51"))]);
        assert_eq!(
            summary(&judge(None, &ada)),
            (Verdict::Compatible, Some("cuda-cc89"), vec![])
        );
        let blackwell = with_gpus(vec![gpu(Some("12.0"), Some("575"))]);
        assert_eq!(
            summary(&judge(None, &blackwell)),
            (Verdict::Compatible, Some("cuda-cc120"), vec![])
        );
        // Two GPUs: the newer one decides.
        let both = with_gpus(vec![
            gpu(Some("8.9"), Some("575")),
            gpu(Some("12.0"), Some("575")),
        ]);
        assert_eq!(judge(None, &both).variant.as_deref(), Some("cuda-cc120"));
    }

    #[test]
    fn several_cuda_variants_and_gpus_without_values_are_ambiguous() {
        let unreported = with_gpus(vec![gpu(None, None)]);
        assert_eq!(
            summary(&judge(None, &unreported)),
            (
                Verdict::Incompatible,
                None,
                vec![IssueCode::VariantAmbiguous]
            )
        );
        // Naming the variant resolves it.
        assert_eq!(
            summary(&judge(Some("cuda-cc89"), &unreported)),
            (
                Verdict::Compatible,
                Some("cuda-cc89"),
                vec![IssueCode::GpuUnverified]
            )
        );
        // Equal minimums cannot be told apart.
        let twins = plugin_with(vec![version(
            "0.3.0",
            vec![
                cuda("a", Some("8.9"), None),
                cuda("b", Some("8.9"), Some("560")),
            ],
        )]);
        let ada = with_gpus(vec![gpu(Some("8.9"), Some("575"))]);
        assert_eq!(
            codes(&judge_in(&twins, None, None, &ada)),
            [IssueCode::VariantAmbiguous]
        );
    }

    #[test]
    fn one_cuda_variant_is_chosen_for_a_gpu_that_reports_nothing() {
        let p = plugin_with(vec![version(
            "0.3.0",
            vec![plain("cpu", LINUX), cuda("cuda", Some("8.9"), None)],
        )]);
        let unreported = with_gpus(vec![gpu(Some("N/A"), None)]);
        assert_eq!(
            summary(&judge_in(&p, None, None, &unreported)),
            (
                Verdict::Compatible,
                Some("cuda"),
                vec![IssueCode::GpuUnverified]
            )
        );
    }

    #[test]
    fn a_cuda_only_version_on_a_server_without_a_gpu() {
        let one = plugin_with(vec![version(
            "0.3.0",
            vec![cuda("cuda", Some("8.9"), None)],
        )]);
        assert_eq!(
            summary(&judge_in(&one, None, None, &server())),
            (
                Verdict::CompatibleWithWarnings,
                Some("cuda"),
                vec![IssueCode::NoNvidiaGpu]
            )
        );
        let no_host = ServerFacts {
            host: None,
            ..server()
        };
        assert_eq!(
            codes(&judge_in(&one, None, None, &no_host)),
            [IssueCode::NoNvidiaGpu]
        );
        let two = plugin_with(vec![version(
            "0.3.0",
            vec![cuda("a", Some("8.9"), None), cuda("b", Some("12.0"), None)],
        )]);
        assert_eq!(
            summary(&judge_in(&two, None, None, &server())),
            (
                Verdict::Incompatible,
                None,
                vec![IssueCode::VariantAmbiguous]
            )
        );
    }

    #[test]
    fn variants_with_unknown_requirements_are_neither_chosen_nor_counted() {
        let p = plugin_with(vec![version(
            "0.3.0",
            vec![
                unsupported("future", LINUX),
                plain("cpu", LINUX),
                unsupported("cpu2", LINUX),
            ],
        )]);
        assert_eq!(
            judge_in(&p, None, None, &server()).variant.as_deref(),
            Some("cpu")
        );
        let only_unknown = plugin_with(vec![version("0.3.0", vec![unsupported("future", LINUX)])]);
        assert_eq!(
            summary(&judge_in(&only_unknown, None, None, &server())),
            (
                Verdict::Incompatible,
                None,
                vec![IssueCode::NoVariantForTarget]
            )
        );
        let other_target = plugin_with(vec![version("0.3.0", vec![metal()])]);
        assert_eq!(
            codes(&judge_in(&other_target, None, None, &server())),
            [IssueCode::NoVariantForTarget]
        );
    }

    #[test]
    fn a_gpu_without_cuda_variants_gets_the_variant_without_a_gpu_requirement() {
        let p = plugin_with(vec![version("0.3.0", vec![plain("cpu", LINUX)])]);
        let ada = with_gpus(vec![gpu(Some("8.9"), Some("575"))]);
        assert_eq!(
            summary(&judge_in(&p, None, None, &ada)),
            (Verdict::Compatible, Some("cpu"), vec![])
        );
    }

    #[test]
    fn gpus_below_every_cuda_minimum_fall_back_or_are_incompatible() {
        let turing = with_gpus(vec![gpu(Some("7.5"), Some("575"))]);
        let result = judge(None, &turing);
        assert_eq!(
            summary(&result),
            (Verdict::Compatible, Some("cpu"), vec![IssueCode::GpuTooOld])
        );
        assert_eq!(result.issues[0].severity, Severity::Info);

        let cuda_only = plugin_with(vec![version(
            "0.3.0",
            vec![cuda("cuda", Some("8.9"), None)],
        )]);
        let result = judge_in(&cuda_only, None, None, &turing);
        assert_eq!(
            summary(&result),
            (Verdict::Incompatible, None, vec![IssueCode::GpuTooOld])
        );
        assert_eq!(result.issues[0].severity, Severity::Incompatible);

        // An old driver rules a variant out as well.
        let old_driver = with_gpus(vec![gpu(Some("12.0"), Some("565.1"))]);
        assert_eq!(summary(&judge(None, &old_driver)).1, Some("cpu"));
    }

    #[test]
    fn a_macos_minimum_does_not_rule_a_variant_out_and_is_checked_after() {
        assert_eq!(
            summary(&judge(None, &darwin("14.5"))),
            (Verdict::Compatible, Some("metal"), vec![])
        );
        assert_eq!(
            summary(&judge(None, &darwin("14"))),
            (Verdict::Compatible, Some("metal"), vec![])
        );
        assert_eq!(
            summary(&judge(None, &darwin("13.6.1"))),
            (
                Verdict::Incompatible,
                Some("metal"),
                vec![IssueCode::OsTooOld]
            )
        );
        assert_eq!(
            summary(&judge(None, &darwin("Sonoma"))),
            (
                Verdict::Compatible,
                Some("metal"),
                vec![IssueCode::OsUnverified]
            )
        );
        let no_host = ServerFacts {
            host: None,
            ..darwin("14.5")
        };
        assert_eq!(codes(&judge(None, &no_host)), [IssueCode::OsUnverified]);
    }

    #[test]
    fn each_server_gets_the_variant_of_its_own_target() {
        let p = plugin();
        assert_eq!(
            judge_in(&p, None, None, &server()).variant.as_deref(),
            Some("cpu")
        );
        assert_eq!(
            judge_in(&p, None, None, &darwin("15.0")).variant.as_deref(),
            Some("metal")
        );
    }

    #[test]
    fn a_named_variant_is_looked_up_on_the_server_target() {
        assert_eq!(
            summary(&judge(Some("nope"), &server())),
            (
                Verdict::Incompatible,
                None,
                vec![IssueCode::VariantNotFound]
            )
        );
        assert_eq!(
            summary(&judge(Some("metal"), &server())),
            (
                Verdict::Incompatible,
                None,
                vec![IssueCode::VariantTargetMismatch]
            )
        );
        assert_eq!(
            summary(&judge(Some("future"), &server())),
            (
                Verdict::Incompatible,
                None,
                vec![IssueCode::UnsupportedVariant]
            )
        );
        assert_eq!(
            summary(&judge(Some("cuda-cc89"), &server())),
            (
                Verdict::CompatibleWithWarnings,
                Some("cuda-cc89"),
                vec![IssueCode::NoNvidiaGpu]
            )
        );
        let ada = with_gpus(vec![gpu(Some("8.9"), Some("575"))]);
        let result = judge(Some("cuda-cc120"), &ada);
        assert_eq!(
            summary(&result),
            (
                Verdict::Incompatible,
                Some("cuda-cc120"),
                vec![IssueCode::GpuTooOld]
            )
        );
        assert!(result.issues[0].message.contains("compute capability 12.0"));
        // The same name on two targets: the server's target decides.
        let p = plugin_with(vec![version(
            "0.3.0",
            vec![plain("cpu", DARWIN), plain("cpu", LINUX)],
        )]);
        assert_eq!(
            summary(&judge_in(&p, None, Some("cpu"), &server())).0,
            Verdict::Compatible
        );
    }

    #[test]
    fn several_variants_without_a_gpu_requirement_are_ambiguous() {
        let p = plugin_with(vec![version(
            "0.3.0",
            vec![plain("cpu", LINUX), plain("cpu-avx512", LINUX)],
        )]);
        assert_eq!(
            codes(&judge_in(&p, None, None, &server())),
            [IssueCode::VariantAmbiguous]
        );
    }

    #[test]
    fn gpu_values_are_compared_as_numbers_and_one_gpu_is_enough() {
        let cc120 = Some("cuda-cc120");
        let cases = [
            // All below.
            (
                vec![gpu(Some("8.9"), Some("575")), gpu(Some("7.5"), Some("575"))],
                vec![IssueCode::GpuTooOld],
            ),
            // One of two meets it.
            (
                vec![
                    gpu(Some("8.9"), Some("575")),
                    gpu(Some("12.0"), Some("575")),
                ],
                vec![],
            ),
            // `12.0` is above `8.9`, not below it as text.
            (vec![gpu(Some("12.0"), Some("570"))], vec![]),
            // `570.86.15` meets `570`.
            (vec![gpu(Some("12.0"), Some("570.86.15"))], vec![]),
            (
                vec![gpu(Some("12.0"), Some("565.90"))],
                vec![IssueCode::GpuTooOld],
            ),
            // Unreadable values are not reports.
            (
                vec![gpu(Some("twelve"), Some("575"))],
                vec![IssueCode::GpuUnverified],
            ),
            (
                vec![gpu(Some("12.0"), None)],
                vec![IssueCode::GpuUnverified],
            ),
            // A known shortfall decides even when another value is missing.
            (vec![gpu(Some("8.9"), None)], vec![IssueCode::GpuTooOld]),
        ];
        for (gpus, expected) in cases {
            let result = judge(cc120, &with_gpus(gpus.clone()));
            assert_eq!(codes(&result), expected, "{gpus:?}");
        }
        let without_minimums = plugin_with(vec![version("0.3.0", vec![cuda("cuda", None, None)])]);
        let unreported = with_gpus(vec![gpu(None, None)]);
        assert_eq!(
            codes(&judge_in(&without_minimums, None, None, &unreported)),
            []
        );
    }

    #[test]
    fn an_unverified_gpu_alongside_an_old_one_is_unverified_not_too_old() {
        let mixed = with_gpus(vec![gpu(Some("7.5"), Some("575")), gpu(Some("12.0"), None)]);
        let completely_unreported = with_gpus(vec![gpu(Some("7.5"), Some("575")), gpu(None, None)]);
        for server in [&mixed, &completely_unreported] {
            assert_eq!(
                summary(&judge(Some("cuda-cc120"), server)),
                (
                    Verdict::Compatible,
                    Some("cuda-cc120"),
                    vec![IssueCode::GpuUnverified]
                )
            );
            assert_eq!(
                summary(&judge(None, server)),
                (
                    Verdict::Incompatible,
                    None,
                    vec![IssueCode::VariantAmbiguous]
                )
            );
        }

        let one_with_cpu = plugin_with(vec![version(
            "0.3.0",
            vec![
                plain("cpu", LINUX),
                cuda("cuda-cc120", Some("12.0"), Some("570")),
            ],
        )]);
        assert_eq!(
            summary(&judge_in(&one_with_cpu, None, None, &mixed)),
            (
                Verdict::Compatible,
                Some("cuda-cc120"),
                vec![IssueCode::GpuUnverified]
            )
        );

        let cuda_only = plugin_with(vec![version(
            "0.3.0",
            vec![cuda("cuda-cc120", Some("12.0"), Some("570"))],
        )]);
        assert_eq!(
            summary(&judge_in(&cuda_only, None, None, &mixed)),
            (
                Verdict::Compatible,
                Some("cuda-cc120"),
                vec![IssueCode::GpuUnverified]
            )
        );

        // When one GPU satisfies a lower CUDA variant, that verified fit is still chosen.
        let one_fits_lower =
            with_gpus(vec![gpu(Some("8.9"), Some("575")), gpu(Some("12.0"), None)]);
        assert_eq!(
            summary(&judge(None, &one_fits_lower)),
            (Verdict::Compatible, Some("cuda-cc89"), vec![])
        );
    }

    #[test]
    fn sizes_over_any_limit_are_too_large_and_say_which() {
        let check_with = |server: &ServerFacts, conductor_max_bytes: u64| {
            let p = plugin();
            let request = CheckRequest {
                plugin: &p,
                version: &p.versions[0],
                variant: None,
                conductor_max_bytes,
            };
            let result = check(&request, server);
            (
                codes(&result),
                result
                    .issues
                    .iter()
                    .map(|i| i.message.clone())
                    .collect::<Vec<_>>(),
            )
        };
        let (codes_, messages) = check_with(&with_capabilities(|c| c.max_bytes = 3999), GIB);
        assert_eq!(codes_, [IssueCode::TooLarge]);
        assert!(messages[0].contains("the server accepts"), "{messages:?}");

        let (codes_, messages) = check_with(&with_capabilities(|c| c.free_bytes = Some(3999)), GIB);
        assert_eq!(codes_, [IssueCode::TooLarge]);
        assert!(messages[0].contains("free space"), "{messages:?}");
        let (codes_, _) = check_with(&with_capabilities(|c| c.free_bytes = Some(4000)), GIB);
        assert_eq!(codes_, []);
        let (codes_, _) = check_with(&with_capabilities(|c| c.free_bytes = None), GIB);
        assert_eq!(codes_, []);

        // The compressed size (1000) alone, then the uncompressed size (4000) alone.
        let (codes_, messages) = check_with(&server(), 999);
        assert_eq!(codes_, [IssueCode::TooLarge, IssueCode::TooLarge]);
        assert!(messages
            .iter()
            .all(|m| m.ends_with("conductor fetches (CONDUCTOR_PLUGIN_MAX_BYTES) (999 bytes)")));
        let (codes_, messages) = check_with(&server(), 3999);
        assert_eq!(codes_, [IssueCode::TooLarge]);
        assert!(
            messages[0].contains("4000 bytes uncompressed"),
            "{messages:?}"
        );
        let mut compressed_only = plugin();
        compressed_only.versions[0].variants[0]
            .usable
            .as_mut()
            .unwrap()
            .artifact
            .size = 5000;
        let request = CheckRequest {
            plugin: &compressed_only,
            version: &compressed_only.versions[0],
            variant: None,
            conductor_max_bytes: 4500,
        };
        let result = check(&request, &server());
        assert_eq!(codes(&result), [IssueCode::TooLarge]);
        assert!(result.issues[0].message.contains("5000 bytes compressed"));
    }

    #[test]
    fn the_same_file_loaded_is_already_installed_and_otherwise_installed_again() {
        let loaded = installed(
            InstalledState::Loaded,
            Some("0.3.0"),
            Some("cpu"),
            Some(CONTENT),
        );
        assert_eq!(
            summary(&judge(None, &loaded)),
            (
                Verdict::Compatible,
                Some("cpu"),
                vec![IssueCode::AlreadyInstalled]
            )
        );
        let upper = installed(
            InstalledState::Loaded,
            Some("0.3.0"),
            Some("cpu"),
            Some(&CONTENT.to_uppercase()),
        );
        assert_eq!(codes(&judge(None, &upper)), [IssueCode::AlreadyInstalled]);
        for state in [
            InstalledState::NotLoaded,
            InstalledState::LoadedFromOtherPath,
            InstalledState::FilesOnly,
        ] {
            let mut facts = installed(state, Some("0.3.0"), Some("cpu"), Some(CONTENT));
            facts.runner_names = Some(vec![]);
            assert_eq!(codes(&judge(None, &facts)), [], "{state:?}");
        }
    }

    #[test]
    fn another_version_or_variant_installed_is_an_upgrade_downgrade_or_change() {
        let other = Some(&"d".repeat(64)[..]);
        let cases = [
            (Some("0.1.0"), Some("cpu"), None, vec![IssueCode::Upgrade]),
            (
                Some("0.3.0"),
                Some("cpu"),
                Some("0.2.0"),
                vec![IssueCode::Downgrade],
            ),
            (
                Some("0.3.0"),
                Some("cuda-cc89"),
                None,
                vec![IssueCode::VariantChange],
            ),
            (
                Some("0.2.0"),
                Some("cuda-cc89"),
                None,
                vec![IssueCode::Upgrade, IssueCode::VariantChange],
            ),
            (
                Some("0.0.9"),
                Some("cpu"),
                None,
                vec![IssueCode::NotInRegistry],
            ),
            // jobworkerp has no record of what it installed.
            (None, None, None, vec![]),
        ];
        for (installed_version, installed_variant, requested, expected) in cases {
            let facts = installed(
                InstalledState::Loaded,
                installed_version,
                installed_variant,
                other,
            );
            let result = judge_in(&plugin(), requested, None, &facts);
            assert_eq!(
                codes(&result),
                expected,
                "{installed_version:?} {installed_variant:?}"
            );
            assert_eq!(result.verdict, Verdict::Compatible);
        }
    }

    #[test]
    fn runner_names_conflict_only_with_other_runners() {
        // Another runner by the same name, in any case.
        let taken = ServerFacts {
            runner_names: Some(vec!["WHISPER".to_string()]),
            ..server()
        };
        assert_eq!(
            summary(&judge(None, &taken)),
            (
                Verdict::Incompatible,
                Some("cpu"),
                vec![IssueCode::RunnerNameTaken]
            )
        );
        // Files left without their runner do not own the name.
        let files_only = installed(
            InstalledState::FilesOnly,
            Some("0.3.0"),
            Some("cpu"),
            Some(CONTENT),
        );
        assert_eq!(
            codes(&judge(None, &files_only)),
            [IssueCode::RunnerNameTaken]
        );
        // The plugin's own runner.
        let own = installed(
            InstalledState::NotLoaded,
            Some("0.3.0"),
            Some("cpu"),
            Some(CONTENT),
        );
        assert_eq!(codes(&judge(None, &own)), []);
        // Unknown runner names: nothing is said.
        let unknown = ServerFacts {
            runner_names: None,
            ..taken
        };
        assert_eq!(codes(&judge(None, &unknown)), []);

        let mut renamed = installed(
            InstalledState::Loaded,
            Some("0.3.0"),
            Some("cpu"),
            Some(CONTENT),
        );
        renamed.installed.as_mut().unwrap().runner_name = "WhisperOld".to_string();
        assert_eq!(
            codes(&judge(None, &renamed)),
            [IssueCode::RunnerNameChanged, IssueCode::AlreadyInstalled]
        );
        let mut renamed_files = renamed.clone();
        renamed_files.installed.as_mut().unwrap().state = InstalledState::FilesOnly;
        renamed_files.runner_names = Some(vec![]);
        assert_eq!(codes(&judge(None, &renamed_files)), []);
    }

    #[test]
    fn workers_using_the_runner_are_noted_on_an_update() {
        let mut update = installed(
            InstalledState::Loaded,
            Some("0.2.0"),
            Some("cpu"),
            Some(&"d".repeat(64)),
        );
        update.workers_using_runner = Some(3);
        let result = judge(None, &update);
        assert_eq!(codes(&result), [IssueCode::RunnerInUse, IssueCode::Upgrade]);
        assert!(result.issues[0].message.starts_with("3 worker(s)"));
        update.workers_using_runner = None;
        assert_eq!(codes(&judge(None, &update)), [IssueCode::Upgrade]);
        let mut same = installed(
            InstalledState::Loaded,
            Some("0.3.0"),
            Some("cpu"),
            Some(CONTENT),
        );
        same.workers_using_runner = Some(3);
        assert_eq!(codes(&judge(None, &same)), [IssueCode::AlreadyInstalled]);
    }
}
