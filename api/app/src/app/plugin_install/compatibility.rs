//! Whether a plugin version can be installed on a server, judged from what is known about the
//! server. A pure function: the facts are gathered elsewhere. Installing still ends with
//! jobworkerp loading the plugin, which has the last word.

use super::model::{
    AbiVersion, Accelerator, Artifact, Capabilities, CatalogPlugin, CatalogVariant, CatalogVersion,
    Compatibility, ComputeCapability, DottedVersion, GpuFacts, HostFacts, InstalledFacts,
    InstalledState, Issue, IssueCode, ServerFacts, ServerProbe, Severity, Stage, Unavailable,
    UsableVariant, Verdict, X86Level,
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
        Some(name) => named_variant(version, name, &capabilities.target).map_err(|i| vec![i]),
        None => default_variant(version, capabilities, gpus),
    };
    let Chosen {
        variant,
        usable,
        fallback_notes,
    } = match chosen {
        Ok(chosen) => chosen,
        Err(refusals) => {
            issues.extend(refusals);
            return finish(issues, None);
        }
    };
    let requirements = requirement_issues(usable, capabilities);
    // The chosen variant's own item says it already, more severely.
    issues.extend(
        fallback_notes
            .into_iter()
            .filter(|note| requirements.iter().all(|r| r.code != note.code)),
    );
    issues.extend(size_issues(
        &usable.artifact,
        capabilities,
        request.conductor_max_bytes,
    ));
    if let Some(accelerator) = &usable.accelerator {
        issues.extend(gpu_issue(accelerator, gpus));
    }
    issues.extend(requirements);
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
    /// Why variants that would have been preferred were passed over by default (each an Info).
    fallback_notes: Vec<Issue>,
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
        fallback_notes: Vec::new(),
    })
}

/// Why a variant is passed over by default. Declared in the order the reasons are checked
/// and listed: the first that applies to a variant is its reason.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum PassOver {
    GpuTooOld,
    CpuLevelTooLow,
    CudaRuntimeMissing,
    CpuLevelUnverified,
    CudaRuntimeUnverified,
}

impl PassOver {
    const ALL: [Self; 5] = [
        Self::GpuTooOld,
        Self::CpuLevelTooLow,
        Self::CudaRuntimeMissing,
        Self::CpuLevelUnverified,
        Self::CudaRuntimeUnverified,
    ];

    fn code(self) -> IssueCode {
        match self {
            Self::GpuTooOld => IssueCode::GpuTooOld,
            Self::CpuLevelTooLow => IssueCode::CpuLevelTooLow,
            Self::CudaRuntimeMissing => IssueCode::CudaRuntimeMissing,
            Self::CpuLevelUnverified => IssueCode::CpuLevelUnverified,
            Self::CudaRuntimeUnverified => IssueCode::CudaRuntimeUnverified,
        }
    }

    /// Whether it runs is only not known: such a variant is still chosen when none fits.
    /// Otherwise it is known not to run, and never chosen by default.
    fn is_deferral(self) -> bool {
        matches!(self, Self::CpuLevelUnverified | Self::CudaRuntimeUnverified)
    }

    fn reason(self) -> String {
        match self {
            Self::GpuTooOld => "no GPU of the server meets the GPU minimums".to_string(),
            Self::CpuLevelTooLow => {
                "the server's CPU is below the x86-64 level required".to_string()
            }
            Self::CudaRuntimeMissing => {
                "the server cannot load the CUDA runtime libraries required".to_string()
            }
            Self::CpuLevelUnverified => {
                format!("the server does not report its CPU level ({UNREPORTING_JOBWORKERP})")
            }
            Self::CudaRuntimeUnverified => format!(
                "the server does not report the CUDA libraries it can load \
                 ({UNREPORTING_JOBWORKERP})"
            ),
        }
    }
}

/// A variant of the server's target this conductor can install, and how the server meets it.
struct Candidate<'a> {
    variant: &'a CatalogVariant,
    usable: &'a UsableVariant,
    /// How the GPUs meet a CUDA variant; None for a variant without a GPU requirement.
    gpu: Option<GpuFit>,
    /// The x86-64 level it needs on this server.
    level: Option<X86Level>,
    /// None when it fits.
    passed_over: Option<PassOver>,
}

impl<'a> Candidate<'a> {
    fn new(
        variant: &'a CatalogVariant,
        usable: &'a UsableVariant,
        capabilities: &Capabilities,
        gpus: &[GpuFacts],
    ) -> Self {
        let gpu = usable.accelerator.as_ref().map(|a| gpu_fit(a, gpus));
        let level = required_level(usable, &capabilities.target);
        let passed_over = [
            (gpu == Some(GpuFit::TooOld)).then_some(PassOver::GpuTooOld),
            level_fit(level, capabilities).pass_over(),
            runtime_fit(usable, capabilities).pass_over(),
        ]
        .into_iter()
        .flatten()
        .min();
        Self {
            variant,
            usable,
            gpu,
            level,
            passed_over,
        }
    }

    fn is_cuda(&self) -> bool {
        self.gpu.is_some()
    }

    fn capability(&self) -> ComputeCapability {
        self.usable
            .accelerator
            .as_ref()
            .and_then(|a| a.min_compute_capability)
            .unwrap_or_default()
    }

    /// How much the variant is preferred for its level: the highest the CPU meets, or the
    /// lowest when the CPU's level is not known, as the likeliest to run.
    fn level_rank(&self, cpu_level_known: bool) -> i64 {
        let level = i64::from(self.level.map_or(1, X86Level::number));
        if cpu_level_known {
            level
        } else {
            -level
        }
    }
}

/// A group of candidates of one kind, either fitting or deferred, tried in order.
struct Tier {
    cuda: bool,
    deferred: bool,
}

const CUDA_FIRST: [Tier; 4] = [
    Tier {
        cuda: true,
        deferred: false,
    },
    Tier {
        cuda: false,
        deferred: false,
    },
    Tier {
        cuda: true,
        deferred: true,
    },
    Tier {
        cuda: false,
        deferred: true,
    },
];

const CPU_ONLY: [Tier; 2] = [
    Tier {
        cuda: false,
        deferred: false,
    },
    Tier {
        cuda: false,
        deferred: true,
    },
];

fn default_variant<'a>(
    version: &'a CatalogVersion,
    capabilities: &Capabilities,
    gpus: &[GpuFacts],
) -> Result<Chosen<'a>, Vec<Issue>> {
    let target = capabilities.target.as_str();
    let for_target: Vec<&CatalogVariant> = version
        .variants
        .iter()
        .filter(|v| v.target == target)
        .collect();
    // Variants with unknown requirements are not candidates, and are not counted.
    let candidates: Vec<Candidate> = for_target
        .iter()
        .filter_map(|v| {
            v.usable
                .as_ref()
                .map(|u| Candidate::new(v, u, capabilities, gpus))
        })
        .collect();
    if candidates.is_empty() {
        let message = if for_target.is_empty() {
            format!(
                "version {} has no variant for the server's target {target}",
                version.version
            )
        } else {
            format!(
                "every variant of version {} for the server's target {target} has requirements \
                 this conductor does not know; a newer conductor may install it",
                version.version
            )
        };
        return Err(vec![issue(IssueCode::NoVariantForTarget, message)]);
    }
    // Without host facts the server is taken to have no GPU. A version with CUDA variants only
    // still gets one: a GPU may be there without being reported.
    let has_gpu = !gpus.is_empty();
    // With a GPU, a variant that fits comes first (CUDA before CPU), then one that cannot be
    // verified. Without one, when any candidate is a CPU variant only those are tried, even if
    // none of them can run: that is the build meant for a host without a GPU, and a CUDA
    // variant there would rest on a GPU nobody reported. A version of CUDA variants only still
    // gets one (in the same order), as a GPU may be there without being reported.
    let cpu_only = !has_gpu && candidates.iter().any(|c| !c.is_cuda());
    let tiers: &[Tier] = if cpu_only { &CPU_ONLY } else { &CUDA_FIRST };
    let in_tier = |tier: &Tier, c: &Candidate| {
        c.is_cuda() == tier.cuda
            && match c.passed_over {
                None => !tier.deferred,
                Some(reason) => tier.deferred && reason.is_deferral(),
            }
    };
    let pool: Vec<&Candidate> = tiers
        .iter()
        .map(|tier| {
            candidates
                .iter()
                .filter(|c| in_tier(tier, c))
                .collect::<Vec<_>>()
        })
        .find(|pool| !pool.is_empty())
        .unwrap_or_default();
    if pool.is_empty() {
        return Err(passed_over_issues(
            candidates.iter().filter(|c| !cpu_only || !c.is_cuda()),
            |names, reason| {
                format!(
                    "no variant of version {} can run on the server; {names}: {reason}",
                    version.version
                )
            },
        ));
    }
    let Some(chosen) = pick(&pool, capabilities.x86_64_level.is_some()) else {
        return Err(vec![issue(
            IssueCode::VariantAmbiguous,
            format!(
                "more than one variant of version {} fits the server; name the variant",
                version.version
            ),
        )]);
    };
    let passed_over = candidates
        .iter()
        .filter(|c| noted_against(c, chosen, has_gpu));
    let fallback_notes = passed_over_issues(passed_over, |names, reason| {
        format!("{names} not chosen: {reason}")
    })
    .into_iter()
    .map(|note| Issue {
        severity: Severity::Info,
        ..note
    })
    .collect();
    Ok(Chosen {
        variant: chosen.variant,
        usable: chosen.usable,
        fallback_notes,
    })
}

/// The variant of `pool` (all of one kind) to install: the one needing the most the server
/// meets; None when that is not one variant.
fn pick<'p, 'a>(pool: &[&'p Candidate<'a>], cpu_level_known: bool) -> Option<&'p Candidate<'a>> {
    match pool {
        [only] => Some(*only),
        // Among several, only GPUs known to meet the minimums tell them apart.
        several if several[0].is_cuda() => unique_max(
            several
                .iter()
                .copied()
                .filter(|c| c.gpu == Some(GpuFit::Satisfied)),
            |c| (c.capability(), c.level_rank(cpu_level_known)),
        ),
        several => unique_max(several.iter().copied(), |c| c.level_rank(cpu_level_known)),
    }
}

/// The one item with the highest key; None when there is none or the highest is shared.
fn unique_max<T: Copy, K: Ord>(
    items: impl Iterator<Item = T> + Clone,
    key: impl Fn(T) -> K,
) -> Option<T> {
    let highest = items.clone().map(&key).max()?;
    let mut top = items.filter(|c| key(*c) == highest);
    match (top.next(), top.next()) {
        (Some(only), None) => Some(only),
        _ => None,
    }
}

/// Whether a variant passed over is worth a note on the variant chosen: it would have been
/// preferred. Within a kind (CUDA or not), the GPU minimums and the CPU level are what the
/// choice is made by, so falling below them is not a note.
fn noted_against(candidate: &Candidate, chosen: &Candidate, has_gpu: bool) -> bool {
    let Some(reason) = candidate.passed_over else {
        return false;
    };
    let chosen_by = matches!(reason, PassOver::GpuTooOld | PassOver::CpuLevelTooLow);
    match (candidate.is_cuda(), chosen.is_cuda()) {
        (true, false) => has_gpu,
        (false, true) => !has_gpu,
        // The order `pick` uses when the CPU's level is known: what it would have been chosen
        // by, had it fitted.
        (true, true) => {
            !chosen_by
                && (candidate.capability(), candidate.level) > (chosen.capability(), chosen.level)
        }
        (false, false) => !chosen_by && candidate.level > chosen.level,
    }
}

/// One item per reason the given variants were passed over, in [`PassOver`] order, each naming
/// its variants.
fn passed_over_issues<'c>(
    candidates: impl Iterator<Item = &'c Candidate<'c>> + Clone,
    message: impl Fn(&str, &str) -> String,
) -> Vec<Issue> {
    PassOver::ALL
        .into_iter()
        .filter_map(|reason| {
            let names: Vec<&str> = candidates
                .clone()
                .filter(|c| c.passed_over == Some(reason))
                .map(|c| c.variant.name.as_str())
                .collect();
            (!names.is_empty())
                .then(|| issue(reason.code(), message(&names.join(", "), &reason.reason())))
        })
        .collect()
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

/// The jobworkerp that reports neither the CPU level nor the CUDA libraries, as messages name it.
const UNREPORTING_JOBWORKERP: &str = "jobworkerp before 0.28.0";

/// The libraries a `cuda_runtime` of N needs, each as `<name>.so.N`.
const CUDA_RUNTIME_LIBRARIES: [&str; 4] = ["libcudart", "libcublas", "libcublasLt", "libnvrtc"];

/// How the server's CPU meets the x86-64 level a variant is built for.
enum LevelFit {
    Met,
    TooLow {
        needed: X86Level,
        cpu: u32,
    },
    /// The server does not report its CPU's level.
    Unverified(X86Level),
}

/// The level a variant needs on this server. Only x86_64 has levels: one a mirror wrote for
/// another target is ignored.
fn required_level(usable: &UsableVariant, target: &str) -> Option<X86Level> {
    usable
        .requires
        .x86_64_level
        .filter(|_| target.starts_with("x86_64-"))
}

fn level_fit(needed: Option<X86Level>, capabilities: &Capabilities) -> LevelFit {
    let Some(needed) = needed else {
        return LevelFit::Met;
    };
    match capabilities.x86_64_level {
        Some(cpu) if cpu < needed.number() => LevelFit::TooLow { needed, cpu },
        Some(_) => LevelFit::Met,
        None => LevelFit::Unverified(needed),
    }
}

impl LevelFit {
    fn pass_over(&self) -> Option<PassOver> {
        match self {
            Self::Met => None,
            Self::TooLow { .. } => Some(PassOver::CpuLevelTooLow),
            Self::Unverified(_) => Some(PassOver::CpuLevelUnverified),
        }
    }
}

/// How the CUDA libraries the server can load meet a variant's `cuda_runtime`.
enum RuntimeFit {
    Met,
    Missing {
        major: u32,
        missing: Vec<String>,
    },
    /// The server does not report the libraries it can load.
    Unverified(u32),
}

impl RuntimeFit {
    fn pass_over(&self) -> Option<PassOver> {
        match self {
            Self::Met => None,
            Self::Missing { .. } => Some(PassOver::CudaRuntimeMissing),
            Self::Unverified(_) => Some(PassOver::CudaRuntimeUnverified),
        }
    }
}

fn runtime_fit(usable: &UsableVariant, capabilities: &Capabilities) -> RuntimeFit {
    let Some(major) = usable.accelerator.as_ref().and_then(|a| a.cuda_runtime) else {
        return RuntimeFit::Met;
    };
    let Some(loadable) = &capabilities.cuda_libraries else {
        return RuntimeFit::Unverified(major);
    };
    let missing: Vec<String> = CUDA_RUNTIME_LIBRARIES
        .iter()
        .map(|library| format!("{library}.so.{major}"))
        .filter(|soname| !loadable.contains(soname))
        .collect();
    if missing.is_empty() {
        RuntimeFit::Met
    } else {
        RuntimeFit::Missing { major, missing }
    }
}

/// The CPU level and the CUDA runtime of the variant to install, whether chosen or named.
fn requirement_issues(usable: &UsableVariant, capabilities: &Capabilities) -> Vec<Issue> {
    let level = match level_fit(required_level(usable, &capabilities.target), capabilities) {
        LevelFit::Met => None,
        LevelFit::TooLow { needed, cpu } => Some(issue(
            IssueCode::CpuLevelTooLow,
            format!(
                "the variant is built for x86-64-{needed}, and the server's CPU is x86-64-v{cpu}"
            ),
        )),
        LevelFit::Unverified(needed) => Some(issue(
            IssueCode::CpuLevelUnverified,
            format!(
                "the variant is built for x86-64-{needed}, and the server does not report its CPU \
                 level ({UNREPORTING_JOBWORKERP}); on a CPU below it the plugin crashes the worker"
            ),
        )),
    };
    let runtime = match runtime_fit(usable, capabilities) {
        RuntimeFit::Met => None,
        RuntimeFit::Missing { major, missing } => Some(issue(
            IssueCode::CudaRuntimeMissing,
            format!(
                "the variant links the CUDA {major} runtime, and the server cannot load {}",
                missing.join(", ")
            ),
        )),
        RuntimeFit::Unverified(major) => Some(issue(
            IssueCode::CudaRuntimeUnverified,
            format!(
                "the variant links the CUDA {major} runtime, and the server does not report the \
                 CUDA libraries it can load ({UNREPORTING_JOBWORKERP})"
            ),
        )),
    };
    level.into_iter().chain(runtime).collect()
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
    use super::super::model::{AcceleratorType, Compression, Requirements, X86Level};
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
            cuda_runtime: None,
        });
        variant
    }

    fn needs_level(mut variant: CatalogVariant, level: X86Level) -> CatalogVariant {
        variant.usable.as_mut().unwrap().requires.x86_64_level = Some(level);
        variant
    }

    fn needs_runtime(mut variant: CatalogVariant, major: u32) -> CatalogVariant {
        let usable = variant.usable.as_mut().unwrap();
        usable.accelerator.as_mut().unwrap().cuda_runtime = Some(major);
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
            x86_64_level: None,
            cuda_libraries: None,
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

    /// A server with `gpus` that reports its CPU level and CUDA libraries as given (None as a
    /// jobworkerp before 0.28.0 does).
    fn reporting(
        level: Option<u32>,
        libraries: Option<Vec<String>>,
        gpus: Vec<GpuFacts>,
    ) -> ServerFacts {
        let mut s = with_capabilities(|c| {
            c.x86_64_level = level;
            c.cuda_libraries = libraries;
        });
        s.host.as_mut().unwrap().gpus = gpus;
        s
    }

    /// Every library a `cuda_runtime` of `major` needs.
    fn runtime_of(major: u32) -> Vec<String> {
        ["libcudart", "libcublas", "libcublasLt", "libnvrtc"]
            .iter()
            .map(|l| format!("{l}.so.{major}"))
            .collect()
    }

    fn ada() -> Vec<GpuFacts> {
        vec![gpu(Some("8.9"), Some("575"))]
    }

    fn severities(result: &Compatibility) -> Vec<Severity> {
        result.issues.iter().map(|i| i.severity).collect()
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
    fn a_cpu_level_is_checked_on_the_variant_chosen_or_named() {
        let p = plugin_with(vec![version(
            "0.3.0",
            vec![needs_level(plain("cpu-v3", LINUX), X86Level::V3)],
        )]);
        for level in [3, 4] {
            let server = reporting(Some(level), None, vec![]);
            assert_eq!(
                summary(&judge_in(&p, None, None, &server)),
                (Verdict::Compatible, Some("cpu-v3"), vec![]),
                "{level}"
            );
        }
        let v2 = reporting(Some(2), None, vec![]);
        let refused = judge_in(&p, None, None, &v2);
        assert_eq!(
            summary(&refused),
            (Verdict::Incompatible, None, vec![IssueCode::CpuLevelTooLow])
        );
        let named = judge_in(&p, None, Some("cpu-v3"), &v2);
        assert_eq!(
            summary(&named),
            (
                Verdict::Incompatible,
                Some("cpu-v3"),
                vec![IssueCode::CpuLevelTooLow]
            )
        );
        assert!(
            named.issues[0].message.contains("x86-64-v3")
                && named.issues[0].message.contains("x86-64-v2"),
            "{}",
            named.issues[0].message
        );
        // A jobworkerp before 0.28.0: installed with a warning, by default or named.
        let unreported = reporting(None, None, vec![]);
        for variant in [None, Some("cpu-v3")] {
            let result = judge_in(&p, None, variant, &unreported);
            assert_eq!(
                summary(&result),
                (
                    Verdict::CompatibleWithWarnings,
                    Some("cpu-v3"),
                    vec![IssueCode::CpuLevelUnverified]
                ),
                "{variant:?}"
            );
        }
    }

    #[test]
    fn the_highest_level_the_cpu_meets_is_chosen_and_an_unreported_one_gets_no_requirement() {
        let p = plugin_with(vec![version(
            "0.3.0",
            vec![
                plain("cpu", LINUX),
                needs_level(plain("cpu-v3", LINUX), X86Level::V3),
            ],
        )]);
        let at = |level| judge_in(&p, None, None, &reporting(level, None, vec![]));
        for level in [1, 2] {
            assert_eq!(
                summary(&at(Some(level))),
                (Verdict::Compatible, Some("cpu"), vec![])
            );
        }
        assert_eq!(
            summary(&at(Some(3))),
            (Verdict::Compatible, Some("cpu-v3"), vec![])
        );
        let unreported = at(None);
        assert_eq!(
            summary(&unreported),
            (
                Verdict::Compatible,
                Some("cpu"),
                vec![IssueCode::CpuLevelUnverified]
            )
        );
        assert_eq!(severities(&unreported), [Severity::Info]);

        // Only variants with a level: the lowest, with the warning alone.
        let levels_only = plugin_with(vec![version(
            "0.3.0",
            vec![
                needs_level(plain("cpu-v3", LINUX), X86Level::V3),
                needs_level(plain("cpu-v2", LINUX), X86Level::V2),
            ],
        )]);
        let result = judge_in(&levels_only, None, None, &reporting(None, None, vec![]));
        assert_eq!(
            summary(&result),
            (
                Verdict::CompatibleWithWarnings,
                Some("cpu-v2"),
                vec![IssueCode::CpuLevelUnverified]
            )
        );
        assert_eq!(severities(&result), [Severity::Warning]);

        // The same level twice cannot be told apart.
        let twins = plugin_with(vec![version(
            "0.3.0",
            vec![
                plain("cpu", LINUX),
                needs_level(plain("a", LINUX), X86Level::V3),
                needs_level(plain("b", LINUX), X86Level::V3),
            ],
        )]);
        assert_eq!(
            codes(&judge_in(
                &twins,
                None,
                None,
                &reporting(Some(4), None, vec![])
            )),
            [IssueCode::VariantAmbiguous]
        );
        assert_eq!(
            judge_in(&twins, None, None, &reporting(Some(2), None, vec![]))
                .variant
                .as_deref(),
            Some("cpu")
        );
    }

    #[test]
    fn a_cuda_variant_needing_a_higher_level_than_the_cpu_is_not_chosen() {
        let with_cpu = plugin_with(vec![version(
            "0.3.0",
            vec![
                plain("cpu", LINUX),
                needs_level(cuda("cuda", Some("8.9"), None), X86Level::V3),
            ],
        )]);
        let result = judge_in(&with_cpu, None, None, &reporting(Some(2), None, ada()));
        assert_eq!(
            summary(&result),
            (
                Verdict::Compatible,
                Some("cpu"),
                vec![IssueCode::CpuLevelTooLow]
            )
        );
        assert_eq!(severities(&result), [Severity::Info]);
        // Without a GPU the CUDA variant would not be chosen anyway: nothing to note.
        assert_eq!(
            summary(&judge_in(
                &with_cpu,
                None,
                None,
                &reporting(Some(2), None, vec![])
            )),
            (Verdict::Compatible, Some("cpu"), vec![])
        );

        // As llama-cpp builds: every x86_64 variant needs v3, and its CUDA links statically.
        let all_v3 = plugin_with(vec![version(
            "0.3.0",
            vec![
                needs_level(plain("cpu-v3", LINUX), X86Level::V3),
                needs_level(cuda("cuda", Some("8.9"), None), X86Level::V3),
            ],
        )]);
        assert_eq!(
            summary(&judge_in(
                &all_v3,
                None,
                None,
                &reporting(Some(2), None, ada())
            )),
            (Verdict::Incompatible, None, vec![IssueCode::CpuLevelTooLow])
        );
        assert_eq!(
            summary(&judge_in(
                &all_v3,
                None,
                None,
                &reporting(Some(3), Some(vec![]), ada())
            )),
            (Verdict::Compatible, Some("cuda"), vec![])
        );
        assert_eq!(
            summary(&judge_in(
                &all_v3,
                None,
                None,
                &reporting(None, None, ada())
            )),
            (
                Verdict::CompatibleWithWarnings,
                Some("cuda"),
                vec![IssueCode::CpuLevelUnverified]
            )
        );
    }

    #[test]
    fn a_cuda_runtime_needs_every_library_of_its_major_version() {
        let p = plugin_with(vec![version(
            "0.3.0",
            vec![
                plain("cpu", LINUX),
                needs_runtime(cuda("cuda13", Some("8.9"), None), 13),
            ],
        )]);
        let judge_with = |libraries: Option<Vec<String>>, variant: Option<&str>| {
            judge_in(&p, None, variant, &reporting(Some(3), libraries, ada()))
        };
        assert_eq!(
            summary(&judge_with(Some(runtime_of(13)), None)),
            (Verdict::Compatible, Some("cuda13"), vec![])
        );
        let mut partial = runtime_of(13);
        partial.retain(|l| l != "libnvrtc.so.13");
        for libraries in [partial.clone(), runtime_of(12), vec![]] {
            let result = judge_with(Some(libraries.clone()), None);
            assert_eq!(
                summary(&result),
                (
                    Verdict::Compatible,
                    Some("cpu"),
                    vec![IssueCode::CudaRuntimeMissing]
                ),
                "{libraries:?}"
            );
            assert_eq!(severities(&result), [Severity::Info]);
        }
        let named = judge_with(Some(partial), Some("cuda13"));
        assert_eq!(
            summary(&named),
            (
                Verdict::Incompatible,
                Some("cuda13"),
                vec![IssueCode::CudaRuntimeMissing]
            )
        );
        let message = &named.issues[0].message;
        assert!(
            message.contains("libnvrtc.so.13") && !message.contains("libcudart"),
            "{message}"
        );

        // A jobworkerp before 0.28.0 does not report its libraries.
        let unreported = judge_with(None, None);
        assert_eq!(
            summary(&unreported),
            (
                Verdict::Compatible,
                Some("cpu"),
                vec![IssueCode::CudaRuntimeUnverified]
            )
        );
        assert_eq!(severities(&unreported), [Severity::Info]);
        assert_eq!(
            summary(&judge_with(None, Some("cuda13"))),
            (
                Verdict::CompatibleWithWarnings,
                Some("cuda13"),
                vec![IssueCode::CudaRuntimeUnverified]
            )
        );
        // Without a GPU the CUDA variant would not be chosen anyway.
        assert_eq!(
            summary(&judge_in(&p, None, None, &reporting(Some(3), None, vec![]))),
            (Verdict::Compatible, Some("cpu"), vec![])
        );
    }

    #[test]
    fn a_cuda_only_version_with_a_runtime_is_refused_or_warned() {
        let p = plugin_with(vec![version(
            "0.3.0",
            vec![needs_runtime(cuda("cuda13", Some("8.9"), None), 13)],
        )]);
        assert_eq!(
            summary(&judge_in(
                &p,
                None,
                None,
                &reporting(Some(3), Some(runtime_of(12)), ada())
            )),
            (
                Verdict::Incompatible,
                None,
                vec![IssueCode::CudaRuntimeMissing]
            )
        );
        assert_eq!(
            summary(&judge_in(&p, None, None, &reporting(None, None, ada()))),
            (
                Verdict::CompatibleWithWarnings,
                Some("cuda13"),
                vec![IssueCode::CudaRuntimeUnverified]
            )
        );
    }

    #[test]
    fn a_statically_linked_cuda_variant_is_chosen_without_any_report_as_before() {
        let p = plugin_with(vec![version(
            "0.3.0",
            vec![plain("cpu", LINUX), cuda("cuda", Some("8.9"), None)],
        )]);
        assert_eq!(
            summary(&judge_in(&p, None, None, &reporting(None, None, ada()))),
            (Verdict::Compatible, Some("cuda"), vec![])
        );
    }

    #[test]
    fn without_a_gpu_a_cuda_variant_does_not_push_out_a_cpu_variant_that_cannot_be_verified() {
        let cpu_v3 = || needs_level(plain("cpu-v3", LINUX), X86Level::V3);
        let one = plugin_with(vec![version(
            "0.3.0",
            vec![cpu_v3(), cuda("cuda", Some("8.9"), None)],
        )]);
        let two = plugin_with(vec![version(
            "0.3.0",
            vec![
                cpu_v3(),
                cuda("cuda-cc89", Some("8.9"), None),
                cuda("cuda-cc120", Some("12.0"), None),
            ],
        )]);
        for p in [&one, &two] {
            assert_eq!(
                summary(&judge_in(p, None, None, &reporting(None, None, vec![]))),
                (
                    Verdict::CompatibleWithWarnings,
                    Some("cpu-v3"),
                    vec![IssueCode::CpuLevelUnverified]
                )
            );
        }
        // With a GPU the CUDA variant that fits is still preferred.
        assert_eq!(
            summary(&judge_in(&one, None, None, &reporting(None, None, ada()))),
            (Verdict::Compatible, Some("cuda"), vec![])
        );
    }

    #[test]
    fn without_a_gpu_a_cuda_only_version_still_prefers_the_cuda_variant_that_fits() {
        let p = plugin_with(vec![version(
            "0.3.0",
            vec![
                cuda("cuda", Some("8.9"), None),
                needs_runtime(cuda("cuda13", Some("8.9"), None), 13),
                needs_level(cuda("cuda-v3", Some("8.9"), None), X86Level::V3),
            ],
        )]);
        let no_host = ServerFacts {
            host: None,
            ..reporting(None, None, vec![])
        };
        for server in [&reporting(None, None, vec![]), &no_host] {
            // cuda-v3 would have been preferred had the CPU's level been known.
            assert_eq!(
                summary(&judge_in(&p, None, None, server)),
                (
                    Verdict::CompatibleWithWarnings,
                    Some("cuda"),
                    vec![IssueCode::CpuLevelUnverified, IssueCode::NoNvidiaGpu]
                )
            );
        }
    }

    #[test]
    fn without_a_gpu_a_version_with_cpu_variants_that_cannot_run_is_refused_for_the_cpu() {
        let cpu_v3 = || needs_level(plain("cpu-v3", LINUX), X86Level::V3);
        let versions = [
            vec![
                cpu_v3(),
                cuda("cuda-cc89", Some("8.9"), None),
                cuda("cuda-cc120", Some("12.0"), None),
            ],
            vec![cpu_v3(), cuda("cuda", Some("8.9"), None)],
            vec![
                cpu_v3(),
                needs_runtime(cuda("cuda13", Some("8.9"), None), 13),
            ],
        ];
        for variants in versions {
            let p = plugin_with(vec![version("0.3.0", variants)]);
            let result = judge_in(&p, None, None, &reporting(Some(2), Some(vec![]), vec![]));
            assert_eq!(
                summary(&result),
                (Verdict::Incompatible, None, vec![IssueCode::CpuLevelTooLow]),
                "{:?}",
                p.versions[0]
                    .variants
                    .iter()
                    .map(|v| &v.name)
                    .collect::<Vec<_>>()
            );
        }
    }

    #[test]
    fn a_cuda_variant_needing_a_level_put_after_one_without_is_noted() {
        let p = plugin_with(vec![version(
            "0.3.0",
            vec![
                cuda("cuda", Some("8.9"), None),
                needs_level(cuda("cuda-v3", Some("8.9"), None), X86Level::V3),
            ],
        )]);
        let result = judge_in(&p, None, None, &reporting(None, None, ada()));
        assert_eq!(
            summary(&result),
            (
                Verdict::Compatible,
                Some("cuda"),
                vec![IssueCode::CpuLevelUnverified]
            )
        );
        assert_eq!(severities(&result), [Severity::Info]);
        // The CPU meets it: the higher level is chosen.
        assert_eq!(
            judge_in(&p, None, None, &reporting(Some(3), None, ada()))
                .variant
                .as_deref(),
            Some("cuda-v3")
        );
    }

    #[test]
    fn a_cuda_variant_without_a_runtime_is_preferred_to_one_that_cannot_be_verified() {
        let p = plugin_with(vec![version(
            "0.3.0",
            vec![
                cuda("static", Some("8.9"), None),
                needs_runtime(cuda("cuda13", Some("12.0"), None), 13),
            ],
        )]);
        let blackwell = vec![gpu(Some("12.0"), Some("575"))];
        let result = judge_in(&p, None, None, &reporting(Some(3), None, blackwell.clone()));
        assert_eq!(
            summary(&result),
            (
                Verdict::Compatible,
                Some("static"),
                vec![IssueCode::CudaRuntimeUnverified]
            )
        );
        assert_eq!(
            judge_in(
                &p,
                None,
                None,
                &reporting(Some(3), Some(runtime_of(13)), blackwell)
            )
            .variant
            .as_deref(),
            Some("cuda13")
        );
    }

    #[test]
    fn the_notes_of_every_reason_a_variant_was_passed_over_are_kept() {
        let p = plugin_with(vec![version(
            "0.3.0",
            vec![
                plain("cpu", LINUX),
                needs_level(plain("cpu-v3", LINUX), X86Level::V3),
                cuda("cuda-cc120", Some("12.0"), None),
                needs_runtime(cuda("cuda13", Some("8.9"), None), 13),
            ],
        )]);
        let result = judge_in(&p, None, None, &reporting(None, None, ada()));
        assert_eq!(
            summary(&result),
            (
                Verdict::Compatible,
                Some("cpu"),
                vec![
                    IssueCode::GpuTooOld,
                    IssueCode::CpuLevelUnverified,
                    IssueCode::CudaRuntimeUnverified
                ]
            )
        );
        assert!(severities(&result).iter().all(|s| *s == Severity::Info));
    }

    #[test]
    fn every_reason_no_variant_is_left_is_given() {
        let p = plugin_with(vec![version(
            "0.3.0",
            vec![
                needs_level(plain("cpu-v3", LINUX), X86Level::V3),
                needs_runtime(cuda("cuda13", Some("8.9"), None), 13),
            ],
        )]);
        let result = judge_in(&p, None, None, &reporting(Some(2), Some(vec![]), ada()));
        assert_eq!(
            summary(&result),
            (
                Verdict::Incompatible,
                None,
                vec![IssueCode::CpuLevelTooLow, IssueCode::CudaRuntimeMissing]
            )
        );
        assert!(severities(&result)
            .iter()
            .all(|s| *s == Severity::Incompatible));
    }

    #[test]
    fn a_cpu_level_is_ignored_off_x86_64() {
        const ARM: &str = "aarch64-unknown-linux-gnu";
        let p = plugin_with(vec![version(
            "0.3.0",
            vec![needs_level(plain("cpu", ARM), X86Level::V3)],
        )]);
        let arm = ServerFacts {
            probe: ServerProbe::Capabilities(Capabilities {
                cuda_libraries: Some(vec![]),
                ..capabilities(ARM)
            }),
            ..server()
        };
        assert_eq!(
            summary(&judge_in(&p, None, None, &arm)),
            (Verdict::Compatible, Some("cpu"), vec![])
        );
    }

    #[test]
    fn variants_this_conductor_cannot_read_for_the_target_ask_for_a_newer_conductor() {
        let only_unknown = plugin_with(vec![version("0.3.0", vec![unsupported("cpu-v3", LINUX)])]);
        let result = judge_in(&only_unknown, None, None, &server());
        assert_eq!(codes(&result), [IssueCode::NoVariantForTarget]);
        assert!(
            result.issues[0].message.contains("newer conductor"),
            "{}",
            result.issues[0].message
        );
        let other_target = plugin_with(vec![version("0.3.0", vec![metal()])]);
        let result = judge_in(&other_target, None, None, &server());
        assert!(!result.issues[0].message.contains("conductor"));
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
