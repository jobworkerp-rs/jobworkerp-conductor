//! The plugin registry as conductor reads it, and the facts and results of judging whether a
//! plugin can be installed on a server. These are conductor's own types, independent of the
//! protobuf messages of jobworkerp and of the admin API.

use serde::Serialize;
use std::cmp::Ordering;
use std::fmt;
use url::Url;

/// Whether the registry is the official one, whose plugins must come from the official
/// repositories, or a mirror, trusted as configured.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Trust {
    Official,
    Mirror,
}

/// A registry as read: its plugins, in its order, and the warnings about skipped items.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Catalog {
    pub plugins: Vec<CatalogPlugin>,
    pub warnings: Vec<Warning>,
}

impl Catalog {
    pub fn plugin(&self, id: &str) -> Option<&CatalogPlugin> {
        self.plugins.iter().find(|p| p.id == id)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WarningCode {
    InvalidPlugin,
    InvalidVersion,
    InvalidVariant,
    DuplicatePlugin,
    DuplicateVersion,
    DuplicateVariant,
    /// A `yanked` that is not a reason; the version is taken as withdrawn.
    UnreadableYanked,
    /// A text of the plugin longer than conductor shows; it is left empty.
    ValueTooLong,
    /// The last warning kept: the registry had more, which are not listed.
    WarningsOmitted,
}

/// An item of the registry skipped or read with caution. Names the item, never a URL.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Warning {
    pub plugin_id: Option<String>,
    pub version: Option<String>,
    pub variant: Option<String>,
    pub code: WarningCode,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogPlugin {
    pub id: String,
    pub runner_name: String,
    pub description: Option<String>,
    pub repository: Option<String>,
    pub license: Option<String>,
    /// Newest first: the registry's order is what tells an upgrade from a downgrade.
    pub versions: Vec<CatalogVersion>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogVersion {
    pub version: String,
    pub abi: AbiVersion,
    /// Why the version was withdrawn; a withdrawn version is never chosen by default.
    pub yanked: Option<String>,
    pub variants: Vec<CatalogVariant>,
}

impl CatalogVersion {
    pub fn is_yanked(&self) -> bool {
        self.yanked.is_some()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AbiVersion {
    pub major: u32,
    pub minor: u32,
}

impl fmt::Display for AbiVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.major, self.minor)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogVariant {
    pub name: String,
    pub target: String,
    /// None when the variant has requirements this conductor does not know: it is listed, so
    /// that it can be named, but never installed.
    pub usable: Option<UsableVariant>,
}

#[cfg(test)]
impl CatalogVariant {
    pub fn is_unsupported(&self) -> bool {
        self.usable.is_none()
    }

    pub fn accelerator(&self) -> Option<&Accelerator> {
        self.usable.as_ref().and_then(|u| u.accelerator.as_ref())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UsableVariant {
    /// None for a variant without a GPU requirement.
    pub accelerator: Option<Accelerator>,
    pub requires: Requirements,
    pub artifact: Artifact,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AcceleratorType {
    NvidiaCuda,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Accelerator {
    pub kind: AcceleratorType,
    pub min_compute_capability: Option<ComputeCapability>,
    pub min_driver_version: Option<DottedVersion>,
    /// The CUDA Toolkit major version whose runtime libraries the plugin links dynamically;
    /// None for a plugin that links CUDA statically or loads it at run time.
    pub cuda_runtime: Option<u32>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Requirements {
    pub min_macos: Option<DottedVersion>,
    /// Applies to x86_64 servers only.
    pub x86_64_level: Option<X86Level>,
}

/// An x86-64 psABI microarchitecture level a plugin is built for. `v1`, the baseline every
/// x86_64 CPU meets, is no requirement and is not a value of the registry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum X86Level {
    V2,
    V3,
    V4,
}

impl X86Level {
    /// As the registry writes it (`v3`); None for anything else.
    pub fn parse(text: &str) -> Option<Self> {
        match text {
            "v2" => Some(Self::V2),
            "v3" => Some(Self::V3),
            "v4" => Some(Self::V4),
            _ => None,
        }
    }

    /// The level as jobworkerp reports a CPU's.
    pub fn number(self) -> u32 {
        match self {
            Self::V2 => 2,
            Self::V3 => 3,
            Self::V4 => 4,
        }
    }
}

/// As the registry writes it (`v3`).
impl fmt::Display for X86Level {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "v{}", self.number())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compression {
    Xz,
}

/// The file a variant is installed from, and what it must be before and after decompression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Artifact {
    pub url: Url,
    pub compression: Compression,
    pub sha256: String,
    pub size: u64,
    pub file_name: String,
    pub uncompressed_sha256: String,
    pub uncompressed_size: u64,
}

impl Artifact {
    /// Each form of the file larger than conductor's own limit, compressed first. Both are held
    /// to it: conductor stores the download, then the decompressed file.
    pub fn over_conductor_limit(&self, max_bytes: u64) -> impl Iterator<Item = (Stage, u64)> {
        [
            (Stage::Compressed, self.size),
            (Stage::Uncompressed, self.uncompressed_size),
        ]
        .into_iter()
        .filter(move |(_, size)| *size > max_bytes)
    }
}

/// The form of a plugin file: as fetched, or decompressed as installed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stage {
    Compressed,
    Uncompressed,
}

impl fmt::Display for Stage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Stage::Compressed => "compressed",
            Stage::Uncompressed => "uncompressed",
        })
    }
}

/// An NVIDIA compute capability, compared as a pair of integers (`8.9` < `12.0`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct ComputeCapability {
    pub major: u32,
    pub minor: u32,
}

impl ComputeCapability {
    /// `major.minor` in ASCII digits; None for anything else.
    pub fn parse(text: &str) -> Option<Self> {
        let (major, minor) = text.split_once('.')?;
        Some(Self {
            major: parse_digits(major)?,
            minor: parse_digits(minor)?,
        })
    }
}

impl fmt::Display for ComputeCapability {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.major, self.minor)
    }
}

/// A version of dot-separated integers (a driver or macOS version), compared part by part with
/// missing parts as 0, so `570` < `570.86.15` and `14` == `14.0`.
#[derive(Debug, Clone)]
pub struct DottedVersion {
    text: String,
    parts: Vec<u64>,
}

impl DottedVersion {
    /// One or more ASCII-digit parts separated by dots; None for anything else.
    pub fn parse(text: &str) -> Option<Self> {
        let parts = text
            .split('.')
            .map(parse_digits)
            .collect::<Option<Vec<u64>>>()?;
        Some(Self {
            text: text.to_string(),
            parts,
        })
    }

    fn part(&self, index: usize) -> u64 {
        self.parts.get(index).copied().unwrap_or(0)
    }
}

impl fmt::Display for DottedVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text)
    }
}

impl Ord for DottedVersion {
    fn cmp(&self, other: &Self) -> Ordering {
        let len = self.parts.len().max(other.parts.len());
        (0..len)
            .map(|i| self.part(i).cmp(&other.part(i)))
            .find(|o| o.is_ne())
            .unwrap_or(Ordering::Equal)
    }
}

impl PartialOrd for DottedVersion {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for DottedVersion {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}

impl Eq for DottedVersion {}

/// `str::parse` alone would accept a leading `+`; only ASCII digits are numbers here.
fn parse_digits<T: std::str::FromStr>(text: &str) -> Option<T> {
    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.parse().ok()
}

// ---- What is known about a server, the inputs of the compatibility check ----

/// What asking the server about plugin installation found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServerProbe {
    /// Disabled in conductor.
    Disabled,
    /// Not reached, or answered with an error other than the two below; the reason is shown.
    Unreachable(String),
    /// jobworkerp answered UNAUTHENTICATED: it has an AUTH_TOKEN conductor does not send.
    AuthRequired,
    /// jobworkerp answered UNIMPLEMENTED: a version without plugin installation.
    Unsupported,
    Capabilities(Capabilities),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Capabilities {
    pub enabled: bool,
    pub unavailable: Option<Unavailable>,
    pub target: String,
    pub abi: AbiVersion,
    pub max_bytes: u64,
    /// Not every jobworkerp reports it.
    pub free_bytes: Option<u64>,
    /// The x86-64 level of the server's CPU; None off x86_64 and from a jobworkerp before
    /// 0.28.0.
    pub x86_64_level: Option<u32>,
    /// The CUDA libraries (sonames) the server can load; None when not probed (off Linux and
    /// before jobworkerp 0.28.0), empty when none loaded.
    pub cuda_libraries: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Unavailable {
    InstallDisabled,
    Scalable,
    Other(String),
}

/// The active worker instances of a server, taken together.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HostFacts {
    pub os_name: String,
    pub os_version: String,
    pub gpus: Vec<GpuFacts>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GpuFacts {
    pub name: String,
    pub compute_capability: Option<String>,
    pub driver_version: Option<String>,
}

/// The four states jobworkerp reports an installed plugin in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstalledState {
    Loaded,
    NotLoaded,
    LoadedFromOtherPath,
    /// The files are there but no runner is registered for them.
    FilesOnly,
}

/// What the server has installed of the plugin being judged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstalledFacts {
    pub runner_name: String,
    pub state: InstalledState,
    // jobworkerp leaves these out when it has no record of what it installed.
    pub version: Option<String>,
    pub variant: Option<String>,
    pub sha256: Option<String>,
}

/// Everything known about one server for the check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerFacts {
    pub probe: ServerProbe,
    /// None when the server has no active worker instance.
    pub host: Option<HostFacts>,
    pub installed: Option<InstalledFacts>,
    /// The names of the server's runners; None when they could not be read, and when the
    /// installed list could not be: without it the plugin's own runner cannot be told apart.
    pub runner_names: Option<Vec<String>>,
    /// How many workers use the plugin's runner; None when it could not be read.
    pub workers_using_runner: Option<u32>,
}

// ---- The result of the compatibility check ----

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    Compatible,
    CompatibleWithWarnings,
    Incompatible,
    Undetermined,
}

/// Ordered from the lightest: the heaviest item decides the verdict.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Severity {
    Info,
    Warning,
    Incompatible,
    Undetermined,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum IssueCode {
    Unreachable,
    AuthRequired,
    ServerDisabled,
    UnsupportedServer,
    InstallDisabled,
    Scalable,
    AbiMismatch,
    NoVariantForTarget,
    VariantNotFound,
    VariantTargetMismatch,
    UnsupportedVariant,
    VariantAmbiguous,
    TooLarge,
    GpuTooOld,
    OsTooOld,
    RunnerNameTaken,
    RunnerNameChanged,
    NoNvidiaGpu,
    Yanked,
    GpuUnverified,
    OsUnverified,
    RunnerInUse,
    AlreadyInstalled,
    Upgrade,
    Downgrade,
    VariantChange,
    NotInRegistry,
    CpuLevelTooLow,
    CpuLevelUnverified,
    CudaRuntimeMissing,
    CudaRuntimeUnverified,
}

impl IssueCode {
    /// The severity an item has unless the check says otherwise (`GPU_TOO_OLD` is only
    /// informational when another variant was chosen instead).
    pub fn severity(self) -> Severity {
        use IssueCode::*;
        match self {
            Unreachable | AuthRequired => Severity::Undetermined,
            ServerDisabled
            | UnsupportedServer
            | InstallDisabled
            | Scalable
            | AbiMismatch
            | NoVariantForTarget
            | VariantNotFound
            | VariantTargetMismatch
            | UnsupportedVariant
            | VariantAmbiguous
            | TooLarge
            | GpuTooOld
            | OsTooOld
            | RunnerNameTaken
            | RunnerNameChanged
            | CpuLevelTooLow
            | CudaRuntimeMissing => Severity::Incompatible,
            // A plugin built for a higher x86-64 level than the CPU's crashes the worker
            // process, so an unverified level is more than a note.
            NoNvidiaGpu | Yanked | CpuLevelUnverified | CudaRuntimeUnverified => Severity::Warning,
            GpuUnverified | OsUnverified | RunnerInUse | AlreadyInstalled | Upgrade | Downgrade
            | VariantChange | NotInRegistry => Severity::Info,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Issue {
    pub code: IssueCode,
    pub severity: Severity,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Compatibility {
    pub verdict: Verdict,
    /// The variant that would be installed; None when none could be chosen.
    pub variant: Option<String>,
    pub issues: Vec<Issue>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_forms_over_the_conductor_limit_are_named_compressed_first() {
        let artifact = Artifact {
            url: Url::parse("https://example.com/p.so.xz").unwrap(),
            compression: Compression::Xz,
            sha256: "a".repeat(64),
            size: 1000,
            file_name: "libp.so".to_string(),
            uncompressed_sha256: "b".repeat(64),
            uncompressed_size: 4000,
        };
        let over = |max| artifact.over_conductor_limit(max).collect::<Vec<_>>();
        assert_eq!(over(4000), []);
        assert_eq!(over(3999), [(Stage::Uncompressed, 4000)]);
        assert_eq!(
            over(999),
            [(Stage::Compressed, 1000), (Stage::Uncompressed, 4000)]
        );
        assert_eq!(Stage::Compressed.to_string(), "compressed");
        assert_eq!(
            AbiVersion {
                major: 1,
                minor: 12
            }
            .to_string(),
            "1.12"
        );
    }

    #[test]
    fn x86_64_levels_are_read_as_the_registry_writes_them() {
        assert_eq!(X86Level::parse("v2"), Some(X86Level::V2));
        assert_eq!(X86Level::parse("v4"), Some(X86Level::V4));
        for bad in ["v1", "v5", "V3", "3", "x86-64-v3", " v3", ""] {
            assert_eq!(X86Level::parse(bad), None, "{bad}");
        }
        assert!(X86Level::V2 < X86Level::V3 && X86Level::V3 < X86Level::V4);
        assert_eq!(X86Level::V3.number(), 3);
        assert_eq!(X86Level::V3.to_string(), "v3");
    }

    #[test]
    fn compute_capabilities_compare_as_integer_pairs() {
        let cc = |s| ComputeCapability::parse(s).unwrap();
        assert!(cc("12.0") > cc("8.9"));
        assert!(cc("8.10") > cc("8.9"));
        assert_eq!(cc("8.9"), cc("08.9"));
        for bad in ["8", "8.9.1", "a.b", "8.", ".9", "+8.9", "８.９", " 8.9", ""] {
            assert_eq!(ComputeCapability::parse(bad), None, "{bad}");
        }
    }

    #[test]
    fn dotted_versions_compare_part_by_part_with_missing_parts_as_zero() {
        let v = |s| DottedVersion::parse(s).unwrap();
        assert!(v("570") < v("570.86.15"));
        assert!(v("570.86.15") < v("571"));
        assert_eq!(v("14"), v("14.0.0"));
        assert!(v("13.6") < v("14.0"));
        assert!(v("10.15.7") < v("11"));
        assert_eq!(v("14.0").to_string(), "14.0");
        for bad in ["", "14.", ".1", "14..0", "14.a", "v14", "１４", "14.0 "] {
            assert_eq!(DottedVersion::parse(bad), None, "{bad}");
        }
    }
}
