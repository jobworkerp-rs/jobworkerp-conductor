//! Reading the plugin registry (`registry/v1/index.json`). Items are read one by one, so one bad
//! item skips itself (with a warning) instead of the whole registry, and fields this conductor
//! does not know are ignored, except inside the requirements of a variant: a variant needing what
//! this conductor cannot check is kept but never used, rather than installed where it cannot run.
//!
//! Nothing read here, warnings and errors included, carries a URL: the registry URL of a mirror
//! may hold a token in its userinfo or query.

use super::model::{
    AbiVersion, Accelerator, AcceleratorType, Artifact, Catalog, CatalogPlugin, CatalogVariant,
    CatalogVersion, Compression, ComputeCapability, DottedVersion, Requirements, Trust,
    UsableVariant, Warning, WarningCode, X86Level,
};
use super::settings::PluginInstallSettings;
use crate::app::safe_fetch::{FetchError, RequestLimits, SafeFetcher};
use regex::Regex;
use serde_json::{Map, Value};
use std::collections::HashSet;
use std::hash::Hash;
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};
use url::Url;

const MAX_REGISTRY_BYTES: u64 = 4 * 1024 * 1024;
const REGISTRY_TIMEOUT: Duration = Duration::from_secs(10);
const CACHE_TTL: Duration = Duration::from_secs(10 * 60);

/// conductor's own words for a version withdrawn with a reason it cannot show.
const UNREADABLE_YANKED_REASON: &str = "withdrawn, with a reason the registry gives unreadably";

const MAX_YANKED_CHARS: usize = 512;
const MAX_VERSION_CHARS: usize = 64;
/// Longer texts are shown to users and agents as empty: they are listed with every plugin, and a
/// registry is not trusted to keep them short.
const MAX_DESCRIPTION_CHARS: usize = 1024;
const MAX_LICENSE_CHARS: usize = 256;

/// Warnings kept from one registry. A hostile registry can list millions of broken items, and a
/// warning costs more memory than the few bytes that cause it, so the size limit of the
/// registry alone does not bound them.
const MAX_WARNINGS: usize = 200;

// ASCII classes are written out: `\d` would admit digits of other scripts.
static ID: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^[a-z0-9][a-z0-9._-]{0,63}$").unwrap());
static RUNNER_NAME: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[A-Za-z][A-Za-z0-9_-]{0,127}$").unwrap());
static REPOSITORY: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^https://github\.com/jobworkerp-rs/[A-Za-z0-9_-][A-Za-z0-9._-]*$").unwrap()
});
static VERSION: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$").unwrap());
static VARIANT_NAME: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[a-z0-9][a-z0-9._+-]{0,63}$").unwrap());
static ASSET: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[A-Za-z0-9][A-Za-z0-9._+-]*\.xz$").unwrap());
static SHA256: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^[0-9a-f]{64}$").unwrap());
static FILE_NAME: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[A-Za-z0-9][A-Za-z0-9._+-]{0,127}\.(so|dylib)$").unwrap());
static CUDA_RUNTIME: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^[1-9][0-9]*$").unwrap());

const ACCELERATOR_KEYS: [&str; 4] = [
    "type",
    "min_compute_capability",
    "min_driver_version",
    "cuda_runtime",
];
const REQUIRES_KEYS: [&str; 2] = ["min_macos", "x86_64_level"];
const NVIDIA_CUDA: &str = "nvidia_cuda";
const XZ: &str = "xz";

/// Why the registry cannot be read at all.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ParseError {
    #[error("the registry is not JSON")]
    NotJson,
    #[error("the registry has a schema_version this conductor does not know")]
    UnknownSchemaVersion,
    #[error("the registry has no plugin list")]
    NoPlugins,
}

/// Where in the registry an item is, for its warnings.
#[derive(Clone, Copy, Default)]
struct Place<'a> {
    plugin: Option<&'a str>,
    version: Option<&'a str>,
    variant: Option<&'a str>,
}

impl Place<'_> {
    fn warn(&self, warnings: &mut Vec<Warning>, code: WarningCode, message: &str) {
        if warnings.len() < MAX_WARNINGS {
            warnings.push(Warning {
                plugin_id: self.plugin.map(str::to_string),
                version: self.version.map(str::to_string),
                variant: self.variant.map(str::to_string),
                code,
                message: message.to_string(),
            });
        } else if warnings.len() == MAX_WARNINGS {
            warnings.push(Warning {
                plugin_id: None,
                version: None,
                variant: None,
                code: WarningCode::WarningsOmitted,
                message: format!("only the first {MAX_WARNINGS} warnings are listed"),
            });
        }
    }

    /// Warns and skips the item.
    fn skip<T>(&self, warnings: &mut Vec<Warning>, code: WarningCode, message: &str) -> Option<T> {
        self.warn(warnings, code, message);
        None
    }
}

/// What a plugin's files are checked against, the same for each of its versions and variants.
#[derive(Clone, Copy)]
struct Source<'a> {
    trust: Trust,
    /// Checked to be an official repository when the registry is the official one.
    repository: Option<&'a str>,
}

/// The plugins of a registry, in its order, and why any item was skipped.
pub fn parse(bytes: &[u8], trust: Trust) -> Result<Catalog, ParseError> {
    let root: Value = serde_json::from_slice(bytes).map_err(|_| ParseError::NotJson)?;
    if root.get("schema_version").and_then(Value::as_u64) != Some(1) {
        return Err(ParseError::UnknownSchemaVersion);
    }
    let items = root
        .get("plugins")
        .and_then(Value::as_array)
        .ok_or(ParseError::NoPlugins)?;
    let mut warnings = Vec::new();
    let plugins = first_of_each(
        items,
        &mut warnings,
        |item, warnings| read_plugin(item, trust, warnings),
        |plugin| plugin.id.clone(),
        |plugin, warnings| {
            Place {
                plugin: Some(&plugin.id),
                ..Default::default()
            }
            .warn(
                warnings,
                WarningCode::DuplicatePlugin,
                "a plugin with this id comes earlier in the registry",
            )
        },
    );
    Ok(Catalog { plugins, warnings })
}

/// The items read, in order, with each one whose key a valid item before it already has
/// skipped (and `duplicate` called to warn about it): the first valid item wins.
fn first_of_each<T, K: Eq + Hash>(
    items: &[Value],
    warnings: &mut Vec<Warning>,
    mut read: impl FnMut(&Value, &mut Vec<Warning>) -> Option<T>,
    key: impl Fn(&T) -> K,
    duplicate: impl Fn(&T, &mut Vec<Warning>),
) -> Vec<T> {
    let mut seen = HashSet::new();
    let mut kept = Vec::new();
    for item in items {
        let Some(read) = read(item, warnings) else {
            continue;
        };
        if seen.insert(key(&read)) {
            kept.push(read);
        } else {
            duplicate(&read, warnings);
        }
    }
    kept
}

fn string<'a>(object: &'a Map<String, Value>, key: &str) -> Option<&'a str> {
    object.get(key).and_then(Value::as_str)
}

fn matching<'a>(object: &'a Map<String, Value>, key: &str, pattern: &Regex) -> Option<&'a str> {
    string(object, key).filter(|s| pattern.is_match(s))
}

fn positive(object: &Map<String, Value>, key: &str) -> Option<u64> {
    object.get(key).and_then(Value::as_u64).filter(|n| *n >= 1)
}

/// A key that may be left out: null counts as left out.
fn optional<'a>(object: &'a Map<String, Value>, key: &str) -> Option<&'a Value> {
    object.get(key).filter(|v| !v.is_null())
}

fn read_plugin(item: &Value, trust: Trust, warnings: &mut Vec<Warning>) -> Option<CatalogPlugin> {
    const INVALID: WarningCode = WarningCode::InvalidPlugin;
    let unnamed = Place::default();
    let Some(object) = item.as_object() else {
        return unnamed.skip(warnings, INVALID, "a plugin is not an object");
    };
    let Some(id) = matching(object, "id", &ID) else {
        return unnamed.skip(warnings, INVALID, "a plugin has no valid id");
    };
    let place = Place {
        plugin: Some(id),
        ..Default::default()
    };
    let Some(runner_name) =
        matching(object, "runner_name", &RUNNER_NAME).filter(|name| !name.contains("___"))
    else {
        return place.skip(warnings, INVALID, "the plugin has no valid runner_name");
    };
    let repository = string(object, "repository");
    let official_repository =
        repository.is_some_and(|r| REPOSITORY.is_match(r) && !r.ends_with(".git"));
    if trust == Trust::Official && !official_repository {
        return place.skip(
            warnings,
            INVALID,
            "the plugin's repository is not one of the official repositories",
        );
    }
    let Some(items) = object.get("versions").and_then(Value::as_array) else {
        return place.skip(warnings, INVALID, "the plugin has no version list");
    };
    let source = Source { trust, repository };
    let versions = first_of_each(
        items,
        warnings,
        |item, warnings| read_version(item, source, place, warnings),
        |version| version.version.clone(),
        |version, warnings| {
            Place {
                version: Some(&version.version),
                ..place
            }
            .warn(
                warnings,
                WarningCode::DuplicateVersion,
                "this version comes earlier in the plugin",
            )
        },
    );
    Some(CatalogPlugin {
        id: id.to_string(),
        runner_name: runner_name.to_string(),
        description: bounded_text(
            object,
            "description",
            MAX_DESCRIPTION_CHARS,
            place,
            warnings,
        ),
        repository: repository.map(str::to_string),
        license: bounded_text(object, "license", MAX_LICENSE_CHARS, place, warnings),
        versions,
    })
}

/// A text of at most `max_chars` characters; a longer one is emptied with a warning, as the
/// plugin is still usable without it.
fn bounded_text(
    object: &Map<String, Value>,
    key: &str,
    max_chars: usize,
    place: Place,
    warnings: &mut Vec<Warning>,
) -> Option<String> {
    let text = string(object, key)?;
    // Stop counting at the limit: the text is untrusted and may be large.
    if text.chars().nth(max_chars).is_none() {
        return Some(text.to_string());
    }
    place.warn(
        warnings,
        WarningCode::ValueTooLong,
        &format!("the plugin's {key} is longer than {max_chars} characters; it is left empty"),
    );
    Some(String::new())
}

fn read_abi(value: Option<&Value>) -> Option<AbiVersion> {
    let object = value?.as_object()?;
    let part = |key| {
        object
            .get(key)
            .and_then(Value::as_u64)
            .and_then(|n| u32::try_from(n).ok())
    };
    Some(AbiVersion {
        major: part("major")?,
        minor: part("minor")?,
    })
}

fn read_version(
    item: &Value,
    source: Source,
    place: Place,
    warnings: &mut Vec<Warning>,
) -> Option<CatalogVersion> {
    const INVALID: WarningCode = WarningCode::InvalidVersion;
    let Some(object) = item.as_object() else {
        return place.skip(warnings, INVALID, "a version is not an object");
    };
    let Some(version) =
        matching(object, "version", &VERSION).filter(|v| v.len() <= MAX_VERSION_CHARS)
    else {
        return place.skip(
            warnings,
            INVALID,
            "a version has no valid MAJOR.MINOR.PATCH version",
        );
    };
    let place = Place {
        version: Some(version),
        ..place
    };
    let Some(abi) = read_abi(object.get("abi")) else {
        return place.skip(warnings, INVALID, "the version has no valid abi");
    };
    let Some(items) = object.get("variants").and_then(Value::as_array) else {
        return place.skip(warnings, INVALID, "the version has no variant list");
    };
    let yanked = read_yanked(object, place, warnings);
    let variants = first_of_each(
        items,
        warnings,
        |item, warnings| read_variant(item, source, place, warnings),
        |variant| (variant.name.clone(), variant.target.clone()),
        |variant, warnings| {
            Place {
                variant: Some(&variant.name),
                ..place
            }
            .warn(
                warnings,
                WarningCode::DuplicateVariant,
                "a variant with this name and target comes earlier in the version",
            )
        },
    );
    Some(CatalogVersion {
        version: version.to_string(),
        abi,
        yanked,
        variants,
    })
}

/// A reason that cannot be read still withdraws the version: the safe side.
fn read_yanked(
    object: &Map<String, Value>,
    place: Place,
    warnings: &mut Vec<Warning>,
) -> Option<String> {
    match object.get("yanked") {
        None | Some(Value::Null) => None,
        Some(Value::String(reason)) if (1..=MAX_YANKED_CHARS).contains(&reason.chars().count()) => {
            Some(reason.clone())
        }
        Some(_) => {
            place.warn(
                warnings,
                WarningCode::UnreadableYanked,
                &format!(
                    "the version's yanked is not a reason of 1 to {MAX_YANKED_CHARS} characters; it is taken as withdrawn"
                ),
            );
            Some(UNREADABLE_YANKED_REASON.to_string())
        }
    }
}

/// Whether a variant asks for anything this conductor does not know: an unknown key or value
/// in `compression`, `accelerator` or `requires`. Malformed known values are not unknown; they
/// make the variant invalid when it is read. An x86-64 level is a name, not a number, so any
/// other name is one this conductor does not know (a higher level, or `v1`, which the registry
/// does not write).
fn has_unknown_requirement(object: &Map<String, Value>) -> bool {
    let unknown_compression = string(object, "compression").is_some_and(|c| c != XZ);
    let unknown_keys = |key: &str, known: &[&str]| {
        optional(object, key)
            .and_then(Value::as_object)
            .is_some_and(|m| m.keys().any(|k| !known.contains(&k.as_str())))
    };
    let nested_string = |section: &str, key: &str| {
        optional(object, section)
            .and_then(Value::as_object)
            .and_then(|m| string(m, key))
    };
    let unknown_accelerator_type =
        nested_string("accelerator", "type").is_some_and(|t| t != NVIDIA_CUDA);
    let unknown_x86_64_level = nested_string("requires", "x86_64_level")
        .is_some_and(|level| X86Level::parse(level).is_none());
    unknown_compression
        || unknown_keys("accelerator", &ACCELERATOR_KEYS)
        || unknown_accelerator_type
        || unknown_keys("requires", &REQUIRES_KEYS)
        || unknown_x86_64_level
}

fn read_variant(
    item: &Value,
    source: Source,
    place: Place,
    warnings: &mut Vec<Warning>,
) -> Option<CatalogVariant> {
    const INVALID: WarningCode = WarningCode::InvalidVariant;
    let Some(object) = item.as_object() else {
        return place.skip(warnings, INVALID, "a variant is not an object");
    };
    let name = matching(object, "name", &VARIANT_NAME);
    let place = Place {
        variant: name,
        ..place
    };
    let (Some(name), Some(target)) = (name, string(object, "target").filter(|t| !t.is_empty()))
    else {
        return place.skip(warnings, INVALID, "a variant has no valid name or target");
    };
    let usable = if has_unknown_requirement(object) {
        None
    } else {
        match read_usable(object, source, place.version) {
            Ok(usable) => Some(usable),
            Err(message) => return place.skip(warnings, INVALID, message),
        }
    };
    Some(CatalogVariant {
        name: name.to_string(),
        target: target.to_string(),
        usable,
    })
}

/// An optional value that must parse when present; `invalid` when it does not.
fn optional_parsed<T>(
    object: &Map<String, Value>,
    key: &str,
    parse: impl Fn(&str) -> Option<T>,
    invalid: &'static str,
) -> Result<Option<T>, &'static str> {
    match optional(object, key) {
        None => Ok(None),
        Some(value) => value.as_str().and_then(parse).map(Some).ok_or(invalid),
    }
}

fn read_accelerator(object: &Map<String, Value>) -> Result<Option<Accelerator>, &'static str> {
    const INVALID: &str = "the variant's accelerator is not valid";
    let Some(value) = optional(object, "accelerator") else {
        return Ok(None);
    };
    let accelerator = value.as_object().ok_or(INVALID)?;
    if string(accelerator, "type") != Some(NVIDIA_CUDA) {
        return Err(INVALID);
    }
    Ok(Some(Accelerator {
        kind: AcceleratorType::NvidiaCuda,
        min_compute_capability: optional_parsed(
            accelerator,
            "min_compute_capability",
            ComputeCapability::parse,
            INVALID,
        )?,
        min_driver_version: optional_parsed(
            accelerator,
            "min_driver_version",
            DottedVersion::parse,
            INVALID,
        )?,
        cuda_runtime: optional_parsed(
            accelerator,
            "cuda_runtime",
            |text| {
                CUDA_RUNTIME
                    .is_match(text)
                    .then(|| text.parse().ok())
                    .flatten()
            },
            INVALID,
        )?,
    }))
}

fn read_requires(object: &Map<String, Value>) -> Result<Requirements, &'static str> {
    const INVALID: &str = "the variant's requires is not valid";
    let Some(value) = optional(object, "requires") else {
        return Ok(Requirements::default());
    };
    let requires = value.as_object().ok_or(INVALID)?;
    Ok(Requirements {
        min_macos: optional_parsed(requires, "min_macos", DottedVersion::parse, INVALID)?,
        x86_64_level: optional_parsed(requires, "x86_64_level", X86Level::parse, INVALID)?,
    })
}

/// `version` is the version the variant is listed under.
fn read_usable(
    object: &Map<String, Value>,
    source: Source,
    version: Option<&str>,
) -> Result<UsableVariant, &'static str> {
    let accelerator = read_accelerator(object)?;
    let requires = read_requires(object)?;
    if string(object, "compression") != Some(XZ) {
        return Err("the variant's compression is not given");
    }
    let url = string(object, "url")
        .and_then(|u| Url::parse(u).ok())
        .ok_or("the variant's url is not a valid URL")?;
    if source.trust == Trust::Official {
        let asset = matching(object, "asset", &ASSET).ok_or("the variant's asset is not valid")?;
        let repository = source.repository.ok_or("the plugin has no repository")?;
        // Compared as parsed URLs, not as prefixes: `..` or a different case could point
        // elsewhere under the same prefix.
        let expected = version.and_then(|version| {
            Url::parse(&format!(
                "{repository}/releases/download/v{version}/{asset}"
            ))
            .ok()
        });
        if expected.as_ref() != Some(&url) {
            return Err(
                "the variant's url is not the release asset of the version in the plugin's repository",
            );
        }
    }
    let sha256 = matching(object, "sha256", &SHA256).ok_or("the variant's sha256 is not valid")?;
    let uncompressed_sha256 = matching(object, "uncompressed_sha256", &SHA256)
        .ok_or("the variant's uncompressed_sha256 is not valid")?;
    let size = positive(object, "size").ok_or("the variant's size is not valid")?;
    let uncompressed_size = positive(object, "uncompressed_size")
        .ok_or("the variant's uncompressed_size is not valid")?;
    let file_name =
        matching(object, "file_name", &FILE_NAME).ok_or("the variant's file_name is not valid")?;
    Ok(UsableVariant {
        accelerator,
        requires,
        artifact: Artifact {
            url,
            compression: Compression::Xz,
            sha256: sha256.to_string(),
            size,
            file_name: file_name.to_string(),
            uncompressed_sha256: uncompressed_sha256.to_string(),
            uncompressed_size,
        },
    })
}

/// The registry cannot be read: fetching it failed (a 404 included, as before a mirror first
/// publishes it) or it is not a registry this conductor reads.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RegistryError {
    #[error("cannot read the plugin registry: {0}")]
    Fetch(FetchError),
    #[error("cannot read the plugin registry: {0}")]
    Parse(ParseError),
    #[error("cannot read the plugin registry: reading it was cancelled")]
    Cancelled,
}

/// The result of a blocking task. A panic in it is passed on as it would be without the task;
/// a task the runtime cancelled while shutting down is an error, as it has no panic to pass on.
fn unwind_or_cancelled<T>(joined: Result<T, tokio::task::JoinError>) -> Result<T, RegistryError> {
    match joined.map_err(tokio::task::JoinError::try_into_panic) {
        Ok(value) => Ok(value),
        Err(Ok(panic)) => std::panic::resume_unwind(panic),
        Err(Err(_cancelled)) => Err(RegistryError::Cancelled),
    }
}

/// What the last reads of the registry left.
#[derive(Default)]
struct Cache {
    /// The last registry read successfully, and when.
    catalog: Option<(Instant, Arc<Catalog>)>,
    /// The last failure, and when: shared with the callers that were already waiting for it.
    failure: Option<(Instant, RegistryError)>,
}

/// The configured registry, read again after [`CACHE_TTL`] or on request. Only a registry read
/// successfully is kept; a failure is given to the callers that were waiting for that read, and
/// the next caller tries again.
pub struct Registry {
    url: Url,
    trust: Trust,
    fetcher: Arc<SafeFetcher>,
    ttl: Duration,
    // Held while fetching, so concurrent requests share one fetch.
    cache: tokio::sync::Mutex<Cache>,
}

impl std::fmt::Debug for Registry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Registry")
            .field("trust", &self.trust)
            .finish_non_exhaustive()
    }
}

impl Registry {
    pub fn new(settings: &PluginInstallSettings, fetcher: Arc<SafeFetcher>) -> Self {
        Self::with_ttl(settings, fetcher, CACHE_TTL)
    }

    fn with_ttl(
        settings: &PluginInstallSettings,
        fetcher: Arc<SafeFetcher>,
        ttl: Duration,
    ) -> Self {
        Self {
            url: settings.registry_url().clone(),
            trust: settings.trust(),
            fetcher,
            ttl,
            cache: tokio::sync::Mutex::new(Cache::default()),
        }
    }

    /// The registry, read again when `refresh` is set unless a read finished while this call
    /// waited for another: that read is as fresh as one this call would make.
    pub async fn catalog(&self, refresh: bool) -> Result<Arc<Catalog>, RegistryError> {
        let requested_at = Instant::now();
        let mut cache = self.cache.lock().await;
        if let Some((at, catalog)) = &cache.catalog {
            if *at > requested_at || (!refresh && at.elapsed() < self.ttl) {
                return Ok(catalog.clone());
            }
        }
        if let Some((at, error)) = &cache.failure {
            if *at > requested_at {
                return Err(error.clone());
            }
        }
        let read = self.read().await;
        let now = Instant::now();
        match &read {
            Ok(catalog) => {
                cache.catalog = Some((now, catalog.clone()));
                cache.failure = None;
            }
            Err(error) => cache.failure = Some((now, error.clone())),
        }
        read
    }

    async fn read(&self) -> Result<Arc<Catalog>, RegistryError> {
        let limits = RequestLimits {
            timeout: REGISTRY_TIMEOUT,
            max_bytes: MAX_REGISTRY_BYTES,
        };
        let text = self
            .fetcher
            .fetch_text(self.url.as_str(), limits)
            .await
            .map_err(RegistryError::Fetch)?;
        let trust = self.trust;
        // Parsing a registry of megabytes would hold up the other tasks of this worker thread.
        let parsed = unwind_or_cancelled(
            tokio::task::spawn_blocking(move || parse(text.as_bytes(), trust)).await,
        )?;
        parsed.map(Arc::new).map_err(RegistryError::Parse)
    }
}

#[cfg(test)]
pub(crate) mod examples {
    //! Registry JSON for tests.

    use serde_json::{json, Value};

    pub(crate) const REPOSITORY: &str = "https://github.com/jobworkerp-rs/whisper-runner";
    pub(crate) const SHA_A: &str =
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    pub(crate) const SHA_B: &str =
        "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

    pub(crate) fn variant(name: &str, target: &str, version: &str) -> Value {
        let asset = format!("whisper_runner-{name}-{target}.so.xz");
        json!({
            "name": name,
            "target": target,
            "requires": {},
            "asset": asset,
            "url": format!("{REPOSITORY}/releases/download/v{version}/{asset}"),
            "compression": "xz",
            "sha256": SHA_A,
            "size": 1000,
            "file_name": "libwhisper_runner.so",
            "uncompressed_sha256": SHA_B,
            "uncompressed_size": 4000
        })
    }

    pub(crate) fn version(version: &str, variants: Vec<Value>) -> Value {
        json!({
            "version": version,
            "abi": { "major": 1, "minor": 1 },
            "yanked": null,
            "variants": variants
        })
    }

    pub(crate) fn plugin(id: &str, versions: Vec<Value>) -> Value {
        json!({
            "id": id,
            "runner_name": "Whisper",
            "description": "speech to text",
            "repository": REPOSITORY,
            "license": "MIT",
            "versions": versions
        })
    }

    pub(crate) fn registry(plugins: Vec<Value>) -> Value {
        json!({ "schema_version": 1, "plugins": plugins })
    }
}

#[cfg(test)]
mod tests {
    use super::examples::{plugin, registry, variant, version, REPOSITORY, SHA_A, SHA_B};
    use super::*;
    use crate::app::safe_fetch::test_server::{
        assert_hides_url, closed_port, serve, Reply, SECRET,
    };
    use crate::app::safe_fetch::ClientLimits;
    use serde_json::json;
    use std::path::PathBuf;
    use std::sync::atomic::Ordering;

    const LINUX: &str = "x86_64-unknown-linux-gnu";
    const DARWIN: &str = "aarch64-apple-darwin";

    fn read(value: &Value, trust: Trust) -> (Vec<CatalogPlugin>, Vec<Warning>) {
        let catalog = parse(value.to_string().as_bytes(), trust).unwrap();
        (catalog.plugins, catalog.warnings)
    }

    fn one_variant(value: Value, trust: Trust) -> (Option<CatalogVariant>, Vec<Warning>) {
        let (plugins, warnings) = read(
            &registry(vec![plugin("whisper", vec![version("0.3.0", vec![value])])]),
            trust,
        );
        let variant = plugins[0].versions[0].variants.first().cloned();
        (variant, warnings)
    }

    fn with(mut value: Value, key: &str, field: Value) -> Value {
        value[key] = field;
        value
    }

    fn without(mut value: Value, key: &str) -> Value {
        value.as_object_mut().unwrap().remove(key);
        value
    }

    fn codes(warnings: &[Warning]) -> Vec<WarningCode> {
        warnings.iter().map(|w| w.code).collect()
    }

    #[test]
    fn a_valid_registry_is_read_with_unknown_fields_ignored() {
        let mut cuda = variant("cuda12.8-cc89", LINUX, "0.3.0");
        cuda["accelerator"] = json!({
            "type": "nvidia_cuda",
            "min_compute_capability": "8.9",
            "min_driver_version": "570"
        });
        cuda["future_field"] = json!({"anything": true});
        let mut metal = variant("metal", DARWIN, "0.3.0");
        metal["requires"] = json!({"min_macos": "14.0"});
        metal["file_name"] = json!("libwhisper_runner.dylib");
        let mut whisper = plugin(
            "whisper",
            vec![version(
                "0.3.0",
                vec![variant("cpu", LINUX, "0.3.0"), cuda, metal],
            )],
        );
        whisper["homepage"] = json!("https://example.com");
        let mut value = registry(vec![whisper]);
        value["generated_at"] = json!("2026-12-01");

        let (plugins, warnings) = read(&value, Trust::Official);
        assert_eq!(warnings, vec![]);
        let whisper = &plugins[0];
        assert_eq!(whisper.id, "whisper");
        assert_eq!(whisper.runner_name, "Whisper");
        assert_eq!(whisper.repository.as_deref(), Some(REPOSITORY));
        assert_eq!(whisper.license.as_deref(), Some("MIT"));
        let v = &whisper.versions[0];
        assert_eq!(v.abi, AbiVersion { major: 1, minor: 1 });
        assert_eq!(v.yanked, None);
        let names: Vec<_> = v.variants.iter().map(|v| v.name.as_str()).collect();
        assert_eq!(names, ["cpu", "cuda12.8-cc89", "metal"]);
        let cpu = v.variants[0].usable.as_ref().unwrap();
        assert_eq!(cpu.accelerator, None);
        assert_eq!(cpu.artifact.sha256, SHA_A);
        assert_eq!(cpu.artifact.uncompressed_sha256, SHA_B);
        assert_eq!(cpu.artifact.size, 1000);
        assert_eq!(cpu.artifact.uncompressed_size, 4000);
        assert_eq!(cpu.artifact.file_name, "libwhisper_runner.so");
        assert_eq!(cpu.artifact.compression, Compression::Xz);
        let accelerator = v.variants[1].accelerator().unwrap();
        assert_eq!(
            accelerator.min_compute_capability,
            ComputeCapability::parse("8.9")
        );
        assert_eq!(accelerator.min_driver_version, DottedVersion::parse("570"));
        let metal = v.variants[2].usable.as_ref().unwrap();
        assert_eq!(metal.requires.min_macos, DottedVersion::parse("14.0"));
    }

    #[test]
    fn unknown_requirements_keep_the_variant_listed_but_unsupported() {
        let base = || variant("cpu", LINUX, "0.3.0");
        let cases = [
            with(base(), "accelerator", json!({"type": "amd_rocm"})),
            with(
                base(),
                "accelerator",
                json!({"type": "nvidia_cuda", "min_vram": "8G"}),
            ),
            with(base(), "requires", json!({"min_glibc": "2.39"})),
            // Levels this conductor does not know: the baseline is no requirement, and a level
            // above v4 would be one of a newer format.
            with(base(), "requires", json!({"x86_64_level": "v1"})),
            with(base(), "requires", json!({"x86_64_level": "v5"})),
            with(base(), "requires", json!({"x86_64_level": "x86-64-v3"})),
            with(base(), "compression", json!("zstd")),
            // Only the name and the target are checked: the rules for files may change with
            // the requirement that is unknown here.
            without(
                without(with(base(), "compression", json!("zstd")), "sha256"),
                "url",
            ),
            // The unknown key wins over a malformed known one.
            with(
                base(),
                "accelerator",
                json!({"type": "nvidia_cuda", "min_compute_capability": "x", "new": 1}),
            ),
        ];
        for case in cases {
            let (variant, warnings) = one_variant(case.clone(), Trust::Official);
            let variant = variant.unwrap_or_else(|| panic!("skipped: {case}"));
            assert!(variant.is_unsupported(), "{case}");
            assert_eq!(variant.name, "cpu");
            assert_eq!(variant.target, LINUX);
            assert_eq!(warnings, vec![], "{case}");
        }
        // An unsupported variant still needs a valid name and target.
        let (variant, warnings) = one_variant(
            with(
                with(base(), "compression", json!("zstd")),
                "name",
                json!("CPU"),
            ),
            Trust::Official,
        );
        assert_eq!(variant, None);
        assert_eq!(codes(&warnings), [WarningCode::InvalidVariant]);
    }

    #[test]
    fn an_invalid_variant_value_skips_that_variant_only() {
        let base = || variant("cpu", LINUX, "0.3.0");
        let cases = [
            with(base(), "name", json!("CPU")),
            with(base(), "name", json!("")),
            with(base(), "target", json!("")),
            with(base(), "target", json!(7)),
            with(base(), "sha256", json!(SHA_A.to_uppercase())),
            with(base(), "sha256", json!(&SHA_A[1..])),
            with(base(), "uncompressed_sha256", json!("x".repeat(64))),
            with(base(), "size", json!(0)),
            with(base(), "size", json!(-1)),
            with(base(), "size", json!("1000")),
            with(base(), "uncompressed_size", json!(1.5)),
            with(base(), "file_name", json!("../libx.so")),
            with(base(), "file_name", json!("libx.dll")),
            without(base(), "compression"),
            with(base(), "compression", json!(1)),
            with(base(), "accelerator", json!("nvidia_cuda")),
            with(
                base(),
                "accelerator",
                json!({"min_compute_capability": "8.9"}),
            ),
            with(
                base(),
                "accelerator",
                json!({"type": "nvidia_cuda", "min_compute_capability": "8"}),
            ),
            with(
                base(),
                "accelerator",
                json!({"type": "nvidia_cuda", "min_driver_version": "570.x"}),
            ),
            // `\d` would take these Arabic-Indic digits for numbers.
            with(
                base(),
                "accelerator",
                json!({"type": "nvidia_cuda", "min_compute_capability": "٨.٩"}),
            ),
            with(base(), "requires", json!([])),
            with(base(), "requires", json!({"min_macos": 14})),
            with(base(), "requires", json!({"x86_64_level": 3})),
            with(
                base(),
                "accelerator",
                json!({"type": "nvidia_cuda", "cuda_runtime": 13}),
            ),
            with(
                base(),
                "accelerator",
                json!({"type": "nvidia_cuda", "cuda_runtime": "13.0"}),
            ),
            with(
                base(),
                "accelerator",
                json!({"type": "nvidia_cuda", "cuda_runtime": "013"}),
            ),
            with(
                base(),
                "accelerator",
                json!({"type": "nvidia_cuda", "cuda_runtime": "0"}),
            ),
            with(base(), "url", json!("not a url")),
        ];
        for case in cases {
            let both = json!([case.clone(), variant("cpu2", LINUX, "0.3.0")]);
            let value = registry(vec![plugin(
                "whisper",
                vec![version("0.3.0", serde_json::from_value(both).unwrap())],
            )]);
            let (plugins, warnings) = read(&value, Trust::Official);
            let names: Vec<_> = plugins[0].versions[0]
                .variants
                .iter()
                .map(|v| v.name.as_str())
                .collect();
            assert_eq!(names, ["cpu2"], "{case}");
            assert_eq!(codes(&warnings), [WarningCode::InvalidVariant], "{case}");
            assert_eq!(warnings[0].plugin_id.as_deref(), Some("whisper"));
            assert_eq!(warnings[0].version.as_deref(), Some("0.3.0"));
        }
    }

    #[test]
    fn a_cpu_level_and_a_cuda_runtime_are_read() {
        let mut cuda = variant("cuda13", LINUX, "0.3.0");
        cuda["requires"] = json!({"x86_64_level": "v3"});
        cuda["accelerator"] = json!({"type": "nvidia_cuda", "cuda_runtime": "13"});
        let (variant_read, warnings) = one_variant(cuda, Trust::Official);
        let usable = variant_read.unwrap().usable.unwrap();
        assert_eq!(usable.requires.x86_64_level, Some(X86Level::V3));
        assert_eq!(usable.accelerator.unwrap().cuda_runtime, Some(13));
        assert_eq!(warnings, vec![]);

        for (text, level) in [("v2", X86Level::V2), ("v4", X86Level::V4)] {
            let value = with(
                variant("cpu", LINUX, "0.3.0"),
                "requires",
                json!({ "x86_64_level": text }),
            );
            let read_level = one_variant(value, Trust::Official)
                .0
                .and_then(|v| v.usable)
                .and_then(|u| u.requires.x86_64_level);
            assert_eq!(read_level, Some(level), "{text}");
        }
        // Left out, both are None.
        let plain = one_variant(variant("cpu", LINUX, "0.3.0"), Trust::Official)
            .0
            .and_then(|v| v.usable)
            .unwrap();
        assert_eq!(plain.requires.x86_64_level, None);
    }

    #[test]
    fn null_optional_requirements_are_left_out() {
        let value = with(
            with(variant("cpu", LINUX, "0.3.0"), "accelerator", Value::Null),
            "requires",
            Value::Null,
        );
        let (variant, warnings) = one_variant(value, Trust::Official);
        let usable = variant.unwrap().usable.unwrap();
        assert_eq!(usable.accelerator, None);
        assert_eq!(usable.requires, Requirements::default());
        assert_eq!(warnings, vec![]);
    }

    #[test]
    fn an_invalid_version_value_skips_that_version_only() {
        let good = || version("0.2.0", vec![variant("cpu", LINUX, "0.2.0")]);
        let base = || version("0.3.0", vec![variant("cpu", LINUX, "0.3.0")]);
        let cases = [
            with(base(), "version", json!("v0.3.0")),
            with(base(), "version", json!("0.3")),
            with(base(), "version", json!("0.3.0-rc.1")),
            with(base(), "version", json!("0.3.0+build")),
            with(base(), "version", json!("01.3.0")),
            with(base(), "version", json!(format!("1.0.{}", "1".repeat(70)))),
            without(base(), "abi"),
            with(base(), "abi", json!({"major": 1})),
            with(base(), "abi", json!({"major": -1, "minor": 0})),
            with(base(), "variants", json!({})),
            json!("0.3.0"),
        ];
        for case in cases {
            let value = registry(vec![plugin("whisper", vec![case.clone(), good()])]);
            let (plugins, warnings) = read(&value, Trust::Official);
            let versions: Vec<_> = plugins[0].versions.iter().map(|v| &v.version).collect();
            assert_eq!(versions, ["0.2.0"], "{case}");
            assert_eq!(codes(&warnings), [WarningCode::InvalidVersion], "{case}");
        }
    }

    #[test]
    fn an_invalid_plugin_value_skips_that_plugin_only() {
        let good = || plugin("good", vec![]);
        let base = || plugin("whisper", vec![]);
        let cases = [
            with(base(), "id", json!("Whisper")),
            with(base(), "id", json!("..")),
            with(base(), "id", json!("a".repeat(65))),
            without(base(), "id"),
            with(base(), "runner_name", json!("Whisper___X")),
            with(base(), "runner_name", json!("Whisper Runner")),
            with(base(), "runner_name", json!("1Whisper")),
            with(base(), "versions", json!("0.3.0")),
            json!([]),
        ];
        for case in cases {
            let value = registry(vec![case.clone(), good()]);
            let (plugins, warnings) = read(&value, Trust::Official);
            let ids: Vec<_> = plugins.iter().map(|p| p.id.as_str()).collect();
            assert_eq!(ids, ["good"], "{case}");
            assert_eq!(codes(&warnings), [WarningCode::InvalidPlugin], "{case}");
        }
    }

    #[test]
    fn duplicates_after_the_first_valid_one_are_skipped() {
        let mut invalid_first = plugin("whisper", vec![]);
        invalid_first["runner_name"] = json!("bad name");
        let value = registry(vec![
            invalid_first,
            plugin(
                "whisper",
                vec![
                    version(
                        "0.3.0",
                        vec![
                            variant("cpu", LINUX, "0.3.0"),
                            variant("cpu", DARWIN, "0.3.0"),
                            with(variant("cpu", LINUX, "0.3.0"), "size", json!(5)),
                        ],
                    ),
                    version("0.3.0", vec![]),
                ],
            ),
            plugin("whisper", vec![]),
        ]);
        let (plugins, warnings) = read(&value, Trust::Official);
        assert_eq!(plugins.len(), 1);
        let versions = &plugins[0].versions;
        assert_eq!(versions.len(), 1);
        // The same name on another target is another variant.
        let variants = &versions[0].variants;
        assert_eq!(variants.len(), 2);
        assert_eq!(variants[0].usable.as_ref().unwrap().artifact.size, 1000);
        assert_eq!(
            codes(&warnings),
            [
                WarningCode::InvalidPlugin,
                WarningCode::DuplicateVariant,
                WarningCode::DuplicateVersion,
                WarningCode::DuplicatePlugin,
            ]
        );
        assert_eq!(warnings[1].variant.as_deref(), Some("cpu"));
    }

    #[test]
    fn a_registry_this_conductor_cannot_read_is_an_error() {
        assert_eq!(parse(b"{", Trust::Official), Err(ParseError::NotJson));
        for value in [
            json!({"schema_version": 2, "plugins": []}),
            json!({"schema_version": "1", "plugins": []}),
            json!({"schema_version": 1.0, "plugins": []}),
            json!({"plugins": []}),
            json!([]),
        ] {
            assert_eq!(
                parse(value.to_string().as_bytes(), Trust::Official),
                Err(ParseError::UnknownSchemaVersion),
                "{value}"
            );
        }
        assert_eq!(
            parse(br#"{"schema_version": 1}"#, Trust::Official),
            Err(ParseError::NoPlugins)
        );
    }

    #[test]
    fn warnings_stop_at_the_limit_with_one_saying_more_were_omitted() {
        let broken = |n: usize| -> Vec<Value> { vec![json!(1); n] };
        let with_plugins = |plugins: Vec<Value>| json!({"schema_version": 1, "plugins": plugins});

        let (_, at_limit) = read(&with_plugins(broken(MAX_WARNINGS)), Trust::Official);
        assert_eq!(at_limit.len(), MAX_WARNINGS);
        assert!(!codes(&at_limit).contains(&WarningCode::WarningsOmitted));

        let (_, one_over) = read(&with_plugins(broken(MAX_WARNINGS + 1)), Trust::Official);
        assert_eq!(one_over.len(), MAX_WARNINGS + 1);
        let omitted = one_over.last().unwrap();
        assert_eq!(omitted.code, WarningCode::WarningsOmitted);
        assert_eq!(
            (&omitted.plugin_id, &omitted.version, &omitted.variant),
            (&None, &None, &None)
        );

        // Reading goes on past the limit: only the warnings are dropped.
        let mut many = broken(100_000);
        many.push(plugin(
            "whisper",
            vec![version("0.3.0", vec![variant("cpu", LINUX, "0.3.0")])],
        ));
        let (plugins, far_over) = read(&with_plugins(many), Trust::Official);
        assert_eq!(far_over.len(), MAX_WARNINGS + 1);
        assert_eq!(plugins.len(), 1);
        assert_eq!(plugins[0].id, "whisper");
    }

    #[test]
    fn yanked_is_a_reason_and_anything_else_withdraws_with_a_warning() {
        let reason = |yanked: Option<Value>| {
            let mut v = version("0.3.0", vec![]);
            match yanked {
                Some(value) => v["yanked"] = value,
                None => {
                    v.as_object_mut().unwrap().remove("yanked");
                }
            }
            let (plugins, warnings) =
                read(&registry(vec![plugin("whisper", vec![v])]), Trust::Mirror);
            (plugins[0].versions[0].yanked.clone(), codes(&warnings))
        };
        assert_eq!(reason(None), (None, vec![]));
        assert_eq!(reason(Some(Value::Null)), (None, vec![]));
        assert_eq!(
            reason(Some(json!("broken build"))),
            (Some("broken build".to_string()), vec![])
        );
        assert_eq!(
            reason(Some(json!("あ".repeat(512)))),
            (Some("あ".repeat(512)), vec![])
        );
        for unreadable in [json!(true), json!(""), json!("x".repeat(513)), json!({})] {
            assert_eq!(
                reason(Some(unreadable.clone())),
                (
                    Some(UNREADABLE_YANKED_REASON.to_string()),
                    vec![WarningCode::UnreadableYanked]
                ),
                "{unreadable}"
            );
        }
    }

    #[test]
    fn a_description_or_license_too_long_is_emptied_with_a_warning_and_the_plugin_kept() {
        let texts = |description: String, license: String| {
            let mut whisper = plugin("whisper", vec![]);
            whisper["description"] = json!(description);
            whisper["license"] = json!(license);
            let (plugins, warnings) = read(&registry(vec![whisper]), Trust::Official);
            let whisper = &plugins[0];
            (
                whisper.description.clone().unwrap(),
                whisper.license.clone().unwrap(),
                warnings,
            )
        };
        // Multibyte characters: the limits count characters, not bytes.
        let at_limit = (
            "あ".repeat(MAX_DESCRIPTION_CHARS),
            "é".repeat(MAX_LICENSE_CHARS),
        );
        assert_eq!(
            texts(at_limit.0.clone(), at_limit.1.clone()),
            (at_limit.0, at_limit.1, vec![])
        );

        let (description, license, warnings) = texts(
            "あ".repeat(MAX_DESCRIPTION_CHARS + 1),
            "é".repeat(MAX_LICENSE_CHARS + 1),
        );
        assert_eq!((description.as_str(), license.as_str()), ("", ""));
        assert_eq!(
            codes(&warnings),
            [WarningCode::ValueTooLong, WarningCode::ValueTooLong]
        );
        assert!(warnings
            .iter()
            .all(|w| w.plugin_id.as_deref() == Some("whisper")));
        assert!(warnings[0].message.contains("description"), "{warnings:?}");
        assert!(warnings[1].message.contains("license"), "{warnings:?}");

        let (description, license, warnings) =
            texts("あ".repeat(MAX_DESCRIPTION_CHARS + 1), "MIT".to_string());
        assert_eq!((description.as_str(), license.as_str()), ("", "MIT"));
        assert_eq!(codes(&warnings), [WarningCode::ValueTooLong]);
    }

    /// A blocking task the runtime shut down before it ran is cancelled, not panicked.
    #[test]
    fn a_parse_cancelled_by_the_runtime_shutting_down_is_an_error() {
        let other = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let handle = other.handle().clone();
        other.shutdown_background();
        let cancelled = handle.spawn_blocking(|| ());
        let joined = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(cancelled);
        assert_eq!(unwind_or_cancelled(joined), Err(RegistryError::Cancelled));
        assert_eq!(unwind_or_cancelled(Ok(7)), Ok(7));
    }

    #[test]
    fn the_official_registry_enforces_the_repository_and_the_url_and_a_mirror_does_not() {
        let base = || variant("cpu", LINUX, "0.3.0");
        let asset = "whisper_runner-cpu-x86_64-unknown-linux-gnu.so.xz";
        let elsewhere = [
            with(
                base(),
                "url",
                json!(format!(
                    "{REPOSITORY}/releases/download/v0.3.0/../v0.2.0/{asset}"
                )),
            ),
            with(
                base(),
                "url",
                json!(format!("{REPOSITORY}/releases/download/v0.2.0/{asset}")),
            ),
            with(
                base(),
                "url",
                json!(format!(
                    "https://github.com/jobworkerp-rs/Whisper-Runner/releases/download/v0.3.0/{asset}"
                )),
            ),
            with(
                base(),
                "url",
                json!(format!("http://github.com/jobworkerp-rs/whisper-runner/releases/download/v0.3.0/{asset}")),
            ),
            with(
                base(),
                "url",
                json!("https://example.com/whisper_runner.so.xz"),
            ),
            with(base(), "asset", json!("other.so.xz")),
            with(base(), "asset", json!("whisper_runner.so")),
        ];
        for case in elsewhere {
            let (official, warnings) = one_variant(case.clone(), Trust::Official);
            assert_eq!(official, None, "{case}");
            assert_eq!(codes(&warnings), [WarningCode::InvalidVariant], "{case}");
            let (mirror, warnings) = one_variant(case.clone(), Trust::Mirror);
            assert!(mirror.unwrap().usable.is_some(), "{case}");
            assert_eq!(warnings, vec![], "{case}");
        }
        // A parser-equivalent spelling of the very URL is the same URL.
        let (variant, _) = one_variant(
            with(
                base(),
                "url",
                json!(format!(
                    "https://GitHub.com/jobworkerp-rs/whisper-runner/releases/download/v0.3.0/{asset}"
                )),
            ),
            Trust::Official,
        );
        assert!(variant.is_some());

        for repository in [
            "https://github.com/jobworkerp-rs/whisper-runner/",
            "https://github.com/jobworkerp-rs/whisper-runner.git",
            "https://github.com/someone/whisper-runner",
            "https://github.com/jobworkerp-rs/..",
            "http://github.com/jobworkerp-rs/whisper-runner",
        ] {
            let value = registry(vec![with(
                plugin("whisper", vec![]),
                "repository",
                json!(repository),
            )]);
            let (official, warnings) = read(&value, Trust::Official);
            assert!(official.is_empty(), "{repository}");
            assert_eq!(codes(&warnings), [WarningCode::InvalidPlugin]);
            let (mirror, _) = read(&value, Trust::Mirror);
            assert_eq!(mirror[0].repository.as_deref(), Some(repository));
        }
        let (mirror, _) = read(
            &registry(vec![without(plugin("whisper", vec![]), "repository")]),
            Trust::Mirror,
        );
        assert_eq!(mirror[0].repository, None);
    }

    fn registry_at(url: &str, ttl: Duration) -> Registry {
        let settings = PluginInstallSettings::new(url, true, 1, PathBuf::new()).unwrap();
        let fetcher = Arc::new(SafeFetcher::new(ClientLimits::default()).unwrap());
        Registry::with_ttl(&settings, fetcher, ttl)
    }

    fn served_registry() -> String {
        registry(vec![plugin(
            "whisper",
            vec![version("0.3.0", vec![variant("cpu", LINUX, "0.3.0")])],
        )])
        .to_string()
    }

    /// Makes the kept registry look read longer ago than any TTL of the tests.
    async fn age_the_cache(registry: &Registry) {
        let mut cache = registry.cache.lock().await;
        let (at, _) = cache.catalog.as_mut().unwrap();
        *at = Instant::now()
            .checked_sub(Duration::from_secs(120))
            .unwrap();
    }

    #[tokio::test]
    async fn the_registry_is_kept_until_it_expires_or_is_refreshed() {
        let server = serve(Reply::Bytes(served_registry().into())).await;
        let registry = registry_at(&server.url, Duration::from_secs(60));
        let catalog = registry.catalog(false).await.unwrap();
        assert_eq!(catalog.plugin("whisper").unwrap().versions.len(), 1);
        registry.catalog(false).await.unwrap();
        assert_eq!(server.hits.load(Ordering::SeqCst), 1);
        registry.catalog(true).await.unwrap();
        assert_eq!(server.hits.load(Ordering::SeqCst), 2);
        age_the_cache(&registry).await;
        registry.catalog(false).await.unwrap();
        assert_eq!(server.hits.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn concurrent_callers_share_one_read_even_when_refreshing() {
        let server = serve(Reply::Bytes(served_registry().into())).await;
        let registry = registry_at(&server.url, CACHE_TTL);
        let (a, b, c) = tokio::join!(
            registry.catalog(true),
            registry.catalog(true),
            registry.catalog(false)
        );
        assert_eq!(server.hits.load(Ordering::SeqCst), 1);
        let (a, b, c) = (a.unwrap(), b.unwrap(), c.unwrap());
        assert!(Arc::ptr_eq(&a, &b) && Arc::ptr_eq(&a, &c));
        // A caller that comes after the read reads again.
        registry.catalog(true).await.unwrap();
        assert_eq!(server.hits.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn a_failure_is_shared_with_the_callers_waiting_for_it_only() {
        let server = serve(Reply::Status(503)).await;
        let registry = registry_at(&server.url, CACHE_TTL);
        let (a, b) = tokio::join!(registry.catalog(false), registry.catalog(true));
        assert_eq!(server.hits.load(Ordering::SeqCst), 1);
        let expected =
            RegistryError::Fetch(FetchError::Status(reqwest::StatusCode::SERVICE_UNAVAILABLE));
        assert_eq!(a.unwrap_err(), expected);
        assert_eq!(b.unwrap_err(), expected);
        assert!(registry.catalog(false).await.is_err());
        assert_eq!(server.hits.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn a_registry_that_cannot_be_read_is_not_kept() {
        let server = serve(Reply::Bytes(b"{\"schema_version\": 9}".to_vec())).await;
        let registry = registry_at(&server.url, CACHE_TTL);
        for _ in 0..2 {
            assert_eq!(
                registry.catalog(false).await.unwrap_err(),
                RegistryError::Parse(ParseError::UnknownSchemaVersion)
            );
        }
        assert_eq!(server.hits.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn a_missing_registry_says_it_cannot_be_read_without_the_url_or_its_token() {
        let server = serve(Reply::Status(404)).await;
        let url = format!("{}?token=q-{SECRET}", server.url);
        let registry = registry_at(&url, CACHE_TTL);
        let error = registry.catalog(false).await.unwrap_err();
        assert!(matches!(error, RegistryError::Fetch(FetchError::Status(_))));
        let text = format!("{error} {error:?} {registry:?}");
        assert!(
            text.starts_with("cannot read the plugin registry: 404"),
            "{text}"
        );
        assert_hides_url(&text);
        assert_eq!(server.hits.load(Ordering::SeqCst), 1);
        assert!(registry.catalog(false).await.is_err());
        assert_eq!(server.hits.load(Ordering::SeqCst), 2);

        let closed = registry_at(
            &format!(
                "http://127.0.0.1:{}/index.json?token=q-{SECRET}",
                closed_port().await
            ),
            CACHE_TTL,
        );
        let error = closed.catalog(false).await.unwrap_err().to_string();
        assert!(
            error.starts_with("cannot read the plugin registry"),
            "{error}"
        );
        assert_hides_url(&error);
    }

    #[tokio::test]
    async fn warnings_from_a_mirror_with_a_token_carry_no_url() {
        let mut bad = variant("cpu", LINUX, "0.3.0");
        bad["sha256"] = json!("no");
        let body = registry(vec![plugin("whisper", vec![version("0.3.0", vec![bad])])]).to_string();
        let server = serve(Reply::Bytes(body.into())).await;
        let registry = registry_at(&format!("{}?token=q-{SECRET}", server.url), CACHE_TTL);
        let catalog = registry.catalog(false).await.unwrap();
        assert_eq!(codes(&catalog.warnings), [WarningCode::InvalidVariant]);
        assert_hides_url(&format!("{:?}", catalog.warnings));
    }
}
