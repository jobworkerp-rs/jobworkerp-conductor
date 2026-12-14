//! How plugins are installed: the registry to read and how far it is trusted, and the limits on
//! what conductor fetches.

use super::model::Trust;
use anyhow::bail;
use regex::Regex;
use std::path::PathBuf;
use std::sync::LazyLock;
use url::Url;

pub const OFFICIAL_REGISTRY_URL: &str =
    "https://raw.githubusercontent.com/jobworkerp-rs/jobworkerp-plugin-registry/main/registry/v1/index.json";

/// jobworkerp's own default limit for an installed plugin.
pub const DEFAULT_MAX_BYTES: u64 = 1024 * 1024 * 1024;

/// The setting of [`PluginInstallSettings::max_bytes`], named where a limit is reported so that
/// an admin knows what to change.
pub(crate) const MAX_BYTES_ENV: &str = "CONDUCTOR_PLUGIN_MAX_BYTES";
pub(crate) const REGISTRY_URL_ENV: &str = "CONDUCTOR_PLUGIN_REGISTRY_URL";
/// The exception to fetching from public addresses only, MCP included: the URLs come from the
/// configured registry, not from the caller.
pub(crate) const ALLOW_PRIVATE_ENV: &str = "CONDUCTOR_PLUGIN_FETCH_ALLOW_PRIVATE";

static OFFICIAL_URL: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"^https://raw\.githubusercontent\.com/jobworkerp-rs/jobworkerp-plugin-registry/[^/?#]+/registry/v1/index\.json$",
    )
    .unwrap()
});

/// Official only for the exact form of the official URL, whatever the ref (a branch, a tag or
/// a commit). Anything else, such as the official URL with a port or a query, is a mirror.
fn trust_of(text: &str, url: &Url) -> Trust {
    // A URL the parser rewrites (`..`, a backslash, an upper-case host, a default port) is not
    // the exact form, whatever it ends up pointing at.
    if url.as_str() == text && OFFICIAL_URL.is_match(text) {
        Trust::Official
    } else {
        Trust::Mirror
    }
}

/// The registry URL and how far it is trusted. Errors do not repeat the URL.
fn check_registry_url(text: &str) -> anyhow::Result<(Url, Trust)> {
    let Ok(url) = Url::parse(text) else {
        bail!("the plugin registry URL is not a valid URL");
    };
    // Userinfo would be sent with every fetch and shown wherever the URL is; a fragment is
    // never sent, so it can only be a mistake.
    if !url.username().is_empty() || url.password().is_some() {
        bail!("the plugin registry URL must not carry a user name or password");
    }
    if url.fragment().is_some() {
        bail!("the plugin registry URL must not carry a fragment");
    }
    let trust = trust_of(text, &url);
    Ok((url, trust))
}

/// How plugins are installed. Built by the caller: tests pass values instead of reading the
/// environment, which parallel tests would share.
#[derive(Clone)]
pub struct PluginInstallSettings {
    registry_url: Url,
    trust: Trust,
    /// Allows http and addresses that are not public, for mirrors and tests.
    pub allow_private: bool,
    /// The largest plugin, compressed or not, conductor fetches.
    pub max_bytes: u64,
    /// Where fetched files are kept until they are sent.
    pub work_dir: PathBuf,
}

impl std::fmt::Debug for PluginInstallSettings {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The URL of a mirror may hold a token.
        f.debug_struct("PluginInstallSettings")
            .field("trust", &self.trust)
            .field("allow_private", &self.allow_private)
            .field("max_bytes", &self.max_bytes)
            .field("work_dir", &self.work_dir)
            .finish_non_exhaustive()
    }
}

impl PluginInstallSettings {
    pub fn new(
        registry_url: &str,
        allow_private: bool,
        max_bytes: u64,
        work_dir: PathBuf,
    ) -> anyhow::Result<Self> {
        let (registry_url, trust) = check_registry_url(registry_url)?;
        if max_bytes == 0 {
            bail!("the largest plugin size must be at least 1 byte");
        }
        Ok(Self {
            registry_url,
            trust,
            allow_private,
            max_bytes,
            work_dir,
        })
    }

    /// Read at start-up, so a bad setting stops the conductor instead of failing each install.
    pub fn from_env() -> anyhow::Result<Self> {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    /// Blank values count as unset; an invalid one is an error naming its setting.
    fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> anyhow::Result<Self> {
        use anyhow::Context;
        let var = |name: &str| lookup(name).filter(|v| !v.trim().is_empty());
        let allow_private = match var(ALLOW_PRIVATE_ENV) {
            None => false,
            Some(v) => match v.trim().to_ascii_lowercase().as_str() {
                "true" | "1" => true,
                "false" | "0" => false,
                _ => bail!("{ALLOW_PRIVATE_ENV} must be true or false, got '{v}'"),
            },
        };
        let max_bytes = match var(MAX_BYTES_ENV) {
            None => DEFAULT_MAX_BYTES,
            Some(v) => v
                .trim()
                .parse::<u64>()
                .ok()
                .filter(|bytes| *bytes > 0)
                .with_context(|| {
                    format!("{MAX_BYTES_ENV} must be a positive number of bytes, got '{v}'")
                })?,
        };
        let work_dir = var(super::work_dir::WORK_DIR_ENV)
            .map(PathBuf::from)
            .unwrap_or_else(Self::default_work_dir);
        // The URL itself is never shown: a mirror's may hold a token.
        Self::new(
            var(REGISTRY_URL_ENV)
                .as_deref()
                .unwrap_or(OFFICIAL_REGISTRY_URL),
            allow_private,
            max_bytes,
            work_dir,
        )
        .with_context(|| format!("invalid {REGISTRY_URL_ENV}"))
    }

    pub fn default_work_dir() -> PathBuf {
        super::work_dir::default_root()
    }

    pub fn registry_url(&self) -> &Url {
        &self.registry_url
    }

    pub fn trust(&self) -> Trust {
        self.trust
    }
}

impl Default for PluginInstallSettings {
    fn default() -> Self {
        Self::new(
            OFFICIAL_REGISTRY_URL,
            false,
            DEFAULT_MAX_BYTES,
            Self::default_work_dir(),
        )
        .expect("the official registry URL is valid")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::safe_fetch::test_server::{assert_hides_url, SECRET};

    #[test]
    fn the_official_form_of_the_url_is_official_at_any_ref_and_anything_else_a_mirror() {
        let trust = |text: &str| {
            PluginInstallSettings::new(text, false, 1, PathBuf::new()).map(|s| s.trust())
        };
        let official = |r: &str| {
            format!("https://raw.githubusercontent.com/jobworkerp-rs/jobworkerp-plugin-registry/{r}/registry/v1/index.json")
        };
        for r in ["main", "v1.0.0", "3f5e9c1d2b4a6f8e0c1d2b3a4f5e6d7c8b9a0f1e"] {
            assert_eq!(trust(&official(r)).unwrap(), Trust::Official, "{r}");
        }
        assert_eq!(PluginInstallSettings::default().trust(), Trust::Official);
        for mirror in [
            official("main").replace(".com/", ".com:443/"),
            official("main").replace(".com/", ".com:8443/"),
            official("main") + "?token=x",
            official("a/b"),
            official(".."),
            official("main").replace("raw.", "RAW."),
            official("main").replace("https", "http"),
            official("main").replace("jobworkerp-plugin-registry", "other-registry"),
            "http://127.0.0.1:8080/index.json?sig=abc".to_string(),
        ] {
            assert_eq!(trust(&mirror).unwrap(), Trust::Mirror, "{mirror}");
        }
        for refused in [
            official("main").replace("https://", "https://user@"),
            official("main").replace("https://", "https://user:pw@"),
            official("main") + "#frag",
            format!("http://u:{SECRET}@127.0.0.1/index.json"),
            format!("not a url {SECRET}"),
        ] {
            assert_hides_url(&trust(&refused).unwrap_err().to_string());
        }
        assert!(PluginInstallSettings::new(&official("main"), false, 0, PathBuf::new()).is_err());
    }

    /// Another user's directory of the same name in a shared temporary directory would be
    /// refused, so each user has a name of their own.
    #[cfg(unix)]
    #[test]
    fn the_default_work_directory_is_named_for_the_user() {
        use std::os::unix::fs::MetadataExt;
        let probe = tempfile::NamedTempFile::new().unwrap();
        let uid = probe.as_file().metadata().unwrap().uid();
        let dir = PluginInstallSettings::default_work_dir();
        assert_eq!(dir.parent(), Some(std::env::temp_dir().as_path()));
        assert_eq!(
            dir.file_name().and_then(|n| n.to_str()),
            Some(format!("jobworkerp-conductor-plugins-{uid}").as_str())
        );
    }

    fn from_vars(vars: &[(&str, &str)]) -> anyhow::Result<PluginInstallSettings> {
        let vars: std::collections::HashMap<String, String> = vars
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        PluginInstallSettings::from_lookup(|name| vars.get(name).cloned())
    }

    #[test]
    fn unset_or_blank_settings_take_the_defaults() {
        for vars in [
            vec![],
            vec![
                (REGISTRY_URL_ENV, " "),
                (MAX_BYTES_ENV, ""),
                (ALLOW_PRIVATE_ENV, ""),
            ],
        ] {
            let settings = from_vars(&vars).unwrap();
            assert_eq!(settings.registry_url().as_str(), OFFICIAL_REGISTRY_URL);
            assert_eq!(settings.trust(), Trust::Official);
            assert!(!settings.allow_private);
            assert_eq!(settings.max_bytes, DEFAULT_MAX_BYTES);
            assert_eq!(settings.work_dir, PluginInstallSettings::default_work_dir());
        }
    }

    #[test]
    fn the_settings_are_read_from_their_variables() {
        let settings = from_vars(&[
            (REGISTRY_URL_ENV, "http://127.0.0.1:8080/index.json?sig=abc"),
            (ALLOW_PRIVATE_ENV, "TRUE"),
            (MAX_BYTES_ENV, "2048"),
            (
                super::super::work_dir::WORK_DIR_ENV,
                "/var/lib/conductor/plugins",
            ),
        ])
        .unwrap();
        assert_eq!(settings.trust(), Trust::Mirror);
        assert!(settings.allow_private);
        assert_eq!(settings.max_bytes, 2048);
        assert_eq!(
            settings.work_dir,
            PathBuf::from("/var/lib/conductor/plugins")
        );
        assert!(
            !from_vars(&[(ALLOW_PRIVATE_ENV, "0")])
                .unwrap()
                .allow_private
        );
    }

    #[test]
    fn a_bad_setting_is_refused_by_name_without_showing_the_url() {
        for (vars, name) in [
            (vec![(ALLOW_PRIVATE_ENV, "yes")], ALLOW_PRIVATE_ENV),
            (vec![(MAX_BYTES_ENV, "0")], MAX_BYTES_ENV),
            (vec![(MAX_BYTES_ENV, "1GiB")], MAX_BYTES_ENV),
            (vec![(MAX_BYTES_ENV, "-1")], MAX_BYTES_ENV),
        ] {
            let error = format!("{:#}", from_vars(&vars).unwrap_err());
            assert!(error.contains(name), "{error}");
        }
        let url = format!("http://u:{SECRET}@127.0.0.1/index.json");
        let error = format!("{:#}", from_vars(&[(REGISTRY_URL_ENV, &url)]).unwrap_err());
        assert!(error.contains(REGISTRY_URL_ENV), "{error}");
        assert_hides_url(&error);
    }

    #[test]
    fn the_settings_do_not_show_the_url() {
        let settings = PluginInstallSettings::new(
            &format!("http://127.0.0.1:8080/index.json?token={SECRET}"),
            true,
            1,
            PathBuf::from("/tmp/x"),
        )
        .unwrap();
        let shown = format!("{settings:?}");
        assert_hides_url(&shown);
        assert!(shown.contains("Mirror"), "{shown}");
    }
}
