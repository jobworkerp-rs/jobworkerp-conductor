//! Settings of the MCP server, read from the environment. The variable names
//! follow the MCP HTTP server of jobworkerp-rs so that one habit covers both.

use anyhow::{anyhow, bail, Context, Result};
use std::net::SocketAddr;

const ADDR_ENV: &str = "MCP_ADDR";
const AUTH_ENABLED_ENV: &str = "MCP_AUTH_ENABLED";
const AUTH_TOKENS_ENV: &str = "MCP_AUTH_TOKENS";
const AUTH_TOKEN_FILE_ENV: &str = "MCP_AUTH_TOKEN_FILE";
const ALLOWED_HOSTS_ENV: &str = "MCP_ALLOWED_HOSTS";

/// Which `Host` header values the server accepts (DNS rebinding protection).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AllowedHosts {
    /// Loopback names only.
    Loopback,
    /// Any host; the check is off.
    Any,
    /// Exactly these, each optionally with a port.
    List(Vec<String>),
}

impl AllowedHosts {
    /// Unset or blank means loopback only, `*` any host, otherwise a
    /// comma-separated list.
    fn parse(value: Option<&str>) -> Self {
        let value = value.map(str::trim).unwrap_or_default();
        if value == "*" {
            return Self::Any;
        }
        let hosts = split_list(value);
        if hosts.is_empty() {
            Self::Loopback
        } else {
            Self::List(hosts)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpConfig {
    pub(crate) addr: SocketAddr,
    /// Bearer tokens that may connect; None leaves the endpoint open.
    pub(crate) auth_tokens: Option<Vec<String>>,
    pub(crate) allowed_hosts: AllowedHosts,
}

fn split_list(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(str::trim)
        .filter(|item| !item.is_empty())
        .map(str::to_string)
        .collect()
}

fn non_blank(value: Option<String>) -> Option<String> {
    value.filter(|v| !v.trim().is_empty())
}

/// The tokens to accept, or None when authentication is off. Enabling it
/// without any token, or giving tokens without enabling it, is an error
/// rather than an open endpoint.
fn resolve_auth_tokens(
    enabled: Option<&str>,
    tokens: Option<&str>,
    token_file: Option<&str>,
) -> Result<Option<Vec<String>>> {
    let enabled = match enabled.map(str::trim) {
        // Tokens given without the flag most likely mean authentication was
        // wanted; starting open would expose every host silently.
        None if tokens.is_some() || token_file.is_some() => bail!(
            "{AUTH_TOKENS_ENV} or {AUTH_TOKEN_FILE_ENV} is set without \
             {AUTH_ENABLED_ENV}=true; set it to true to require the token, \
             or to false to accept connections without one"
        ),
        None => false,
        Some(value) => value
            .parse::<bool>()
            .map_err(|_| anyhow!("{AUTH_ENABLED_ENV} must be true or false, got '{value}'"))?,
    };
    if !enabled {
        return Ok(None);
    }
    // The file wins, so a token kept out of the environment is not silently
    // replaced by one left in it.
    let tokens = match token_file {
        Some(path) => {
            let content = std::fs::read_to_string(path)
                .with_context(|| format!("cannot read {AUTH_TOKEN_FILE_ENV} '{path}'"))?;
            split_list(&content.replace('\n', ","))
        }
        None => split_list(tokens.unwrap_or_default()),
    };
    if tokens.is_empty() {
        bail!(
            "{AUTH_ENABLED_ENV}=true needs a token in {AUTH_TOKEN_FILE_ENV} or {AUTH_TOKENS_ENV}"
        );
    }
    Ok(Some(tokens))
}

impl McpConfig {
    /// None when `MCP_ADDR` is unset: the MCP server is opt-in.
    pub fn from_env() -> Result<Option<Self>> {
        let var = |name: &str| non_blank(std::env::var(name).ok());
        Self::resolve(
            var(ADDR_ENV).as_deref(),
            var(AUTH_ENABLED_ENV).as_deref(),
            var(AUTH_TOKENS_ENV).as_deref(),
            var(AUTH_TOKEN_FILE_ENV).as_deref(),
            var(ALLOWED_HOSTS_ENV).as_deref(),
        )
    }

    fn resolve(
        addr: Option<&str>,
        auth_enabled: Option<&str>,
        auth_tokens: Option<&str>,
        auth_token_file: Option<&str>,
        allowed_hosts: Option<&str>,
    ) -> Result<Option<Self>> {
        let Some(addr) = addr else {
            return Ok(None);
        };
        let addr = addr
            .trim()
            .parse()
            .map_err(|e| anyhow!("{ADDR_ENV} must be an address like 127.0.0.1:8000: {e}"))?;
        Ok(Some(Self {
            addr,
            auth_tokens: resolve_auth_tokens(auth_enabled, auth_tokens, auth_token_file)?,
            allowed_hosts: AllowedHosts::parse(allowed_hosts),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn the_server_is_off_without_an_address() {
        let config = McpConfig::resolve(None, Some("true"), Some("t"), None, Some("*")).unwrap();
        assert_eq!(config, None);
    }

    #[test]
    fn an_address_alone_gives_an_open_loopback_only_server() {
        let config = McpConfig::resolve(Some(" 127.0.0.1:8000 "), None, None, None, None)
            .unwrap()
            .unwrap();
        assert_eq!(config.addr, "127.0.0.1:8000".parse().unwrap());
        assert_eq!(config.auth_tokens, None);
        assert_eq!(config.allowed_hosts, AllowedHosts::Loopback);
    }

    #[test]
    fn a_malformed_address_is_an_error() {
        let error = McpConfig::resolve(Some("localhost"), None, None, None, None).unwrap_err();
        assert!(error.to_string().contains("MCP_ADDR"), "{error}");
    }

    #[test]
    fn allowed_hosts_are_parsed() {
        assert_eq!(AllowedHosts::parse(None), AllowedHosts::Loopback);
        assert_eq!(AllowedHosts::parse(Some("  ")), AllowedHosts::Loopback);
        assert_eq!(AllowedHosts::parse(Some(", ,")), AllowedHosts::Loopback);
        assert_eq!(AllowedHosts::parse(Some(" * ")), AllowedHosts::Any);
        assert_eq!(
            AllowedHosts::parse(Some("conductor.lan, 192.168.1.10:8000 ,")),
            AllowedHosts::List(vec![
                "conductor.lan".to_string(),
                "192.168.1.10:8000".to_string()
            ])
        );
    }

    #[test]
    fn tokens_are_ignored_while_authentication_is_turned_off() {
        assert_eq!(resolve_auth_tokens(None, None, None).unwrap(), None);
        assert_eq!(
            resolve_auth_tokens(Some("false"), Some("t"), None).unwrap(),
            None
        );
    }

    #[test]
    fn tokens_without_the_enabled_flag_are_an_error() {
        for (tokens, file) in [(Some("t"), None), (None, Some("/any/file"))] {
            let error = resolve_auth_tokens(None, tokens, file).unwrap_err();
            assert!(
                error.to_string().contains("MCP_AUTH_ENABLED=true"),
                "{error}"
            );
        }
    }

    #[test]
    fn enabled_authentication_takes_the_listed_tokens() {
        assert_eq!(
            resolve_auth_tokens(Some("true"), Some("a, b,"), None).unwrap(),
            Some(vec!["a".to_string(), "b".to_string()])
        );
    }

    #[test]
    fn the_token_file_takes_precedence_and_is_kept() {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        writeln!(file, "from-file").unwrap();
        let path = file.path().to_str().unwrap();
        assert_eq!(
            resolve_auth_tokens(Some("true"), Some("from-env"), Some(path)).unwrap(),
            Some(vec!["from-file".to_string()])
        );
        assert!(file.path().exists(), "a restart must find the file again");
    }

    #[test]
    fn enabled_authentication_without_a_token_is_an_error() {
        for (tokens, file) in [(None, None), (Some(" , "), None)] {
            let error = resolve_auth_tokens(Some("true"), tokens, file).unwrap_err();
            assert!(error.to_string().contains("needs a token"), "{error}");
        }
        let empty = tempfile::NamedTempFile::new().unwrap();
        let path = empty.path().to_str().unwrap();
        assert!(resolve_auth_tokens(Some("true"), Some("t"), Some(path)).is_err());
        assert!(resolve_auth_tokens(Some("true"), None, Some("/no/such/file")).is_err());
    }

    #[test]
    fn a_malformed_enabled_flag_is_an_error() {
        let error = resolve_auth_tokens(Some("yes"), Some("t"), None).unwrap_err();
        assert!(error.to_string().contains("MCP_AUTH_ENABLED"), "{error}");
    }
}
