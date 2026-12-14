//! Fetching the workflow definitions a readiness check reads. conductor fetches any URL an admin
//! API caller names, so every fetch is bounded and the fetched text never goes back to the caller.
//! A caller that is not trusted with the network conductor sits in gets a fetcher that reaches
//! public addresses only.

use crate::app::safe_fetch::{ClientLimits, FetchError, RequestLimits, SafeFetcher};
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// The largest workflow definition the check reads, whether fetched or sent in the request.
pub(crate) const MAX_DEFINITION_BYTES: usize = 1024 * 1024;

const NOT_HTTP: &str = "only http and https URLs are fetched";

#[derive(Debug, Clone, Copy)]
pub(crate) struct FetchLimits {
    pub timeout: Duration,
    pub max_bytes: usize,
    /// Editing a setting checks it again and again; a definition is fetched once in this time.
    pub cache_ttl: Duration,
    pub cache_entries: usize,
}

impl Default for FetchLimits {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(10),
            max_bytes: MAX_DEFINITION_BYTES,
            cache_ttl: Duration::from_secs(30),
            cache_entries: 64,
        }
    }
}

/// jobworkerp reads any other workflow URL as a file on its own host, which conductor cannot see.
pub(crate) fn is_remote(url: &str) -> bool {
    let lower = url.trim().to_ascii_lowercase();
    lower.starts_with("http://") || lower.starts_with("https://")
}

type Fetched = Result<String, String>;

pub(crate) struct DefinitionFetcher {
    fetcher: SafeFetcher,
    limits: FetchLimits,
    cache: Mutex<HashMap<String, (Instant, Fetched)>>,
}

impl std::fmt::Debug for DefinitionFetcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DefinitionFetcher")
            .field("limits", &self.limits)
            .finish()
    }
}

impl DefinitionFetcher {
    pub(crate) fn new(limits: FetchLimits) -> anyhow::Result<Self> {
        Ok(Self::with_fetcher(
            SafeFetcher::new(ClientLimits::default())?,
            limits,
        ))
    }

    pub(crate) fn public_only(limits: FetchLimits) -> anyhow::Result<Self> {
        Ok(Self::with_fetcher(
            SafeFetcher::public_only(ClientLimits::default())?,
            limits,
        ))
    }

    fn with_fetcher(fetcher: SafeFetcher, limits: FetchLimits) -> Self {
        Self {
            fetcher,
            limits,
            cache: Mutex::new(HashMap::new()),
        }
    }

    /// The definition text, or why it could not be fetched (without any of the fetched body).
    pub(crate) async fn fetch(&self, url: &str) -> Fetched {
        if let Some(cached) = self.cached(url) {
            return cached;
        }
        let fetched = self.fetch_uncached(url).await;
        self.store(url, fetched.clone());
        fetched
    }

    fn cached(&self, url: &str) -> Option<Fetched> {
        let cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        cache
            .get(url)
            .filter(|(at, _)| at.elapsed() < self.limits.cache_ttl)
            .map(|(_, fetched)| fetched.clone())
    }

    fn store(&self, url: &str, fetched: Fetched) {
        let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
        let ttl = self.limits.cache_ttl;
        cache.retain(|_, (at, _)| at.elapsed() < ttl);
        if cache.len() >= self.limits.cache_entries {
            if let Some(oldest) = cache
                .iter()
                .min_by_key(|(_, (at, _))| *at)
                .map(|(key, _)| key.clone())
            {
                cache.remove(&oldest);
            }
        }
        cache.insert(url.to_string(), (Instant::now(), fetched));
    }

    async fn fetch_uncached(&self, url: &str) -> Fetched {
        if !is_remote(url) {
            return Err(NOT_HTTP.to_string());
        }
        let limits = RequestLimits {
            timeout: self.limits.timeout,
            max_bytes: self.limits.max_bytes as u64,
        };
        self.fetcher
            .fetch_text(url, limits)
            .await
            .map_err(definition_error)
    }
}

/// The wording the readiness check has always given, which callers and tests match on.
fn definition_error(error: FetchError) -> String {
    match error {
        FetchError::InvalidUrl => "the definition URL is not valid".to_string(),
        FetchError::SchemeNotAllowed => NOT_HTTP.to_string(),
        other @ FetchError::NotAllowed => other.to_string(),
        FetchError::Send(reason) => format!("cannot fetch the definition: {reason}"),
        FetchError::Status(status) => format!("fetching the definition answered {status}"),
        FetchError::Read(reason) => format!("cannot read the definition: {reason}"),
        FetchError::TooLarge(max) => format!("the definition is larger than {max} bytes"),
        FetchError::NotText => "the definition is not UTF-8 text".to_string(),
        other @ (FetchError::SizeMismatch { .. } | FetchError::Io(_)) => {
            format!("cannot fetch the definition: {other}")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::safe_fetch::test_server::{
        assert_hides_url, closed_port, serve, Reply, SECRET,
    };
    use std::sync::atomic::Ordering;

    fn fetcher(limits: FetchLimits) -> DefinitionFetcher {
        DefinitionFetcher::new(limits).unwrap()
    }

    #[tokio::test]
    async fn fetches_the_definition_and_reuses_it_for_a_while() {
        let server = serve(Reply::Bytes(b"do: []".to_vec())).await;
        let fetcher = fetcher(FetchLimits::default());
        assert_eq!(fetcher.fetch(&server.url).await, Ok("do: []".to_string()));
        assert_eq!(fetcher.fetch(&server.url).await, Ok("do: []".to_string()));
        assert_eq!(server.hits.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_body_over_the_limit_is_refused_without_its_content() {
        let server = serve(Reply::Unsized(2 * 1024 * 1024)).await;
        let error = fetcher(FetchLimits::default())
            .fetch(&server.url)
            .await
            .unwrap_err();
        assert!(error.contains("larger than"), "{error}");
        assert!(!error.contains("aaaa"), "{error}");
    }

    #[tokio::test]
    async fn a_silent_server_is_given_up_on() {
        let server = serve(Reply::Silent).await;
        let started = Instant::now();
        let limits = FetchLimits {
            timeout: Duration::from_millis(300),
            ..Default::default()
        };
        assert!(fetcher(limits).fetch(&server.url).await.is_err());
        assert!(started.elapsed() < Duration::from_secs(5));
    }

    #[tokio::test]
    async fn a_failure_does_not_repeat_the_url() {
        let port = closed_port().await;
        let url = format!("http://user:pw-{SECRET}@127.0.0.1:{port}/wf.yaml?token=q-{SECRET}");
        let error = fetcher(FetchLimits::default())
            .fetch(&url)
            .await
            .unwrap_err();
        assert!(error.starts_with("cannot fetch the definition"), "{error}");
        assert_hides_url(&error);
        assert!(error.to_lowercase().contains("connect error"), "{error}");
    }

    #[tokio::test]
    async fn redirects_are_bounded() {
        let server = serve(Reply::RedirectToSelf).await;
        assert!(fetcher(FetchLimits::default())
            .fetch(&server.url)
            .await
            .is_err());
        assert_eq!(server.hits.load(Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn an_error_status_and_a_file_path_are_not_definitions() {
        let server = serve(Reply::Status(404)).await;
        let fetcher = fetcher(FetchLimits::default());
        assert!(fetcher
            .fetch(&server.url)
            .await
            .unwrap_err()
            .contains("404"));
        assert!(fetcher.fetch("/etc/workflow.yaml").await.is_err());
        assert!(!is_remote("file:///tmp/a.yaml"));
        assert!(!is_remote("workflows/a.yaml"));
        assert!(is_remote(" HTTPS://example.com/a.yaml"));
    }

    #[tokio::test]
    async fn the_cache_keeps_a_bounded_number_of_entries() {
        let fetcher = fetcher(FetchLimits {
            cache_entries: 2,
            ..Default::default()
        });
        for path in ["a", "b", "c"] {
            fetcher.store(path, Ok(path.to_string()));
            // Entries are evicted by age; keep the stored times apart.
            std::thread::sleep(Duration::from_millis(2));
        }
        let cache = fetcher.cache.lock().unwrap();
        assert_eq!(cache.len(), 2);
        assert!(!cache.contains_key("a"));
    }

    #[tokio::test]
    async fn a_public_only_fetcher_does_not_connect_to_a_private_address() {
        let server = serve(Reply::Bytes(b"do: []".to_vec())).await;
        let fetcher = DefinitionFetcher::public_only(FetchLimits::default()).unwrap();
        let by_name = server.url.replace("127.0.0.1", "localhost");
        for url in [&server.url, &by_name] {
            let error = fetcher.fetch(url).await.unwrap_err();
            let refused = FetchError::NotAllowed.to_string();
            assert!(error.contains(&refused), "{url}: {error}");
        }
        assert_eq!(server.hits.load(Ordering::SeqCst), 0);
    }
}
