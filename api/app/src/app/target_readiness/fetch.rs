//! Fetching the workflow definitions a readiness check reads. conductor fetches any URL an admin
//! API caller names, so every fetch is bounded and the fetched text never goes back to the caller.

use futures::StreamExt;
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// The largest workflow definition the check reads, whether fetched or sent in the request.
pub const MAX_DEFINITION_BYTES: usize = 1024 * 1024;

#[derive(Debug, Clone, Copy)]
pub(crate) struct FetchLimits {
    pub timeout: Duration,
    pub max_bytes: usize,
    pub max_redirects: usize,
    /// Editing a setting checks it again and again; a definition is fetched once in this time.
    pub cache_ttl: Duration,
    pub cache_entries: usize,
}

impl Default for FetchLimits {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(10),
            max_bytes: MAX_DEFINITION_BYTES,
            max_redirects: 3,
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
    client: reqwest::Client,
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
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::limited(limits.max_redirects))
            .timeout(limits.timeout)
            .build()?;
        Ok(Self {
            client,
            limits,
            cache: Mutex::new(HashMap::new()),
        })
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
            return Err("only http and https URLs are fetched".to_string());
        }
        let response = self
            .client
            .get(url)
            .send()
            .await
            .map_err(|e| format!("cannot fetch the definition: {}", describe(e)))?;
        let status = response.status();
        if !status.is_success() {
            return Err(format!("fetching the definition answered {status}"));
        }
        // Content-Length may be absent or wrong; the bytes are counted as they arrive.
        let mut body = Vec::new();
        let mut stream = response.bytes_stream();
        while let Some(chunk) = stream.next().await {
            let chunk =
                chunk.map_err(|e| format!("cannot read the definition: {}", describe(e)))?;
            if body.len() + chunk.len() > self.limits.max_bytes {
                return Err(format!(
                    "the definition is larger than {} bytes",
                    self.limits.max_bytes
                ));
            }
            body.extend_from_slice(&chunk);
        }
        String::from_utf8(body).map_err(|_| "the definition is not UTF-8 text".to_string())
    }
}

/// The reason without the URL: its userinfo or query may hold a token, and the reason is
/// returned to the caller. The causes are kept because reqwest's own message rarely says why.
fn describe(error: reqwest::Error) -> String {
    format!("{:#}", anyhow::Error::new(error.without_url()))
}

#[cfg(test)]
pub(crate) mod test_server {
    //! A real HTTP server on a local port, answering each request with a canned response.

    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    pub(crate) enum Reply {
        Ok(String),
        /// A body sent without Content-Length, in pieces, to exceed a size limit.
        Unsized(usize),
        RedirectToSelf,
        Status(u16),
        Silent,
    }

    pub(crate) struct TestServer {
        pub url: String,
        pub hits: Arc<AtomicUsize>,
    }

    pub(crate) async fn serve(reply: Reply) -> TestServer {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/wf.yaml", listener.local_addr().unwrap());
        let hits = Arc::new(AtomicUsize::new(0));
        let counter = hits.clone();
        let reply = Arc::new(reply);
        let self_url = url.clone();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                counter.fetch_add(1, Ordering::SeqCst);
                let reply = reply.clone();
                let self_url = self_url.clone();
                tokio::spawn(async move {
                    let mut request = [0u8; 4096];
                    let _ = socket.read(&mut request).await;
                    let head = match reply.as_ref() {
                        Reply::Ok(body) => format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        ),
                        Reply::Unsized(_) => {
                            "HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n".to_string()
                        }
                        Reply::RedirectToSelf => format!(
                            "HTTP/1.1 302 Found\r\nLocation: {self_url}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        ),
                        Reply::Status(code) => format!(
                            "HTTP/1.1 {code} X\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        ),
                        Reply::Silent => {
                            tokio::time::sleep(std::time::Duration::from_secs(30)).await;
                            return;
                        }
                    };
                    let _ = socket.write_all(head.as_bytes()).await;
                    if let Reply::Unsized(size) = reply.as_ref() {
                        let piece = vec![b'a'; 64 * 1024];
                        let mut sent = 0;
                        while sent < *size {
                            if socket.write_all(&piece).await.is_err() {
                                return;
                            }
                            sent += piece.len();
                        }
                    }
                    let _ = socket.shutdown().await;
                });
            }
        });
        TestServer { url, hits }
    }
}

#[cfg(test)]
mod tests {
    use super::test_server::{serve, Reply};
    use super::*;
    use std::sync::atomic::Ordering;

    fn fetcher(limits: FetchLimits) -> DefinitionFetcher {
        DefinitionFetcher::new(limits).unwrap()
    }

    #[tokio::test]
    async fn fetches_the_definition_and_reuses_it_for_a_while() {
        let server = serve(Reply::Ok("do: []".to_string())).await;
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
        let port = {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            listener.local_addr().unwrap().port()
        };
        let url = format!("http://user:pw-s3cret@127.0.0.1:{port}/wf.yaml?token=q-s3cret");
        let error = fetcher(FetchLimits::default())
            .fetch(&url)
            .await
            .unwrap_err();
        assert!(error.starts_with("cannot fetch the definition"), "{error}");
        assert!(!error.contains("s3cret"), "{error}");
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
}
