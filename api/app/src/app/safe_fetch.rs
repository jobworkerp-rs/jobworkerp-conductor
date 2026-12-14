//! Bounded HTTP fetching of URLs conductor does not control. Every fetch is bounded in time and
//! size, and no error carries the URL, whose userinfo or query may hold a token. A fetcher can be
//! restricted to public addresses, for URLs from callers that are not trusted with the network
//! conductor sits in.

use crate::app::hex::{Exceeded, Sha256Counter};
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::redirect::{Attempt, Policy};
use reqwest::{StatusCode, Url};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncWriteExt;

const NOT_PUBLIC: &str = "only public addresses are fetched";

/// Names conductor and its version only: nothing about the host it runs on.
const USER_AGENT: &str = concat!("jobworkerp-conductor/", env!("CARGO_PKG_VERSION"));

/// Large writes keep a file of hundreds of MB from costing a system call per network chunk.
const FILE_BUFFER_BYTES: usize = 1 << 20;

/// Decides which addresses a restricted fetcher may connect to.
pub(crate) type Allowed = fn(IpAddr) -> bool;

/// What a fetcher's connections are bounded by, whatever it fetches.
#[derive(Debug, Clone, Copy)]
pub struct ClientLimits {
    pub connect_timeout: Duration,
    /// How long the transfer may stay idle. A server that stops sending is given up on long
    /// before the timeout of the whole request, which is long for large files.
    pub read_timeout: Duration,
    pub max_redirects: usize,
    /// Refuses http, for the first URL and for every redirect.
    pub https_only: bool,
}

impl Default for ClientLimits {
    fn default() -> Self {
        Self {
            connect_timeout: Duration::from_secs(10),
            read_timeout: Duration::from_secs(60),
            max_redirects: 3,
            https_only: false,
        }
    }
}

/// What one request is bounded by.
#[derive(Debug, Clone, Copy)]
pub struct RequestLimits {
    /// From connecting until the whole body has arrived.
    pub timeout: Duration,
    pub max_bytes: u64,
}

/// Why a fetch failed, never with the URL or any of the fetched body. Callers word it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FetchError {
    #[error("the URL is not valid")]
    InvalidUrl,
    #[error("the URL scheme is not allowed")]
    SchemeNotAllowed,
    #[error("{NOT_PUBLIC}")]
    NotAllowed,
    /// Connecting, sending, or a redirect failed or was refused.
    #[error("{0}")]
    Send(String),
    #[error("{0}")]
    Status(StatusCode),
    #[error("{0}")]
    Read(String),
    #[error("larger than {0} bytes")]
    TooLarge(u64),
    /// `actual` is what arrived, or what the server declared when that was already wrong.
    #[error("{actual} bytes instead of {expected}")]
    SizeMismatch { expected: u64, actual: u64 },
    #[error("not UTF-8 text")]
    NotText,
    #[error("{0}")]
    Io(String),
}

// The error is kept as text: FetchError is compared and cloned, which io::Error is not.
impl From<std::io::Error> for FetchError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error.to_string())
    }
}

/// A file fetched by [`SafeFetcher::fetch_to_file`], with the SHA-256 of what was written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Downloaded {
    pub path: PathBuf,
    pub sha256: String,
}

/// Whether an address is reachable on the internet, as opposed to loopback, private, link-local
/// (cloud metadata services), shared, reserved or documentation ranges. IPv6 forms that embed one
/// IPv4 address are judged by that address.
fn is_public(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_public_v4(v4),
        IpAddr::V6(v6) => match embedded_v4(v6) {
            Some(v4) => is_public_v4(v4),
            None => is_public_v6(v6),
        },
    }
}

fn is_public_v4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _] = ip.octets();
    let reserved = a == 0 // "this network"
        || (a == 100 && (b & 0xc0) == 64) // 100.64.0.0/10, carrier-grade NAT
        || (a == 192 && b == 0 && c == 0) // 192.0.0.0/24, protocol assignments
        || (a == 198 && (b & 0xfe) == 18) // 198.18.0.0/15, benchmarking
        || a >= 240; // reserved, and the broadcast address
    !(reserved
        || ip.is_loopback()
        || ip.is_private()
        || ip.is_link_local()
        || ip.is_multicast()
        || ip.is_documentation())
}

fn is_public_v6(ip: Ipv6Addr) -> bool {
    let [first, second, third, fourth, ..] = ip.segments();
    !(ip.is_unspecified()
        || ip.is_loopback()
        || ip.is_multicast()
        || ip.is_unique_local()
        || ip.is_unicast_link_local()
        || (first & 0xffc0) == 0xfec0 // site-local
        || (first == 0x2001 && second == 0x0db8) // documentation
        || (first == 0x3fff && second < 0x1000) // 3fff::/20, documentation
        // 64:ff9b:1::/48, local-use NAT64 (RFC 8215): translated inside a network, to any
        // address it chooses, so not judged by the embedded address.
        || (first == 0x64 && second == 0xff9b && third == 1)
        || (first == 0x100 && second == 0 && third == 0 && fourth == 0) // 100::/64, discard
        // 2001::/23, protocol assignments. Teredo (2001::/32) is among them; it carries two IPv4
        // addresses, one of them obfuscated, so it could not be judged by one anyway.
        || (first == 0x2001 && second < 0x200)
        || first == 0x5f00) // 5f00::/16, SRv6 segment identifiers
}

/// The IPv4 address of a mapped (`::ffff:a.b.c.d`), SIIT-translated (`::ffff:0:a.b.c.d`),
/// compatible (`::a.b.c.d`), NAT64 (`64:ff9b::a.b.c.d`) or 6to4 (`2002:aabb:ccdd::/48`)
/// address; `::` and `::1` are left as IPv6.
fn embedded_v4(ip: Ipv6Addr) -> Option<Ipv4Addr> {
    let segments = ip.segments();
    let v4 = |high: u16, low: u16| Ipv4Addr::from((u32::from(high) << 16) | u32::from(low));
    match segments {
        [0, 0, 0, 0, 0, 0xffff, high, low] | [0, 0, 0, 0, 0xffff, 0, high, low] => {
            Some(v4(high, low))
        }
        [0x64, 0xff9b, 0, 0, 0, 0, high, low] => Some(v4(high, low)),
        [0x2002, high, low, ..] => Some(v4(high, low)),
        [0, 0, 0, 0, 0, 0, high, low] if !ip.is_unspecified() && !ip.is_loopback() => {
            Some(v4(high, low))
        }
        _ => None,
    }
}

/// Resolves names to the allowed addresses only, so a connection never reaches another; the
/// connection is made to these addresses, so the name cannot resolve differently in between.
struct AllowedResolver(Allowed);

impl Resolve for AllowedResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let allowed = self.0;
        Box::pin(async move {
            let addrs: Vec<SocketAddr> = tokio::net::lookup_host((name.as_str(), 0))
                .await?
                .filter(|addr| allowed(addr.ip()))
                .collect();
            if addrs.is_empty() {
                return Err(NOT_PUBLIC.into());
            }
            let addrs: Addrs = Box::new(addrs.into_iter());
            Ok(addrs)
        })
    }
}

/// Whether the host is written as an address the fetcher may not connect to. Such a host is
/// connected to without resolving, past [`AllowedResolver`], so it is checked here.
fn address_refused(url: &Url, allowed: Option<Allowed>) -> bool {
    let Some(allowed) = allowed else {
        return false;
    };
    match url.host() {
        Some(url::Host::Ipv4(ip)) => !allowed(IpAddr::V4(ip)),
        Some(url::Host::Ipv6(ip)) => !allowed(IpAddr::V6(ip)),
        _ => false,
    }
}

/// Why a redirect is not followed, or None to follow it. `hops` counts the URLs already
/// requested, the first one included.
fn redirect_refusal(
    url: &Url,
    hops: usize,
    limits: &ClientLimits,
    allowed: Option<Allowed>,
) -> Option<&'static str> {
    if hops > limits.max_redirects {
        Some("too many redirects")
    } else if limits.https_only && url.scheme() != "https" {
        Some("only https URLs are fetched")
    } else if address_refused(url, allowed) {
        Some(NOT_PUBLIC)
    } else {
        None
    }
}

/// The reason without the URL: its userinfo or query may hold a token, and the reason is
/// returned to the caller. The causes are kept because reqwest's own message rarely says why.
fn describe(error: reqwest::Error) -> String {
    format!("{:#}", anyhow::Error::new(error.without_url()))
}

pub struct SafeFetcher {
    client: reqwest::Client,
    limits: ClientLimits,
    /// The addresses it may connect to; every one when absent.
    allowed: Option<Allowed>,
}

impl std::fmt::Debug for SafeFetcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SafeFetcher")
            .field("limits", &self.limits)
            .field("restricted", &self.allowed.is_some())
            .finish()
    }
}

impl SafeFetcher {
    /// Connects to any address, through the proxy the environment names.
    pub fn new(limits: ClientLimits) -> anyhow::Result<Self> {
        Self::build(limits, None)
    }

    pub fn public_only(limits: ClientLimits) -> anyhow::Result<Self> {
        Self::restricted(limits, is_public)
    }

    /// Without a proxy: a proxy would resolve the name itself, past the check of the addresses.
    pub(crate) fn restricted(limits: ClientLimits, allowed: Allowed) -> anyhow::Result<Self> {
        Self::build(limits, Some(allowed))
    }

    fn build(limits: ClientLimits, allowed: Option<Allowed>) -> anyhow::Result<Self> {
        let redirect = Policy::custom(move |attempt: Attempt| {
            match redirect_refusal(attempt.url(), attempt.previous().len(), &limits, allowed) {
                Some(reason) => attempt.error(reason),
                None => attempt.follow(),
            }
        });
        let mut builder = reqwest::Client::builder()
            .redirect(redirect)
            .user_agent(USER_AGENT)
            .connect_timeout(limits.connect_timeout)
            .read_timeout(limits.read_timeout)
            .https_only(limits.https_only);
        if let Some(allowed) = allowed {
            builder = builder
                .dns_resolver(Arc::new(AllowedResolver(allowed)))
                .no_proxy();
        }
        Ok(Self {
            client: builder.build()?,
            limits,
            allowed,
        })
    }

    /// The body as text.
    pub async fn fetch_text(&self, url: &str, limits: RequestLimits) -> Result<String, FetchError> {
        let mut response = self.get(url, limits).await?;
        let declared = response.content_length().unwrap_or(0).min(limits.max_bytes);
        let mut body = Vec::with_capacity(usize::try_from(declared).unwrap_or(0));
        while let Some(chunk) = next_chunk(&mut response).await? {
            let chunk = chunk.as_ref();
            // Counted as it arrives: Content-Length may be absent or wrong.
            if (body.len() + chunk.len()) as u64 > limits.max_bytes {
                return Err(FetchError::TooLarge(limits.max_bytes));
            }
            body.extend_from_slice(chunk);
        }
        String::from_utf8(body).map_err(|_| FetchError::NotText)
    }

    /// The body written to a new file in `dir`, which must be exactly `expected_size` bytes; a
    /// declared length other than that is refused before the body is read.
    /// The file is removed on any failure; on success, removing it is up to the caller.
    pub async fn fetch_to_file(
        &self,
        url: &str,
        dir: &Path,
        expected_size: u64,
        limits: RequestLimits,
    ) -> Result<Downloaded, FetchError> {
        if expected_size > limits.max_bytes {
            return Err(FetchError::TooLarge(limits.max_bytes));
        }
        let mut response = self.get(url, limits).await?;
        if let Some(declared) = response
            .content_length()
            .filter(|length| *length != expected_size)
        {
            return Err(FetchError::SizeMismatch {
                expected: expected_size,
                actual: declared,
            });
        }
        let temp = tempfile::NamedTempFile::new_in(dir)?;
        let mut file = tokio::io::BufWriter::with_capacity(
            FILE_BUFFER_BYTES,
            tokio::fs::File::from_std(temp.as_file().try_clone()?),
        );
        // Cap streaming at `expected_size` (which is already `<= limits.max_bytes`) so an unsized
        // response stops immediately once it exceeds what was expected.
        let mut counter = Sha256Counter::new(expected_size);
        while let Some(chunk) = next_chunk(&mut response).await? {
            // Counted as it arrives: Content-Length may be absent or wrong.
            counter
                .add(chunk.as_ref())
                .map_err(|Exceeded| FetchError::TooLarge(expected_size))?;
            file.write_all(chunk.as_ref()).await?;
        }
        file.flush().await?;
        let (sha256, received) = counter.finish();
        if received != expected_size {
            return Err(FetchError::SizeMismatch {
                expected: expected_size,
                actual: received,
            });
        }
        let (_, path) = temp.keep().map_err(|e| e.error)?;
        Ok(Downloaded { path, sha256 })
    }

    /// A successful response whose declared length is within the limit; the body is not read.
    async fn get(&self, url: &str, limits: RequestLimits) -> Result<reqwest::Response, FetchError> {
        let url = Url::parse(url.trim()).map_err(|_| FetchError::InvalidUrl)?;
        let scheme_allowed = match url.scheme() {
            "https" => true,
            "http" => !self.limits.https_only,
            _ => false,
        };
        if !scheme_allowed {
            return Err(FetchError::SchemeNotAllowed);
        }
        if address_refused(&url, self.allowed) {
            return Err(FetchError::NotAllowed);
        }
        let response = self
            .client
            .get(url)
            .timeout(limits.timeout)
            .send()
            .await
            .map_err(|e| FetchError::Send(describe(e)))?;
        let status = response.status();
        if !status.is_success() {
            return Err(FetchError::Status(status));
        }
        if response
            .content_length()
            .is_some_and(|length| length > limits.max_bytes)
        {
            return Err(FetchError::TooLarge(limits.max_bytes));
        }
        Ok(response)
    }
}

async fn next_chunk(
    response: &mut reqwest::Response,
) -> Result<Option<impl AsRef<[u8]>>, FetchError> {
    response
        .chunk()
        .await
        .map_err(|e| FetchError::Read(describe(e)))
}

#[cfg(test)]
pub(crate) mod test_server {
    //! A real HTTP server on a local port, answering each request with a canned response, and
    //! what the tests of fetching share.

    use crate::app::hex::hex;
    use sha2::{Digest, Sha256};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    /// Put in URLs to check that errors and debug output leave it out.
    pub(crate) const SECRET: &str = "s3cret";

    pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
        hex(&Sha256::digest(bytes))
    }

    /// A local port nothing listens on.
    pub(crate) async fn closed_port() -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        listener.local_addr().unwrap().port()
    }

    /// Fails when the text shows the test servers' address or [`SECRET`].
    pub(crate) fn assert_hides_url(text: &str) {
        assert!(!text.contains("127.0.0"), "{text}");
        assert!(!text.contains(SECRET), "{text}");
    }

    pub(crate) enum Reply {
        Bytes(Vec<u8>),
        /// A body sent without Content-Length, to exceed a size limit.
        Unsized(usize),
        /// Sends `body` without Content-Length, then stalls so a reader that does not stop
        /// early waits for the idle timeout.
        UnsizedStallAfter(Vec<u8>),
        /// Declares `declared` bytes, sends `body`, then sends nothing more for a long time.
        StallAfter {
            declared: usize,
            body: Vec<u8>,
        },
        RedirectToSelf,
        /// The Location as given, which may carry a query.
        RedirectTo(String),
        Status(u16),
        Silent,
    }

    pub(crate) struct TestServer {
        pub url: String,
        pub hits: Arc<AtomicUsize>,
        /// The head of each request, as received.
        pub requests: Arc<Mutex<Vec<String>>>,
    }

    pub(crate) async fn serve(reply: Reply) -> TestServer {
        serve_on("127.0.0.1", reply).await
    }

    /// On another loopback address than the usual, to tell two servers apart by address.
    pub(crate) async fn serve_on(ip: &str, reply: Reply) -> TestServer {
        let listener = TcpListener::bind((ip, 0)).await.unwrap();
        let url = format!("http://{}/wf.yaml", listener.local_addr().unwrap());
        let hits = Arc::new(AtomicUsize::new(0));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let counter = hits.clone();
        let received = requests.clone();
        let reply = Arc::new(reply);
        let self_url = url.clone();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                counter.fetch_add(1, Ordering::SeqCst);
                let reply = reply.clone();
                let self_url = self_url.clone();
                let received = received.clone();
                tokio::spawn(async move {
                    let mut request = [0u8; 4096];
                    let read = socket.read(&mut request).await.unwrap_or(0);
                    received
                        .lock()
                        .unwrap()
                        .push(String::from_utf8_lossy(&request[..read]).into_owned());
                    let (head, body, stall) = respond(&reply, &self_url);
                    let Some(head) = head else {
                        tokio::time::sleep(Duration::from_secs(30)).await;
                        return;
                    };
                    let _ = socket.write_all(head.as_bytes()).await;
                    let _ = socket.write_all(&body).await;
                    if stall {
                        let _ = socket.flush().await;
                        tokio::time::sleep(Duration::from_secs(30)).await;
                        return;
                    }
                    let _ = socket.shutdown().await;
                });
            }
        });
        TestServer {
            url,
            hits,
            requests,
        }
    }

    /// The head (None to answer nothing), the body, and whether to stall after them.
    fn respond(reply: &Reply, self_url: &str) -> (Option<String>, Vec<u8>, bool) {
        let ok = |length: usize| {
            format!("HTTP/1.1 200 OK\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n")
        };
        let redirect = |location: &str| {
            format!(
                "HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            )
        };
        let (head, body, stall) = match reply {
            Reply::Bytes(body) => (ok(body.len()), body.clone(), false),
            Reply::Unsized(size) => (
                "HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n".to_string(),
                vec![b'a'; *size],
                false,
            ),
            Reply::UnsizedStallAfter(body) => (
                "HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n".to_string(),
                body.clone(),
                true,
            ),
            Reply::StallAfter { declared, body } => (ok(*declared), body.clone(), true),
            Reply::RedirectToSelf => (redirect(self_url), Vec::new(), false),
            Reply::RedirectTo(location) => (redirect(location), Vec::new(), false),
            Reply::Status(code) => (
                format!("HTTP/1.1 {code} X\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"),
                Vec::new(),
                false,
            ),
            Reply::Silent => return (None, Vec::new(), false),
        };
        (Some(head), body, stall)
    }
}

#[cfg(test)]
mod tests {
    use super::test_server::{
        assert_hides_url, closed_port, serve, serve_on, sha256_hex, Reply, SECRET,
    };
    use super::*;
    use std::sync::atomic::Ordering;
    use std::time::Instant;

    const USUAL: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

    fn usual_only(ip: IpAddr) -> bool {
        ip == USUAL
    }

    /// Both loopback addresses the tests serve on count as public, so a redirect from one to
    /// the other stands for one between two public hosts.
    fn both_loopbacks(ip: IpAddr) -> bool {
        ip == USUAL || ip == IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2))
    }

    fn request(max_bytes: u64) -> RequestLimits {
        RequestLimits {
            timeout: Duration::from_secs(10),
            max_bytes,
        }
    }

    fn body(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i % 251) as u8).collect()
    }

    fn files_in(dir: &Path) -> usize {
        std::fs::read_dir(dir).unwrap().count()
    }

    #[test]
    fn only_globally_reachable_addresses_are_public() {
        for ip in [
            "8.8.8.8",
            "1.1.1.1",
            "100.63.255.255",
            "100.128.0.1",
            "172.32.0.1",
            "2001:4860:4860::8888",
            "::ffff:8.8.8.8",
            "::ffff:0:8.8.8.8",
            "2002:808:808::1",
            "2001:200::1",
        ] {
            assert!(is_public(ip.parse().unwrap()), "{ip}");
        }
        for ip in [
            "127.0.0.1",
            "127.255.0.1",
            "10.1.2.3",
            "172.16.0.1",
            "192.168.1.1",
            "169.254.169.254",
            "100.64.0.1",
            "0.0.0.0",
            "0.1.2.3",
            "255.255.255.255",
            "224.0.0.1",
            "240.0.0.1",
            "192.0.0.8",
            "192.0.2.1",
            "198.18.0.1",
            "::",
            "::1",
            "fe80::1",
            "fd00::1",
            "fec0::1",
            "ff02::1",
            "2001:db8::1",
            "::ffff:127.0.0.1",
            "::ffff:169.254.169.254",
            "::127.0.0.1",
            "64:ff9b::10.0.0.1",
            "2002:a9fe:a9fe::1",
            "2002:7f00:1::",
            "2001:0:4136:e378:8000:63bf:3fff:fdd2",
            "::ffff:0:10.0.0.1",
            "::ffff:0:127.0.0.1",
            "::ffff:0:169.254.169.254",
            "64:ff9b:1::1",
            "64:ff9b:1:ffff::8.8.8.8",
            "100::1",
            "100::ffff:ffff:ffff:ffff",
            "2001:2::1",
            "2001:1ff:ffff::1",
            "3fff::1",
            "3fff:fff:ffff::1",
            "5f00::1",
            "5f00:ffff::1",
        ] {
            assert!(!is_public(ip.parse().unwrap()), "{ip}");
        }
    }

    #[test]
    fn redirects_are_refused_past_the_limit_to_http_when_https_only_and_to_other_addresses() {
        let https_only = ClientLimits {
            https_only: true,
            ..Default::default()
        };
        let url = |s: &str| Url::parse(s).unwrap();
        assert_eq!(
            redirect_refusal(&url("https://example.com/a"), 3, &https_only, None),
            None
        );
        assert_eq!(
            redirect_refusal(&url("https://example.com/a"), 4, &https_only, None),
            Some("too many redirects")
        );
        assert_eq!(
            redirect_refusal(&url("http://example.com/a"), 1, &https_only, None),
            Some("only https URLs are fetched")
        );
        assert_eq!(
            redirect_refusal(
                &url("http://example.com/a"),
                1,
                &ClientLimits::default(),
                None
            ),
            None
        );
        assert_eq!(
            redirect_refusal(&url("https://10.0.0.1/a"), 1, &https_only, Some(is_public)),
            Some(NOT_PUBLIC)
        );
    }

    #[tokio::test]
    async fn text_is_fetched_with_the_conductor_user_agent() {
        let server = serve(Reply::Bytes(b"plain text".to_vec())).await;
        let fetcher = SafeFetcher::new(ClientLimits::default()).unwrap();
        let text = fetcher.fetch_text(&server.url, request(1024)).await;
        assert_eq!(text, Ok("plain text".to_string()));
        let head = server.requests.lock().unwrap()[0].to_lowercase();
        let expected = format!(
            "user-agent: jobworkerp-conductor/{}\r\n",
            env!("CARGO_PKG_VERSION")
        );
        assert!(head.contains(&expected), "{head}");
    }

    #[tokio::test]
    async fn text_that_is_not_utf8_is_refused() {
        let server = serve(Reply::Bytes(vec![0xff, 0xfe, 0x00])).await;
        let fetcher = SafeFetcher::new(ClientLimits::default()).unwrap();
        assert_eq!(
            fetcher.fetch_text(&server.url, request(1024)).await,
            Err(FetchError::NotText)
        );
    }

    #[tokio::test]
    async fn a_file_is_written_with_its_sha256() {
        let content = body(200 * 1024);
        let server = serve(Reply::Bytes(content.clone())).await;
        let dir = tempfile::tempdir().unwrap();
        let fetcher = SafeFetcher::new(ClientLimits::default()).unwrap();
        let size = content.len() as u64;
        let downloaded = fetcher
            .fetch_to_file(&server.url, dir.path(), size, request(size))
            .await
            .unwrap();
        assert_eq!(downloaded.sha256, sha256_hex(&content));
        assert_eq!(downloaded.path.parent(), Some(dir.path()));
        assert_eq!(std::fs::read(&downloaded.path).unwrap(), content);
    }

    #[tokio::test]
    async fn a_file_is_fetched_after_a_redirect_with_a_query_to_another_public_host() {
        let content = body(4096);
        let elsewhere = serve_on("127.0.0.2", Reply::Bytes(content.clone())).await;
        let redirecting = serve(Reply::RedirectTo(format!(
            "{}?X-Amz-Signature=abc&token=1",
            elsewhere.url
        )))
        .await;
        let fetcher = SafeFetcher::restricted(ClientLimits::default(), both_loopbacks).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let downloaded = fetcher
            .fetch_to_file(&redirecting.url, dir.path(), 4096, request(4096))
            .await
            .unwrap();
        assert_eq!(downloaded.sha256, sha256_hex(&content));
        assert_eq!(elsewhere.hits.load(Ordering::SeqCst), 1);
        let head = elsewhere.requests.lock().unwrap()[0].clone();
        assert!(
            head.starts_with("GET /wf.yaml?X-Amz-Signature=abc&token=1 "),
            "{head}"
        );
    }

    #[tokio::test]
    async fn a_declared_length_over_the_limit_is_refused_before_the_body_is_read() {
        // Nothing of the body is ever sent: reading it would wait for the idle timeout.
        let server = serve(Reply::StallAfter {
            declared: 10 * 1024 * 1024,
            body: Vec::new(),
        })
        .await;
        let dir = tempfile::tempdir().unwrap();
        let fetcher = SafeFetcher::new(ClientLimits {
            read_timeout: Duration::from_secs(20),
            ..Default::default()
        })
        .unwrap();
        let started = Instant::now();
        let error = fetcher
            .fetch_to_file(&server.url, dir.path(), 1024, request(1024))
            .await
            .unwrap_err();
        assert_eq!(error, FetchError::TooLarge(1024));
        assert!(started.elapsed() < Duration::from_secs(5));
        assert_eq!(files_in(dir.path()), 0);
    }

    #[tokio::test]
    async fn a_body_over_the_limit_stops_the_transfer_and_leaves_no_file() {
        let server = serve(Reply::Unsized(4 * 1024 * 1024)).await;
        let dir = tempfile::tempdir().unwrap();
        let fetcher = SafeFetcher::new(ClientLimits::default()).unwrap();
        let error = fetcher
            .fetch_to_file(&server.url, dir.path(), 1024 * 1024, request(1024 * 1024))
            .await
            .unwrap_err();
        assert_eq!(error, FetchError::TooLarge(1024 * 1024));
        assert_eq!(files_in(dir.path()), 0);

        let text_error = fetcher
            .fetch_text(&server.url, request(1024))
            .await
            .unwrap_err();
        assert_eq!(text_error, FetchError::TooLarge(1024));
    }

    #[tokio::test]
    async fn an_expected_size_over_the_limit_is_refused_before_connecting() {
        let server = serve(Reply::Bytes(body(1024))).await;
        let dir = tempfile::tempdir().unwrap();
        let fetcher = SafeFetcher::new(ClientLimits::default()).unwrap();
        let error = fetcher
            .fetch_to_file(&server.url, dir.path(), 1024, request(512))
            .await
            .unwrap_err();
        assert_eq!(error, FetchError::TooLarge(512));
        assert_eq!(server.hits.load(Ordering::SeqCst), 0);
        assert_eq!(files_in(dir.path()), 0);
    }

    #[tokio::test]
    async fn an_unsized_body_over_expected_size_stops_before_reaching_max_bytes() {
        // Sends just over `expected_size` without Content-Length, then stalls: reading up to
        // `limits.max_bytes` would wait for the idle timeout instead of stopping immediately.
        let server = serve(Reply::UnsizedStallAfter(vec![b'a'; 1025])).await;
        let dir = tempfile::tempdir().unwrap();
        let fetcher = SafeFetcher::new(ClientLimits {
            read_timeout: Duration::from_secs(20),
            ..Default::default()
        })
        .unwrap();
        let started = Instant::now();
        let error = fetcher
            .fetch_to_file(&server.url, dir.path(), 1024, request(1024 * 1024))
            .await
            .unwrap_err();
        assert_eq!(error, FetchError::TooLarge(1024));
        assert!(started.elapsed() < Duration::from_secs(5));
        assert_eq!(files_in(dir.path()), 0);
    }

    #[tokio::test]
    async fn a_body_shorter_than_expected_is_refused_and_leaves_no_file() {
        // Without Content-Length, so the size is told by counting what arrives.
        let server = serve(Reply::Unsized(1000)).await;
        let dir = tempfile::tempdir().unwrap();
        let fetcher = SafeFetcher::new(ClientLimits::default()).unwrap();
        let error = fetcher
            .fetch_to_file(&server.url, dir.path(), 1001, request(1001))
            .await
            .unwrap_err();
        assert_eq!(
            error,
            FetchError::SizeMismatch {
                expected: 1001,
                actual: 1000
            }
        );
        assert_eq!(files_in(dir.path()), 0);
    }

    #[tokio::test]
    async fn a_declared_length_other_than_expected_is_refused_before_the_body_is_read() {
        // Nothing of the body is ever sent: reading it would wait for the idle timeout.
        let server = serve(Reply::StallAfter {
            declared: 1000,
            body: Vec::new(),
        })
        .await;
        let dir = tempfile::tempdir().unwrap();
        let fetcher = SafeFetcher::new(ClientLimits {
            read_timeout: Duration::from_secs(20),
            ..Default::default()
        })
        .unwrap();
        let started = Instant::now();
        let error = fetcher
            .fetch_to_file(&server.url, dir.path(), 1001, request(4096))
            .await
            .unwrap_err();
        assert_eq!(
            error,
            FetchError::SizeMismatch {
                expected: 1001,
                actual: 1000
            }
        );
        assert!(started.elapsed() < Duration::from_secs(5));
        assert_eq!(files_in(dir.path()), 0);
    }

    #[tokio::test]
    async fn a_transfer_that_stops_midway_is_given_up_on_after_the_idle_time() {
        let server = serve(Reply::StallAfter {
            declared: 8192,
            body: body(4096),
        })
        .await;
        let dir = tempfile::tempdir().unwrap();
        let fetcher = SafeFetcher::new(ClientLimits {
            read_timeout: Duration::from_millis(300),
            ..Default::default()
        })
        .unwrap();
        let started = Instant::now();
        let error = fetcher
            .fetch_to_file(&server.url, dir.path(), 8192, request(8192))
            .await
            .unwrap_err();
        assert!(matches!(error, FetchError::Read(_)), "{error:?}");
        assert!(started.elapsed() < Duration::from_secs(5));
        assert_eq!(files_in(dir.path()), 0);
    }

    #[tokio::test]
    async fn a_silent_server_is_given_up_on_at_the_request_timeout() {
        let server = serve(Reply::Silent).await;
        let fetcher = SafeFetcher::new(ClientLimits::default()).unwrap();
        let started = Instant::now();
        let limits = RequestLimits {
            timeout: Duration::from_millis(300),
            max_bytes: 1024,
        };
        assert!(fetcher.fetch_text(&server.url, limits).await.is_err());
        assert!(started.elapsed() < Duration::from_secs(5));
    }

    #[tokio::test]
    async fn a_redirect_to_an_address_that_is_not_allowed_is_refused() {
        let elsewhere = serve_on("127.0.0.2", Reply::Bytes(body(16))).await;
        let redirecting = serve(Reply::RedirectTo(elsewhere.url.clone())).await;
        let fetcher = SafeFetcher::restricted(ClientLimits::default(), usual_only).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let error = fetcher
            .fetch_to_file(&redirecting.url, dir.path(), 16, request(16))
            .await
            .unwrap_err();
        assert!(error.to_string().contains(NOT_PUBLIC), "{error}");
        assert_eq!(elsewhere.hits.load(Ordering::SeqCst), 0);
        assert_eq!(files_in(dir.path()), 0);
    }

    #[tokio::test]
    async fn a_public_only_fetcher_refuses_a_private_address_written_or_resolved() {
        let server = serve(Reply::Bytes(b"x".to_vec())).await;
        let fetcher = SafeFetcher::public_only(ClientLimits::default()).unwrap();
        assert_eq!(
            fetcher.fetch_text(&server.url, request(16)).await,
            Err(FetchError::NotAllowed)
        );
        let by_name = server.url.replace("127.0.0.1", "localhost");
        let error = fetcher.fetch_text(&by_name, request(16)).await.unwrap_err();
        assert!(error.to_string().contains(NOT_PUBLIC), "{error}");
        assert_eq!(server.hits.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn a_name_is_connected_to_through_its_allowed_addresses_only() {
        // The way through the resolver that every fetch of a public host takes: the refusals
        // above would still pass if allowed answers were lost too.
        let server = serve(Reply::Bytes(b"by name".to_vec())).await;
        let fetcher = SafeFetcher::restricted(ClientLimits::default(), usual_only).unwrap();
        let by_name = server.url.replace("127.0.0.1", "localhost");
        assert_eq!(
            fetcher.fetch_text(&by_name, request(16)).await.unwrap(),
            "by name"
        );
        assert_eq!(server.hits.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn https_only_refuses_an_http_url_and_other_schemes() {
        let server = serve(Reply::Bytes(b"x".to_vec())).await;
        let fetcher = SafeFetcher::new(ClientLimits {
            https_only: true,
            ..Default::default()
        })
        .unwrap();
        assert_eq!(
            fetcher.fetch_text(&server.url, request(16)).await,
            Err(FetchError::SchemeNotAllowed)
        );
        assert_eq!(server.hits.load(Ordering::SeqCst), 0);
        let any = SafeFetcher::new(ClientLimits::default()).unwrap();
        assert_eq!(
            any.fetch_text("file:///etc/passwd", request(16)).await,
            Err(FetchError::SchemeNotAllowed)
        );
        assert_eq!(
            any.fetch_text("not a url", request(16)).await,
            Err(FetchError::InvalidUrl)
        );
    }

    fn assert_no_secret(error: &FetchError) {
        assert_hides_url(&format!("{error} {error:?}"));
    }

    #[tokio::test]
    async fn errors_do_not_carry_the_userinfo_or_the_query() {
        let fetcher = SafeFetcher::restricted(ClientLimits::default(), usual_only).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let with_secrets = |url: &str| {
            url.replace("http://", &format!("http://user:pw-{SECRET}@")) + "?token=q-" + SECRET
        };

        // Connecting fails.
        let closed = with_secrets(&format!("http://127.0.0.1:{}/a.so.xz", closed_port().await));
        let error = fetcher
            .fetch_to_file(&closed, dir.path(), 16, request(16))
            .await
            .unwrap_err();
        assert!(matches!(error, FetchError::Send(_)), "{error:?}");
        assert!(
            error.to_string().to_lowercase().contains("connect"),
            "{error}"
        );
        assert_no_secret(&error);

        // A redirect to a private address, whose Location also carries a secret.
        let private = serve_on("127.0.0.2", Reply::Bytes(body(16))).await;
        let redirecting = serve(Reply::RedirectTo(with_secrets(&private.url))).await;
        let error = fetcher
            .fetch_to_file(&with_secrets(&redirecting.url), dir.path(), 16, request(16))
            .await
            .unwrap_err();
        assert!(error.to_string().contains(NOT_PUBLIC), "{error}");
        assert_no_secret(&error);

        // An error status after a redirect.
        let fetcher = SafeFetcher::restricted(ClientLimits::default(), both_loopbacks).unwrap();
        let missing = serve_on("127.0.0.2", Reply::Status(404)).await;
        let redirecting = serve(Reply::RedirectTo(with_secrets(&missing.url))).await;
        let error = fetcher
            .fetch_to_file(&with_secrets(&redirecting.url), dir.path(), 16, request(16))
            .await
            .unwrap_err();
        assert_eq!(error, FetchError::Status(StatusCode::NOT_FOUND));
        assert_no_secret(&error);
        assert_eq!(files_in(dir.path()), 0);
    }
}
