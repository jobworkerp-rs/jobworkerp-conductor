//! Fetching a plugin file and checking it against the registry before and after decompression,
//! in a directory of the [`WorkDir`] of this process.

use super::model::{Artifact, Stage};
use super::work_dir::{ignore_missing, WorkDir};
use crate::app::hex::{Exceeded, Sha256Counter};
use crate::app::safe_fetch::{FetchError, RequestLimits, SafeFetcher};
use std::fs::{File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;

/// The whole fetch of a plugin file, which may be hundreds of MB.
const FETCH_TIMEOUT: Duration = Duration::from_secs(30 * 60);

/// The most memory, in KiB, a block of the xz file may make the decoder take. `xz -9` needs a
/// 64 MiB dictionary; without a limit, a few header bytes could ask for gigabytes.
const MAX_XZ_MEMORY_KIB: u32 = 256 * 1024;

/// Why a plugin file could not be prepared. Never carries the URL; callers say which plugin,
/// version and variant it was.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ArtifactError {
    #[error("the {stage} file is {size} bytes, more than conductor fetches ({limit} bytes)")]
    TooLarge { stage: Stage, size: u64, limit: u64 },
    #[error("cannot fetch the file: {0}")]
    Fetch(#[from] FetchError),
    #[error("the {0} file does not have the SHA-256 the registry gives")]
    DigestMismatch(Stage),
    #[error("the file decompresses to {actual} bytes instead of {expected}")]
    SizeMismatch { expected: u64, actual: u64 },
    /// Told apart from a corrupt file: the file is valid xz, but larger than declared.
    #[error("the file decompresses to more than {0} bytes")]
    OverLimit(u64),
    #[error("the file is not valid xz: {0}")]
    CorruptXz(String),
    #[error("cannot write the work files: {0}")]
    Io(String),
}

// The error is kept as text: ArtifactError is compared and cloned, which io::Error is not.
impl From<io::Error> for ArtifactError {
    fn from(error: io::Error) -> Self {
        Self::Io(error.to_string())
    }
}

/// A decompressed plugin file that matches the registry. The directory holding it is shared by
/// every clone and removed when the last one is dropped, on a panic too.
///
/// Dropping the last clone removes the directory, which is blocking filesystem work: callers on
/// async threads drop it inside `spawn_blocking`.
#[derive(Debug, Clone)]
pub struct PreparedArtifact {
    // Held, not read: the directory lives as long as any clone.
    _dir: Arc<TempDir>,
    path: PathBuf,
    pub sha256: String,
    pub size: u64,
}

impl PreparedArtifact {
    pub fn path(&self) -> &Path {
        &self.path
    }

    #[cfg(test)]
    pub fn dir(&self) -> &Path {
        self._dir.path()
    }
}

/// Fetches the file, checks the compressed SHA-256 before decompressing (never while
/// fetching), decompresses it and checks the result. `max_bytes` is conductor's own limit, for
/// the compressed and the decompressed file alike.
pub async fn prepare(
    fetcher: &SafeFetcher,
    work: &WorkDir,
    artifact: &Artifact,
    max_bytes: u64,
) -> Result<PreparedArtifact, ArtifactError> {
    if let Some((stage, size)) = artifact.over_conductor_limit(max_bytes).next() {
        return Err(ArtifactError::TooLarge {
            stage,
            size,
            limit: max_bytes,
        });
    }
    let dir = Arc::new(work.scratch()?);
    match fill(fetcher, dir.path(), artifact).await {
        Ok((path, sha256, size)) => Ok(PreparedArtifact {
            _dir: dir,
            path,
            sha256,
            size,
        }),
        Err(error) => {
            // A failed download can be as large as the plugin; removing it is blocking work.
            let _ = tokio::task::spawn_blocking(move || drop(dir)).await;
            Err(error)
        }
    }
}

/// Fetches and decompresses the plugin file into `dir`, returning its path, SHA-256 and size.
async fn fill(
    fetcher: &SafeFetcher,
    dir: &Path,
    artifact: &Artifact,
) -> Result<(PathBuf, String, u64), ArtifactError> {
    let limits = RequestLimits {
        timeout: FETCH_TIMEOUT,
        max_bytes: artifact.size,
    };
    let compressed = fetcher
        .fetch_to_file(artifact.url.as_str(), dir, artifact.size, limits)
        .await?;
    if compressed.sha256 != artifact.sha256 {
        return Err(ArtifactError::DigestMismatch(Stage::Compressed));
    }
    let path = dir.join(&artifact.file_name);
    let (sha256, size) = {
        let input = compressed.path;
        let output = path.clone();
        let expected_size = artifact.uncompressed_size;
        let expected_sha256 = artifact.uncompressed_sha256.clone();
        tokio::task::spawn_blocking(move || {
            let decompressed = decompress(&input, &output, expected_size);
            // Only the decompressed file is sent; the compressed one would double the disk used.
            ignore_missing(std::fs::remove_file(&input))?;
            let (sha256, size) = decompressed?;
            if size != expected_size {
                return Err(ArtifactError::SizeMismatch {
                    expected: expected_size,
                    actual: size,
                });
            }
            if sha256 != expected_sha256 {
                return Err(ArtifactError::DigestMismatch(Stage::Uncompressed));
            }
            Ok((sha256, size))
        })
        .await
        .map_err(|e| ArtifactError::Io(e.to_string()))??
    };
    Ok((path, sha256, size))
}

/// Decompresses `input` to a new file at `output`, refusing to write past `limit` so that a
/// small file cannot fill the disk.
fn decompress(input: &Path, output: &Path, limit: u64) -> Result<(String, u64), ArtifactError> {
    let file = File::open(input)?;
    // Concatenated xz streams are valid xz.
    let mut reader =
        lzma_rust2::XzReader::new_mem_limit(BufReader::new(file), true, MAX_XZ_MEMORY_KIB);
    let mut writer = BufWriter::new(
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(output)?,
    );
    let mut counter = Sha256Counter::new(limit);
    let mut buffer = vec![0u8; 64 * 1024];
    loop {
        let n = match reader.read(&mut buffer) {
            Ok(0) => break,
            Ok(n) => n,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            // The input is a local file just written: a failure to read it is the decoder's.
            Err(e) => return Err(ArtifactError::CorruptXz(e.to_string())),
        };
        counter
            .add(&buffer[..n])
            .map_err(|Exceeded| ArtifactError::OverLimit(limit))?;
        writer.write_all(&buffer[..n])?;
    }
    writer.flush()?;
    Ok(counter.finish())
}

#[cfg(test)]
mod tests {
    use super::super::model::Compression;
    use super::super::work_dir::tests::entries;
    use super::*;
    use crate::app::safe_fetch::test_server::{assert_hides_url, serve, sha256_hex, Reply, SECRET};
    use crate::app::safe_fetch::ClientLimits;
    use std::sync::atomic::Ordering;
    use url::Url;

    /// Made with `xz -9 --block-size=64KiB` (XZ Utils 5.8.4) from [`fixture_content`]: five
    /// blocks, as `xz -T0` writes for the official plugins.
    const MULTI_BLOCK_XZ: &[u8] = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/testdata/multi_block.txt.xz"
    ));

    /// A small xz file whose block header was edited to ask for a 4 GiB dictionary (LZMA2
    /// dictionary code 40), with the header's CRC32 made to match.
    const LARGE_DICTIONARY_XZ: &[u8] = include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/testdata/large_dictionary.txt.xz"
    ));

    fn large_dictionary_content() -> Vec<u8> {
        (0..200)
            .map(|i| format!("line {i:06} of the large-dictionary fixture\n"))
            .collect::<String>()
            .into_bytes()
    }

    fn fixture_content() -> Vec<u8> {
        (0..8000)
            .map(|i| format!("line {i:06} of the multi-block fixture\n"))
            .collect::<String>()
            .into_bytes()
    }

    fn artifact_for(url: &str, compressed: &[u8], content: &[u8]) -> Artifact {
        Artifact {
            url: Url::parse(url).unwrap(),
            compression: Compression::Xz,
            sha256: sha256_hex(compressed),
            size: compressed.len() as u64,
            file_name: "libtest_plugin.so".to_string(),
            uncompressed_sha256: sha256_hex(content),
            uncompressed_size: content.len() as u64,
        }
    }

    struct Setup {
        _root: TempDir,
        work: WorkDir,
        fetcher: SafeFetcher,
    }

    fn setup() -> Setup {
        let root = tempfile::tempdir().unwrap();
        let work = WorkDir::create(&root.path().join("plugins")).unwrap();
        Setup {
            _root: root,
            work,
            fetcher: SafeFetcher::new(ClientLimits::default()).unwrap(),
        }
    }

    async fn prepare_served(
        s: &Setup,
        compressed: &[u8],
        edit: impl FnOnce(&mut Artifact),
    ) -> Result<PreparedArtifact, ArtifactError> {
        let server = serve(Reply::Bytes(compressed.to_vec())).await;
        let mut artifact = artifact_for(&server.url, compressed, &fixture_content());
        edit(&mut artifact);
        prepare(&s.fetcher, &s.work, &artifact, 1024 * 1024).await
    }

    #[tokio::test]
    async fn a_multi_block_xz_is_fetched_checked_and_decompressed() {
        let s = setup();
        let prepared = prepare_served(&s, MULTI_BLOCK_XZ, |_| {}).await.unwrap();
        let content = fixture_content();
        assert_eq!(std::fs::read(prepared.path()).unwrap(), content);
        assert_eq!(prepared.sha256, sha256_hex(&content));
        assert_eq!(prepared.size, content.len() as u64);
        // The compressed file is gone once decompressed.
        assert_eq!(entries(prepared.dir()), ["libtest_plugin.so"]);
    }

    #[tokio::test]
    async fn the_directory_goes_when_the_last_holder_lets_go() {
        let s = setup();
        let prepared = prepare_served(&s, MULTI_BLOCK_XZ, |_| {}).await.unwrap();
        let dir = prepared.dir().to_path_buf();
        let shared = prepared.clone();
        drop(prepared);
        assert!(dir.exists());
        drop(shared);
        assert!(!dir.exists());
        assert_eq!(entries(s.work.dir()), Vec::<String>::new());
    }

    #[tokio::test]
    async fn a_compressed_digest_mismatch_is_not_decompressed() {
        let s = setup();
        let error = prepare_served(&s, MULTI_BLOCK_XZ, |a| a.sha256 = "0".repeat(64))
            .await
            .unwrap_err();
        assert_eq!(error, ArtifactError::DigestMismatch(Stage::Compressed));
        assert_eq!(entries(s.work.dir()), Vec::<String>::new());
    }

    #[tokio::test]
    async fn a_file_growing_past_its_size_is_stopped_and_told_apart_from_a_corrupt_one() {
        let s = setup();
        // The registry declares far less than the file decompresses to.
        let error = prepare_served(&s, MULTI_BLOCK_XZ, |a| a.uncompressed_size = 100_000)
            .await
            .unwrap_err();
        assert_eq!(error, ArtifactError::OverLimit(100_000));

        let mut corrupt = MULTI_BLOCK_XZ.to_vec();
        let middle = corrupt.len() / 2;
        corrupt[middle] ^= 0xff;
        let error = prepare_served(&s, &corrupt, |_| {}).await.unwrap_err();
        assert!(matches!(error, ArtifactError::CorruptXz(_)), "{error:?}");
        assert_eq!(entries(s.work.dir()), Vec::<String>::new());
    }

    #[tokio::test]
    async fn a_block_asking_for_more_decoder_memory_than_the_limit_is_refused() {
        let s = setup();
        let server = serve(Reply::Bytes(LARGE_DICTIONARY_XZ.to_vec())).await;
        let artifact = artifact_for(
            &server.url,
            LARGE_DICTIONARY_XZ,
            &large_dictionary_content(),
        );
        let error = prepare(&s.fetcher, &s.work, &artifact, 1024 * 1024)
            .await
            .unwrap_err();
        assert!(matches!(error, ArtifactError::CorruptXz(_)), "{error:?}");
        assert!(error.to_string().contains("memory"), "{error}");
        assert_eq!(entries(s.work.dir()), Vec::<String>::new());
    }

    #[tokio::test]
    async fn files_that_are_not_xz_or_cut_short_are_corrupt() {
        let s = setup();
        for broken in [
            &b"plainly not xz at all"[..],
            &MULTI_BLOCK_XZ[..MULTI_BLOCK_XZ.len() - 40],
        ] {
            let error = prepare_served(&s, broken, |_| {}).await.unwrap_err();
            assert!(matches!(error, ArtifactError::CorruptXz(_)), "{error:?}");
        }
    }

    #[tokio::test]
    async fn the_decompressed_file_must_match_the_registry() {
        let s = setup();
        let error = prepare_served(&s, MULTI_BLOCK_XZ, |a| {
            a.uncompressed_sha256 = "0".repeat(64)
        })
        .await
        .unwrap_err();
        assert_eq!(error, ArtifactError::DigestMismatch(Stage::Uncompressed));
        let size = fixture_content().len() as u64;
        let error = prepare_served(&s, MULTI_BLOCK_XZ, |a| a.uncompressed_size = size + 1)
            .await
            .unwrap_err();
        assert_eq!(
            error,
            ArtifactError::SizeMismatch {
                expected: size + 1,
                actual: size
            }
        );
        assert_eq!(entries(s.work.dir()), Vec::<String>::new());
    }

    #[tokio::test]
    async fn sizes_over_the_conductor_limit_are_refused_before_fetching() {
        let s = setup();
        let server = serve(Reply::Bytes(MULTI_BLOCK_XZ.to_vec())).await;
        let artifact = artifact_for(&server.url, MULTI_BLOCK_XZ, &fixture_content());
        let error = prepare(&s.fetcher, &s.work, &artifact, 1000)
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            ArtifactError::TooLarge {
                stage: Stage::Compressed,
                ..
            }
        ));
        let error = prepare(&s.fetcher, &s.work, &artifact, 100_000)
            .await
            .unwrap_err();
        assert_eq!(
            error,
            ArtifactError::TooLarge {
                stage: Stage::Uncompressed,
                size: 312_000,
                limit: 100_000
            }
        );
        assert_eq!(server.hits.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn a_failed_fetch_is_an_error_without_the_url() {
        let s = setup();
        let server = serve(Reply::Status(404)).await;
        let artifact = artifact_for(
            &format!("{}?token=q-{SECRET}", server.url),
            MULTI_BLOCK_XZ,
            &fixture_content(),
        );
        let error = prepare(&s.fetcher, &s.work, &artifact, 1024 * 1024)
            .await
            .unwrap_err();
        assert!(matches!(error, ArtifactError::Fetch(FetchError::Status(_))));
        assert_hides_url(&format!("{error} {error:?}"));
    }
}
