//! SHA-256 digests in lower-case hexadecimal, the form they are compared and shown in.

use sha2::{Digest, Sha256};

pub(crate) fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut s, b| {
            let _ = write!(s, "{b:02x}");
            s
        })
}

/// More bytes arrived than the limit of a [`Sha256Counter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Exceeded;

/// Hashes and counts bytes as they pass, refusing those past a limit: what arrives (a download,
/// a decompressed file) may be larger than declared, and is stopped before it is stored.
pub(crate) struct Sha256Counter {
    hasher: Sha256,
    count: u64,
    limit: u64,
}

impl Sha256Counter {
    pub(crate) fn new(limit: u64) -> Self {
        Self {
            hasher: Sha256::new(),
            count: 0,
            limit,
        }
    }

    /// Counts and hashes `bytes`, or takes none of them when they would pass the limit.
    pub(crate) fn add(&mut self, bytes: &[u8]) -> Result<(), Exceeded> {
        let count = self.count.saturating_add(bytes.len() as u64);
        if count > self.limit {
            return Err(Exceeded);
        }
        self.hasher.update(bytes);
        self.count = count;
        Ok(())
    }

    /// The digest in hexadecimal and the number of bytes.
    pub(crate) fn finish(self) -> (String, u64) {
        (hex(&self.hasher.finalize()), self.count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_is_lower_case_and_two_digits_a_byte() {
        assert_eq!(hex(&[0x00, 0x0a, 0xff, 0x7b]), "000aff7b");
        assert_eq!(hex(&[]), "");
    }

    #[test]
    fn the_counter_hashes_and_counts_up_to_the_limit_inclusive() {
        let mut counter = Sha256Counter::new(3);
        assert_eq!(counter.add(b"ab"), Ok(()));
        assert_eq!(counter.add(b""), Ok(()));
        assert_eq!(counter.add(b"c"), Ok(()));
        assert_eq!(
            counter.finish(),
            (
                "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad".to_string(),
                3
            )
        );
    }

    #[test]
    fn bytes_past_the_limit_are_refused_and_not_taken() {
        let mut counter = Sha256Counter::new(3);
        assert_eq!(counter.add(b"ab"), Ok(()));
        assert_eq!(counter.add(b"cd"), Err(Exceeded));
        // What was refused is not part of the digest or the count.
        assert_eq!(counter.add(b"c"), Ok(()));
        let (sha256, count) = counter.finish();
        assert_eq!(count, 3);
        assert_eq!(
            sha256,
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(Sha256Counter::new(0).add(b"x"), Err(Exceeded));
    }
}
