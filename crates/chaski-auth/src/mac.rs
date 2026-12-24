//! HMAC-SHA256 over the maintained `hmac` crate, shared by every signature Chaski makes.

use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;
use subtle::ConstantTimeEq;

/// Computes HMAC-SHA256 over the concatenation of `parts`.
#[must_use]
#[allow(clippy::expect_used, clippy::missing_panics_doc)] // HMAC has no invalid key length.
pub fn hmac_sha256(key: &[u8], parts: &[&[u8]]) -> [u8; 32] {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC accepts a key of any length");
    for part in parts {
        mac.update(part);
    }
    mac.finalize().into_bytes().into()
}

/// Like [`hmac_sha256`], as 64 lowercase hexadecimal characters.
#[must_use]
pub fn hmac_sha256_hex(key: &[u8], parts: &[&[u8]]) -> String {
    use std::fmt::Write as _;
    let mut hex = String::with_capacity(64);
    for byte in hmac_sha256(key, parts) {
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}

/// Compares two byte strings in time that depends only on their lengths.
#[must_use]
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.ct_eq(b).into()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Reference values from Python's `hmac`, for keys below, at and above the block size.
    #[test]
    fn matches_an_independent_implementation() {
        let long = [b'y'; 100];
        let block = [b'x'; 64];
        for (key, expected) in [
            (
                &b"k"[..],
                "1b6ad1bc9bf48c52ce01939866d5877c6cc4e87ddad27e16673cb8c4964394a3",
            ),
            (
                &block[..],
                "913dab028814e1109c6f6212c7c0efe2437ad107b332d853e171db9e60ae5c67",
            ),
            (
                &long[..],
                "d8638e4bff27741c34510fdf535b80c7fe4237562acde84bcb8f651d7561d0b5",
            ),
        ] {
            assert_eq!(
                hmac_sha256_hex(key, &[b"1700000000", b".", br#"{"a":1}"#]),
                expected
            );
        }
    }

    #[test]
    fn comparison_rejects_other_content_and_length() {
        assert!(constant_time_eq(b"abc", b"abc"));
        assert!(!constant_time_eq(b"abc", b"abd"));
        assert!(!constant_time_eq(b"abc", b"ab"));
    }
}
