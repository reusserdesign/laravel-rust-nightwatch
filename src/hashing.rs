//! The hashes and identifiers Nightwatch uses: the xxh128 hex digest PHP's `hash('xxh128', ...)`
//! returns, the short token hash that pairs an application with its agent, and version 4 UUIDs.

/// Returns the lowercase hex XXH3 128-bit digest of `value`, exactly as PHP's
/// `hash('xxh128', $value)` does: the high 64 bits, then the low.
#[must_use]
pub fn xxh128(value: &str) -> String {
    format!("{:032x}", xxhash_rust::xxh3::xxh3_128(value.as_bytes()))
}

/// Returns the first seven characters of the token's xxh128 digest, which the application sends
/// with every payload so the agent can tell that both use the same `NIGHTWATCH_TOKEN`.
#[must_use]
pub fn token_hash(token: &str) -> String {
    let mut hash = xxh128(token);
    hash.truncate(7);
    hash
}

/// Returns a random version 4 UUID, as Ramsey's `Uuid::uuid4` does.
#[must_use]
pub(crate) fn uuid() -> String {
    uuid::Uuid::new_v4().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    // The digests are PHP's: php -r 'echo hash("xxh128", "...");'
    #[test]
    fn xxh128_matches_php() {
        assert_eq!(xxh128(""), "99aa06d3014798d86001c324468d497f");
        assert_eq!(xxh128("abc"), "06b05ab6733a618578af5f94892f3950");
    }

    #[test]
    fn the_token_hash_is_seven_characters() {
        assert_eq!(token_hash(""), "99aa06d");
        assert_eq!(token_hash("abc"), "06b05ab");
    }

    #[test]
    fn uuids_are_version_4() {
        let (a, b) = (uuid(), uuid());
        assert_ne!(a, b);
        assert_eq!(a.len(), 36);
        assert_eq!(&a[14..15], "4");
        assert!(matches!(&a[19..20], "8" | "9" | "a" | "b"));
    }
}
