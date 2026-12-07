//! The framing the application and the Nightwatch agent speak over their local connection, as
//! laravel/nightwatch's `Payload` classes do:
//!
//! ```text
//! <length>:v1:<token hash>:<body>
//! ```
//!
//! where the length counts every byte after the first colon. The agent answers a complete payload
//! with `2:OK` and closes the connection.

/// The payload version the agent accepts. An agent that receives another version stops, so a
/// deploy that changes it restarts the agent.
pub const VERSION: &str = "v1";

/// The agent's answer to a complete payload.
pub const ACK: &str = "2:OK";

/// The body `nightwatch:status` sends to check that the agent is up.
pub const PING: &str = "PING";

/// Returns `body` framed for the agent, for the token hash.
#[must_use]
pub fn frame(token_hash: &str, body: &str) -> Vec<u8> {
    let length = VERSION.len() + 1 + token_hash.len() + 1 + body.len();

    format!("{length}:{VERSION}:{token_hash}:{body}").into_bytes()
}

/// A payload the agent reads in chunks, as the agent's `Payload` does.
#[derive(Debug, Clone, Default)]
pub struct Payload {
    /// The body once the header has been read, or the bytes read so far before it.
    pub value: Vec<u8>,
    /// The header's version.
    pub version: String,
    /// The header's token hash.
    pub token_hash: String,
    /// The header's length, or `None` before the header is read.
    pub length: Option<usize>,
    /// Whether every byte the header announced has arrived.
    pub complete: bool,
}

impl Payload {
    /// Adds a chunk read from the connection.
    pub fn append(&mut self, chunk: &[u8]) {
        self.value.extend_from_slice(chunk);
        if self.length.is_none() {
            let mut colons = self
                .value
                .iter()
                .enumerate()
                .filter(|(_, byte)| **byte == b':')
                .map(|(index, _)| index);
            let (Some(first), Some(second), Some(third)) = (colons.next(), colons.next(), colons.next()) else {
                return;
            };
            let length = std::str::from_utf8(&self.value[..first])
                .ok()
                .and_then(|length| length.parse().ok())
                .unwrap_or(0);
            self.version = String::from_utf8_lossy(&self.value[first + 1..second]).into_owned();
            self.token_hash = String::from_utf8_lossy(&self.value[second + 1..third]).into_owned();
            self.value.drain(..=third);
            self.length = Some(length);
        }
        self.complete = self.length == Some(self.version.len() + 1 + self.token_hash.len() + 1 + self.value.len());
    }

    /// Whether the payload has the version the agent accepts.
    #[must_use]
    pub fn version_is_valid(&self) -> bool {
        self.version == VERSION
    }

    /// The body as text.
    #[must_use]
    pub fn body(&self) -> String {
        String::from_utf8_lossy(&self.value).into_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_length_counts_everything_after_itself() {
        assert_eq!(frame("abc1234", "[]"), b"13:v1:abc1234:[]");
        assert_eq!(frame("abc1234", "PING"), b"15:v1:abc1234:PING");
    }

    #[test]
    fn a_payload_is_read_in_chunks() {
        let framed = frame("abc1234", r#"[{"t":"request","url":"https://example.com/a:b"}]"#);
        let mut payload = Payload::default();
        for chunk in framed.chunks(3) {
            assert!(!payload.complete);
            payload.append(chunk);
        }
        assert!(payload.complete);
        assert!(payload.version_is_valid());
        assert_eq!(payload.token_hash, "abc1234");
        assert_eq!(payload.body(), r#"[{"t":"request","url":"https://example.com/a:b"}]"#);
    }

    #[test]
    fn a_payload_without_a_header_is_incomplete() {
        let mut payload = Payload::default();
        payload.append(b"12:v1");
        assert!(!payload.complete);
        assert_eq!(payload.length, None);
    }

    #[test]
    fn a_payload_of_another_version_is_complete_but_invalid() {
        let mut payload = Payload::default();
        payload.append(b"13:v2:abc1234:[]");
        assert!(payload.complete);
        assert!(!payload.version_is_valid());
    }

    #[test]
    fn a_body_longer_than_announced_is_incomplete() {
        let mut payload = Payload::default();
        payload.append(b"13:v1:abc1234:[1]");
        assert!(!payload.complete);
    }
}
