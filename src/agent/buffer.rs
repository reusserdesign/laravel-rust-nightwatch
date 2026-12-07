//! The buffer that joins the JSON arrays applications send into one `{"records":[...]}` document,
//! as the agent's `StreamBuffer` does.

#[derive(Debug, Default)]
pub(crate) struct StreamBuffer {
    pub(crate) threshold: usize,
    buffer: Vec<u8>,
    /// Drops every payload while the account is over its quota, as the agent's `NullBuffer` does.
    pub(crate) paused: bool,
}

impl StreamBuffer {
    pub(crate) fn new(threshold: usize) -> Self {
        Self {
            threshold,
            ..Self::default()
        }
    }

    pub(crate) fn write(&mut self, payload: &str) {
        if self.paused || payload.len() < 2 {
            return;
        }
        let input = &payload.as_bytes()[1..payload.len() - 1];
        if input.is_empty() {
            return;
        }
        if !self.buffer.is_empty() {
            self.buffer.push(b',');
        }
        self.buffer.extend_from_slice(input);
    }

    pub(crate) fn reached_threshold(&self) -> bool {
        !self.paused && self.buffer.len() >= self.threshold
    }

    /// Whether `payload`, without its brackets, would take the buffer past its threshold.
    pub(crate) fn will_exceed_threshold_with(&self, payload: &str) -> bool {
        !self.paused && self.buffer.len() + payload.len().saturating_sub(2) > self.threshold
    }

    pub(crate) fn pull(&mut self) -> Vec<u8> {
        let mut payload = Vec::with_capacity(self.buffer.len() + 14);
        payload.extend_from_slice(br#"{"records":["#);
        payload.append(&mut self.buffer);
        payload.extend_from_slice(b"]}");
        payload
    }

    pub(crate) fn is_not_empty(&self) -> bool {
        !self.paused && !self.buffer.is_empty()
    }

    pub(crate) fn flush(&mut self) {
        self.buffer.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn payloads_join_into_one_document() {
        let mut buffer = StreamBuffer::new(100);
        buffer.write(r#"[{"t":"a"}]"#);
        buffer.write("[]");
        buffer.write(r#"[{"t":"b"},{"t":"c"}]"#);
        assert!(buffer.is_not_empty());
        assert_eq!(
            String::from_utf8(buffer.pull()).unwrap(),
            r#"{"records":[{"t":"a"},{"t":"b"},{"t":"c"}]}"#
        );
        assert!(!buffer.is_not_empty());
    }

    #[test]
    fn the_threshold_counts_bytes() {
        let mut buffer = StreamBuffer::new(10);
        assert!(!buffer.will_exceed_threshold_with("[1234567890]"));
        assert!(buffer.will_exceed_threshold_with("[12345678901]"));
        buffer.write("[1234567890]");
        assert!(buffer.reached_threshold());
    }

    #[test]
    fn a_paused_buffer_keeps_nothing() {
        let mut buffer = StreamBuffer::new(10);
        buffer.paused = true;
        buffer.write(r#"[{"t":"a"}]"#);
        assert!(!buffer.is_not_empty());
        buffer.paused = false;
        assert!(!buffer.is_not_empty());
    }
}
