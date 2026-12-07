//! The records Nightwatch receives, which serialize with the keys and in the order that
//! laravel/nightwatch's sensors write them.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::{Serialize, Serializer};

/// A Unix time in seconds with microseconds, which encodes as PHP's `microtime(true)` does with
/// `JSON_PRESERVE_ZERO_FRACTION`.
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd)]
pub(crate) struct Timestamp(pub(crate) f64);

impl Timestamp {
    pub(crate) fn of(time: SystemTime) -> Self {
        let micros = time.duration_since(UNIX_EPOCH).unwrap_or_default().as_micros();
        #[expect(
            clippy::cast_precision_loss,
            reason = "microseconds since 1970 fit in a double's 53 bits"
        )]
        Self(micros as f64 / 1_000_000.0)
    }

    pub(crate) fn now() -> Self {
        Self::of(SystemTime::now())
    }
}

impl Serialize for Timestamp {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_f64(self.0)
    }
}

/// Returns `duration` in whole microseconds, the unit of every duration Nightwatch records.
pub(crate) fn micros(duration: Duration) -> u64 {
    u64::try_from((duration.as_nanos() + 500) / 1_000).unwrap_or(u64::MAX)
}

/// Text limits, as laravel/nightwatch's `Types\Str` restricts strings to the sizes of MySQL's text
/// columns.
pub(crate) const TINY_TEXT: usize = 255;
pub(crate) const TEXT: usize = 65_535;
pub(crate) const MEDIUM_TEXT: usize = 16_777_215;

/// Cuts `value` to at most `length` bytes, as PHP's `substr` does. A character cut in half
/// becomes U+FFFD, as `json_encode` with `JSON_INVALID_UTF8_SUBSTITUTE` writes it.
pub(crate) fn restrict(value: &str, length: usize) -> String {
    if value.len() <= length {
        return value.to_owned();
    }

    String::from_utf8_lossy(&value.as_bytes()[..length]).into_owned()
}

/// Encodes `value` as PHP's `json_encode` does with the flags Nightwatch passes: slashes and
/// Unicode unescaped.
pub(crate) fn encode(value: &impl Serialize) -> serde_json::Result<String> {
    serde_json::to_string(value)
}

/// What an execution counts of the work it did.
#[derive(Debug, Clone, Default, Serialize)]
pub(crate) struct Counters {
    pub exceptions: u64,
    pub logs: u64,
    pub queries: u64,
    pub lazy_loads: u64,
    pub jobs_queued: u64,
    pub mail: u64,
    pub notifications: u64,
    pub outgoing_requests: u64,
    pub files_read: u64,
    pub files_written: u64,
    pub cache_events: u64,
    pub hydrated_models: u64,
    pub peak_memory_usage: u64,
    pub exception_preview: String,
    pub context: String,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct RequestRecord {
    pub v: u8,
    pub t: &'static str,
    pub timestamp: Timestamp,
    pub deploy: String,
    pub server: String,
    pub _group: String,
    pub trace_id: String,
    pub user: String,
    pub method: String,
    pub url: String,
    pub route_name: String,
    pub route_methods: Vec<String>,
    pub route_domain: String,
    pub route_path: String,
    pub route_action: String,
    pub ip: String,
    pub duration: u64,
    pub status_code: u16,
    pub request_size: u64,
    pub response_size: u64,
    pub bootstrap: u64,
    pub before_middleware: u64,
    pub action: u64,
    pub render: u64,
    pub after_middleware: u64,
    pub sending: u64,
    pub terminating: u64,
    #[serde(flatten)]
    pub counters: Counters,
    pub headers: String,
    pub payload: String,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct CommandRecord {
    pub v: u8,
    pub t: &'static str,
    pub timestamp: Timestamp,
    pub deploy: String,
    pub server: String,
    pub _group: String,
    pub trace_id: String,
    pub class: String,
    pub name: String,
    pub command: String,
    pub exit_code: u8,
    pub duration: u64,
    pub bootstrap: u64,
    pub action: u64,
    pub terminating: u64,
    #[serde(flatten)]
    pub counters: Counters,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct JobAttemptRecord {
    pub v: u8,
    pub t: &'static str,
    pub timestamp: Timestamp,
    pub deploy: String,
    pub server: String,
    pub _group: String,
    pub trace_id: String,
    pub user: String,
    pub job_id: String,
    pub attempt_id: String,
    pub attempt: u32,
    pub name: String,
    pub connection: String,
    pub queue: String,
    pub status: &'static str,
    pub duration: u64,
    #[serde(flatten)]
    pub counters: Counters,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct ScheduledTaskRecord {
    pub v: u8,
    pub t: &'static str,
    pub timestamp: Timestamp,
    pub deploy: String,
    pub server: String,
    pub _group: String,
    pub trace_id: String,
    pub name: String,
    pub cron: String,
    pub timezone: String,
    pub repeat_seconds: u64,
    pub without_overlapping: bool,
    pub on_one_server: bool,
    pub run_in_background: bool,
    pub even_in_maintenance_mode: bool,
    pub status: &'static str,
    pub duration: u64,
    #[serde(flatten)]
    pub counters: Counters,
}

/// The fields every record of work inside an execution carries, after its type and timestamp.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct ExecutionFields {
    pub deploy: String,
    pub server: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub _group: Option<String>,
    pub trace_id: String,
    pub execution_source: &'static str,
    pub execution_id: String,
    pub execution_preview: String,
    pub execution_stage: &'static str,
    pub user: String,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct QueryRecord {
    pub v: u8,
    pub t: &'static str,
    pub timestamp: Timestamp,
    #[serde(flatten)]
    pub fields: ExecutionFields,
    pub sql: String,
    pub file: String,
    pub line: u32,
    pub duration: u64,
    pub connection: String,
    pub connection_type: String,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct CacheEventRecord {
    pub v: u8,
    pub t: &'static str,
    pub timestamp: Timestamp,
    #[serde(flatten)]
    pub fields: ExecutionFields,
    pub store: String,
    pub key: String,
    #[serde(rename = "type")]
    pub kind: String,
    pub duration: u64,
    pub ttl: u64,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct ExceptionRecord {
    pub v: u8,
    pub t: &'static str,
    pub timestamp: Timestamp,
    #[serde(flatten)]
    pub fields: ExecutionFields,
    pub class: String,
    pub file: String,
    pub line: u32,
    pub message: String,
    pub code: String,
    pub trace: String,
    pub handled: bool,
    pub php_version: String,
    pub laravel_version: String,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct LogRecord {
    pub v: u8,
    pub t: &'static str,
    pub timestamp: Timestamp,
    #[serde(flatten)]
    pub fields: ExecutionFields,
    pub level: String,
    pub message: String,
    pub context: String,
    pub extra: String,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct MailRecord {
    pub v: u8,
    pub t: &'static str,
    pub timestamp: Timestamp,
    #[serde(flatten)]
    pub fields: ExecutionFields,
    pub mailer: String,
    pub class: String,
    pub subject: String,
    pub to: u64,
    pub cc: u64,
    pub bcc: u64,
    pub attachments: u64,
    pub duration: u64,
    pub failed: bool,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct NotificationRecord {
    pub v: u8,
    pub t: &'static str,
    pub timestamp: Timestamp,
    #[serde(flatten)]
    pub fields: ExecutionFields,
    pub channel: String,
    pub class: String,
    pub duration: u64,
    pub failed: bool,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct OutgoingRequestRecord {
    pub v: u8,
    pub t: &'static str,
    pub timestamp: Timestamp,
    #[serde(flatten)]
    pub fields: ExecutionFields,
    pub host: String,
    pub method: String,
    pub url: String,
    pub duration: u64,
    pub request_size: u64,
    pub response_size: u64,
    pub status_code: u16,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct QueuedJobRecord {
    pub v: u8,
    pub t: &'static str,
    pub timestamp: Timestamp,
    #[serde(flatten)]
    pub fields: ExecutionFields,
    pub job_id: String,
    pub name: String,
    pub connection: String,
    pub queue: String,
    pub duration: u64,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct UserRecord {
    pub v: u8,
    pub t: &'static str,
    pub timestamp: Timestamp,
    pub id: String,
    pub name: String,
    pub username: String,
}

/// A record of any type, as it's sent.
#[derive(Debug, Clone, Serialize)]
#[serde(untagged)]
pub(crate) enum Record {
    Request(Box<RequestRecord>),
    Command(Box<CommandRecord>),
    JobAttempt(Box<JobAttemptRecord>),
    ScheduledTask(Box<ScheduledTaskRecord>),
    #[cfg_attr(
        not(feature = "database"),
        expect(dead_code, reason = "queries are recorded with the database feature")
    )]
    Query(Box<QueryRecord>),
    CacheEvent(Box<CacheEventRecord>),
    Exception(Box<ExceptionRecord>),
    Log(Box<LogRecord>),
    Mail(Box<MailRecord>),
    Notification(Box<NotificationRecord>),
    OutgoingRequest(Box<OutgoingRequestRecord>),
    QueuedJob(Box<QueuedJobRecord>),
    User(Box<UserRecord>),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamps_keep_their_fraction() {
        let whole = Timestamp::of(UNIX_EPOCH + Duration::from_secs(1_733_400_000));
        assert_eq!(encode(&whole).unwrap(), "1733400000.0");
        let fraction = Timestamp::of(UNIX_EPOCH + Duration::from_micros(1_733_400_000_123_456));
        assert_eq!(encode(&fraction).unwrap(), "1733400000.123456");
    }

    #[test]
    fn slashes_and_unicode_are_left_alone() {
        assert_eq!(
            encode(&"https://example.com/<b>café</b>").unwrap(),
            r#""https://example.com/<b>café</b>""#
        );
    }

    #[test]
    fn text_is_cut_to_its_limit_in_bytes() {
        assert_eq!(restrict("abcdef", 3), "abc");
        assert_eq!(restrict("abc", 3), "abc");
        assert_eq!(restrict("aé", 2), "a\u{fffd}");
    }

    #[test]
    fn durations_are_whole_microseconds() {
        assert_eq!(micros(Duration::from_nanos(1_499)), 1);
        assert_eq!(micros(Duration::from_nanos(1_500)), 2);
        assert_eq!(micros(Duration::from_millis(3)), 3_000);
    }

    #[test]
    fn execution_records_keep_laravel_nightwatchs_field_order() {
        let record = QueryRecord {
            v: 1,
            t: "query",
            timestamp: Timestamp(1.5),
            fields: ExecutionFields {
                deploy: "v1".into(),
                server: "web-1".into(),
                _group: Some("g".into()),
                trace_id: "t".into(),
                execution_source: "request",
                execution_id: "e".into(),
                execution_preview: "GET /".into(),
                execution_stage: "action",
                user: "1".into(),
            },
            sql: "select 1".into(),
            file: "src/main.rs".into(),
            line: 3,
            duration: 10,
            connection: "sqlite".into(),
            connection_type: "read".into(),
        };
        assert_eq!(
            encode(&record).unwrap(),
            concat!(
                r#"{"v":1,"t":"query","timestamp":1.5,"deploy":"v1","server":"web-1","_group":"g","trace_id":"t","#,
                r#""execution_source":"request","execution_id":"e","execution_preview":"GET /","execution_stage":"action","#,
                r#""user":"1","sql":"select 1","file":"src/main.rs","line":3,"duration":10,"connection":"sqlite","#,
                r#""connection_type":"read"}"#
            )
        );
    }
}
