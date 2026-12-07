//! The package's settings, read from the environment variables that laravel/nightwatch's
//! `config/nightwatch.php` reads.

use std::path::PathBuf;
use std::time::Duration;

use laravel::config::Env;

use crate::hooks::Hooks;

/// The package's settings. The service provider reads them from the environment and keeps them as
/// a config section, so an application may change them in `with_config`:
///
/// ```no_run
/// use laravel::Application;
///
/// Application::configure().with_config(|config, _| {
///     config.section_mut::<laravel_nightwatch::Config>().sampling.requests = 0.1;
/// });
/// ```
#[derive(Clone)]
#[non_exhaustive]
pub struct Config {
    /// Turns Nightwatch on: `NIGHTWATCH_ENABLED`, `true` unless set.
    pub enabled: bool,
    /// The environment's token from Nightwatch: `NIGHTWATCH_TOKEN`.
    pub token: String,
    /// Names the deploy records belong to: `NIGHTWATCH_DEPLOY`, or `LARAVEL_CLOUD_DEPLOY_UUID`,
    /// `FORGE_DEPLOY_COMMIT`, or `VAPOR_COMMIT_HASH`.
    pub deployment: String,
    /// Names this machine: `NIGHTWATCH_SERVER`, or the hostname.
    pub server: String,
    /// Adds the source lines around each frame of an exception that is in the application:
    /// `NIGHTWATCH_CAPTURE_EXCEPTION_SOURCE_CODE`, `true` unless set.
    pub capture_exception_source_code: bool,
    /// Keeps the input of requests that fail with a `500`: `NIGHTWATCH_CAPTURE_REQUEST_PAYLOAD`,
    /// `false` unless set.
    pub capture_request_payload: bool,
    /// Input fields whose values are replaced by their length: `NIGHTWATCH_REDACT_PAYLOAD_FIELDS`,
    /// comma separated, `_token,password,password_confirmation` unless set.
    pub redact_payload_fields: Vec<String>,
    /// Request headers whose values are replaced by their length: `NIGHTWATCH_REDACT_HEADERS`,
    /// comma separated, `Authorization,Cookie,Proxy-Authorization,X-XSRF-TOKEN` unless set.
    pub redact_headers: Vec<String>,
    /// The share of each kind of execution to keep.
    pub sampling: SampleRates,
    /// Turns off kinds of records.
    pub filtering: Filtering,
    /// How the application reaches the local agent.
    pub ingest: Ingest,
    /// Nightwatch's address, which the agent and `nightwatch:deploy` use: `NIGHTWATCH_BASE_URL`,
    /// `https://nightwatch.laravel.com` unless set.
    pub base_url: String,
    /// `NIGHTWATCH_AGENT_LOG_LEVEL`: `verbose`, `error`, or `critical` for silent.
    pub agent_log_level: String,
    /// The application's base path, where a relative socket path is found.
    pub base_path: PathBuf,
    /// The hooks that reject or redact records before they are sent.
    pub hooks: Hooks,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("enabled", &self.enabled)
            .field("token", &if self.token.is_empty() { "" } else { "[redacted]" })
            .field("deployment", &self.deployment)
            .field("server", &self.server)
            .field("sampling", &self.sampling)
            .field("filtering", &self.filtering)
            .field("ingest", &self.ingest)
            .field("base_url", &self.base_url)
            .finish_non_exhaustive()
    }
}

/// The shares, from 0 to 1, of each kind of execution whose records are sent.
#[derive(Debug, Clone, Copy, PartialEq)]
#[non_exhaustive]
pub struct SampleRates {
    /// `NIGHTWATCH_REQUEST_SAMPLE_RATE`, 1 unless set.
    pub requests: f64,
    /// `NIGHTWATCH_COMMAND_SAMPLE_RATE`, 1 unless set.
    pub commands: f64,
    /// `NIGHTWATCH_EXCEPTION_SAMPLE_RATE`, 1 unless set: the share of unsampled executions that
    /// are sent anyway when they report an exception.
    pub exceptions: f64,
    /// `NIGHTWATCH_SCHEDULED_TASK_SAMPLE_RATE`, 1 unless set.
    pub scheduled_tasks: f64,
}

/// Turns off kinds of records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct Filtering {
    /// `NIGHTWATCH_IGNORE_CACHE_EVENTS`.
    pub ignore_cache_events: bool,
    /// `NIGHTWATCH_IGNORE_MAIL`.
    pub ignore_mail: bool,
    /// `NIGHTWATCH_IGNORE_NOTIFICATIONS`.
    pub ignore_notifications: bool,
    /// `NIGHTWATCH_IGNORE_OUTGOING_REQUESTS`.
    pub ignore_outgoing_requests: bool,
    /// `NIGHTWATCH_IGNORE_QUERIES`.
    pub ignore_queries: bool,
    /// The lowest level of log records sent: `NIGHTWATCH_LOG_LEVEL`, or else `LOG_LEVEL`'s.
    pub log_level: Level,
}

/// How the application reaches the local agent.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Ingest {
    /// Where the agent listens: `NIGHTWATCH_INGEST_URI`, `127.0.0.1:2407` unless set. A host and
    /// port, or a Unix domain socket written as `unix:///path/to/nightwatch.sock` or, relative to
    /// the application's base path, `unix:storage/nightwatch.sock`.
    pub uri: String,
    /// The permissions the agent gives a socket file: `NIGHTWATCH_INGEST_SOCKET_MODE` in octal,
    /// such as `660`. Unset, the socket gets the process's default permissions.
    pub socket_mode: Option<u32>,
    /// Limits waiting for the agent's answer: `NIGHTWATCH_INGEST_TIMEOUT` in seconds, 0.5 unless
    /// set.
    pub timeout: Duration,
    /// Limits connecting to the agent: `NIGHTWATCH_INGEST_CONNECTION_TIMEOUT` in seconds, 0.5
    /// unless set.
    pub connection_timeout: Duration,
    /// How many records an execution buffers before it sends them early:
    /// `NIGHTWATCH_INGEST_EVENT_BUFFER`, 500 unless set.
    pub event_buffer: usize,
}

/// A PSR-3 log level, as `NIGHTWATCH_LOG_LEVEL` names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Level {
    /// `debug`, and `tracing`'s `TRACE` and `DEBUG`.
    Debug,
    /// `info`, and `tracing`'s `INFO`.
    Info,
    /// `notice`, which `tracing` has no level for.
    Notice,
    /// `warning`, and `tracing`'s `WARN`.
    Warning,
    /// `error`, and `tracing`'s `ERROR`.
    Error,
    /// `critical`, which `tracing` has no level for.
    Critical,
    /// `alert`, which `tracing` has no level for.
    Alert,
    /// `emergency`, which `tracing` has no level for.
    Emergency,
}

impl Level {
    /// Reads a PSR-3 level name, or the global level of a `tracing` filter such as
    /// `info,laravel::cache=debug`.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        let global = value
            .split(',')
            .map(str::trim)
            .find(|directive| !directive.contains('='))?;
        Some(match global.to_ascii_lowercase().as_str() {
            "trace" | "debug" => Self::Debug,
            "info" => Self::Info,
            "notice" => Self::Notice,
            "warning" | "warn" => Self::Warning,
            "error" => Self::Error,
            "critical" => Self::Critical,
            "alert" => Self::Alert,
            "emergency" => Self::Emergency,
            "off" => Self::Emergency,
            _ => return None,
        })
    }

    /// The level of a `tracing` event.
    pub(crate) fn of(level: tracing::Level) -> Self {
        match level {
            tracing::Level::TRACE | tracing::Level::DEBUG => Self::Debug,
            tracing::Level::INFO => Self::Info,
            tracing::Level::WARN => Self::Warning,
            tracing::Level::ERROR => Self::Error,
        }
    }

    /// The level's PSR-3 name, as Monolog's `toPsrLogLevel` writes it.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Debug => "debug",
            Self::Info => "info",
            Self::Notice => "notice",
            Self::Warning => "warning",
            Self::Error => "error",
            Self::Critical => "critical",
            Self::Alert => "alert",
            Self::Emergency => "emergency",
        }
    }
}

impl Config {
    /// Reads the settings from the environment. `log_level` is the application's `LOG_LEVEL`,
    /// which `NIGHTWATCH_LOG_LEVEL` overrides.
    #[must_use]
    pub fn from_env(env: &Env, log_level: &str, base_path: PathBuf) -> Self {
        let text = |key: &str| env.get::<String>(key).unwrap_or_default();
        let or = |key: &str, default: &str| {
            let value = text(key);
            if value.is_empty() { default.to_owned() } else { value }
        };
        let boolean = |key: &str, default: bool| parse_bool(&text(key)).unwrap_or(default);
        let number = |key: &str, default: f64| text(key).trim().parse::<f64>().unwrap_or(default);
        let seconds = |key: &str| {
            let seconds = number(key, 0.5);
            Duration::try_from_secs_f64(seconds).unwrap_or(Duration::from_millis(500))
        };
        let server = match text("NIGHTWATCH_SERVER") {
            server if server.is_empty() => hostname(),
            server => server,
        };
        let deployment = [
            "NIGHTWATCH_DEPLOY",
            "LARAVEL_CLOUD_DEPLOY_UUID",
            "FORGE_DEPLOY_COMMIT",
            "VAPOR_COMMIT_HASH",
        ]
        .into_iter()
        .map(text)
        .find(|value| !value.is_empty())
        .unwrap_or_default();
        let log_level = Level::parse(&text("NIGHTWATCH_LOG_LEVEL"))
            .or_else(|| Level::parse(log_level))
            .unwrap_or(Level::Debug);

        Self {
            enabled: boolean("NIGHTWATCH_ENABLED", true),
            token: text("NIGHTWATCH_TOKEN"),
            deployment,
            server,
            capture_exception_source_code: boolean("NIGHTWATCH_CAPTURE_EXCEPTION_SOURCE_CODE", true),
            capture_request_payload: boolean("NIGHTWATCH_CAPTURE_REQUEST_PAYLOAD", false),
            redact_payload_fields: list(&or(
                "NIGHTWATCH_REDACT_PAYLOAD_FIELDS",
                "_token,password,password_confirmation",
            )),
            redact_headers: list(&or(
                "NIGHTWATCH_REDACT_HEADERS",
                "Authorization,Cookie,Proxy-Authorization,X-XSRF-TOKEN",
            )),
            sampling: SampleRates {
                requests: number("NIGHTWATCH_REQUEST_SAMPLE_RATE", 1.0),
                commands: number("NIGHTWATCH_COMMAND_SAMPLE_RATE", 1.0),
                exceptions: number("NIGHTWATCH_EXCEPTION_SAMPLE_RATE", 1.0),
                scheduled_tasks: number("NIGHTWATCH_SCHEDULED_TASK_SAMPLE_RATE", 1.0),
            },
            filtering: Filtering {
                ignore_cache_events: boolean("NIGHTWATCH_IGNORE_CACHE_EVENTS", false),
                ignore_mail: boolean("NIGHTWATCH_IGNORE_MAIL", false),
                ignore_notifications: boolean("NIGHTWATCH_IGNORE_NOTIFICATIONS", false),
                ignore_outgoing_requests: boolean("NIGHTWATCH_IGNORE_OUTGOING_REQUESTS", false),
                ignore_queries: boolean("NIGHTWATCH_IGNORE_QUERIES", false),
                log_level,
            },
            ingest: Ingest {
                uri: or("NIGHTWATCH_INGEST_URI", "127.0.0.1:2407"),
                socket_mode: crate::address::parse_mode(&text("NIGHTWATCH_INGEST_SOCKET_MODE")).ok(),
                timeout: seconds("NIGHTWATCH_INGEST_TIMEOUT"),
                connection_timeout: seconds("NIGHTWATCH_INGEST_CONNECTION_TIMEOUT"),
                event_buffer: text("NIGHTWATCH_INGEST_EVENT_BUFFER").trim().parse().unwrap_or(500),
            },
            base_url: or("NIGHTWATCH_BASE_URL", "https://nightwatch.laravel.com"),
            agent_log_level: text("NIGHTWATCH_AGENT_LOG_LEVEL"),
            base_path,
            hooks: Hooks::default(),
        }
    }
}

/// Reads a boolean as `filter_var(FILTER_VALIDATE_BOOLEAN)` and Laravel's `env()` do.
fn parse_bool(value: &str) -> Option<bool> {
    match value
        .trim()
        .trim_matches(|c| c == '(' || c == ')')
        .to_ascii_lowercase()
        .as_str()
    {
        "true" | "1" | "on" | "yes" => Some(true),
        "false" | "0" | "off" | "no" | "" => (!value.trim().is_empty()).then_some(false),
        _ => None,
    }
}

fn list(value: &str) -> Vec<String> {
    value
        .split(',')
        .map(str::trim)
        .filter(|item| !item.is_empty())
        .map(str::to_owned)
        .collect()
}

/// The machine's hostname, as PHP's `gethostname()` returns it.
pub(crate) fn hostname() -> String {
    #[cfg(unix)]
    {
        let mut buffer = [0_u8; 256];
        // SAFETY: the buffer is writable for its whole length, which is the length given.
        if unsafe { libc::gethostname(buffer.as_mut_ptr().cast(), buffer.len()) } == 0 {
            let end = buffer.iter().position(|byte| *byte == 0).unwrap_or(buffer.len());
            return String::from_utf8_lossy(&buffer[..end]).into_owned();
        }
    }

    std::env::var("HOSTNAME")
        .or_else(|_| std::env::var("COMPUTERNAME"))
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env(vars: &[(&str, &str)]) -> Env {
        let mut env = Env::default();
        env.set(vars.iter().map(|(k, v)| ((*k).to_owned(), (*v).to_owned())).collect());
        env
    }

    #[test]
    fn the_defaults_are_laravel_nightwatchs() {
        let config = Config::from_env(&env(&[("NIGHTWATCH_SERVER", "web-1")]), "info", PathBuf::new());
        assert!(config.enabled);
        assert_eq!(config.server, "web-1");
        assert!(config.capture_exception_source_code);
        assert!(!config.capture_request_payload);
        assert_eq!(
            config.redact_payload_fields,
            ["_token", "password", "password_confirmation"]
        );
        assert_eq!(
            config.redact_headers,
            ["Authorization", "Cookie", "Proxy-Authorization", "X-XSRF-TOKEN"]
        );
        assert_eq!(config.sampling.requests, 1.0);
        assert_eq!(config.filtering.log_level, Level::Info);
        assert_eq!(config.ingest.uri, "127.0.0.1:2407");
        assert_eq!(config.ingest.socket_mode, None);
        assert_eq!(config.ingest.timeout, Duration::from_millis(500));
        assert_eq!(config.ingest.connection_timeout, Duration::from_millis(500));
        assert_eq!(config.ingest.event_buffer, 500);
        assert_eq!(config.base_url, "https://nightwatch.laravel.com");
    }

    #[test]
    fn the_environment_changes_them() {
        let config = Config::from_env(
            &env(&[
                ("NIGHTWATCH_ENABLED", "false"),
                ("NIGHTWATCH_TOKEN", "secret"),
                ("FORGE_DEPLOY_COMMIT", "abc123"),
                ("NIGHTWATCH_CAPTURE_REQUEST_PAYLOAD", "true"),
                ("NIGHTWATCH_REDACT_HEADERS", "X-Secret, Cookie"),
                ("NIGHTWATCH_REQUEST_SAMPLE_RATE", "0.25"),
                ("NIGHTWATCH_EXCEPTION_SAMPLE_RATE", "0"),
                ("NIGHTWATCH_IGNORE_QUERIES", "1"),
                ("NIGHTWATCH_LOG_LEVEL", "warning"),
                ("NIGHTWATCH_INGEST_URI", "unix:storage/nightwatch.sock"),
                ("NIGHTWATCH_INGEST_SOCKET_MODE", "660"),
                ("NIGHTWATCH_INGEST_TIMEOUT", "2"),
                ("NIGHTWATCH_INGEST_EVENT_BUFFER", "10"),
                ("NIGHTWATCH_BASE_URL", "http://localhost:8080"),
            ]),
            "debug",
            PathBuf::from("/app"),
        );
        assert!(!config.enabled);
        assert_eq!(config.token, "secret");
        assert_eq!(config.deployment, "abc123");
        assert!(config.capture_request_payload);
        assert_eq!(config.redact_headers, ["X-Secret", "Cookie"]);
        assert_eq!(config.sampling.requests, 0.25);
        assert_eq!(config.sampling.exceptions, 0.0);
        assert!(config.filtering.ignore_queries);
        assert_eq!(config.filtering.log_level, Level::Warning);
        assert_eq!(config.ingest.uri, "unix:storage/nightwatch.sock");
        assert_eq!(config.ingest.socket_mode, Some(0o660));
        assert_eq!(config.ingest.timeout, Duration::from_secs(2));
        assert_eq!(config.ingest.event_buffer, 10);
        assert_eq!(config.base_url, "http://localhost:8080");
    }

    #[test]
    fn levels_are_psr_levels() {
        assert_eq!(Level::parse("info,laravel::cache=debug"), Some(Level::Info));
        assert_eq!(Level::parse("laravel::cache=debug"), None);
        assert_eq!(Level::parse("WARN"), Some(Level::Warning));
        assert_eq!(Level::parse("notice"), Some(Level::Notice));
        assert_eq!(Level::parse("nonsense"), None);
        assert_eq!(Level::of(tracing::Level::TRACE), Level::Debug);
        assert_eq!(Level::of(tracing::Level::WARN).as_str(), "warning");
        assert!(Level::Error > Level::Warning);
    }
}
