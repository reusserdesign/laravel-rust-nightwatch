//! The agent's output, written as the PHP agent writes it: `2026-12-04 10:00:00 [INFO] message`.

use std::io::Write as _;
use std::sync::Arc;
use std::time::Duration;

/// How much the agent writes, after `NIGHTWATCH_AGENT_LOG_LEVEL`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum LogLevel {
    /// Information and errors, the default.
    #[default]
    Info,
    /// Debugging lines too (`verbose`).
    Verbose,
    /// Errors only (`error`, or `--quiet`).
    Error,
    /// Nothing (`critical`, or `--silent`).
    Silent,
}

impl LogLevel {
    /// Reads `NIGHTWATCH_AGENT_LOG_LEVEL`: `verbose`, `error`, `critical`, or anything else for the
    /// default.
    #[must_use]
    pub fn parse(value: &str) -> Self {
        match value.trim().to_ascii_lowercase().as_str() {
            "verbose" => Self::Verbose,
            "error" => Self::Error,
            "critical" => Self::Silent,
            _ => Self::Info,
        }
    }
}

/// Which of the agent's streams a line goes to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Output {
    /// Information and debugging lines.
    Stdout,
    /// Errors.
    Stderr,
}

/// Where the agent writes its lines.
pub type Writer = Arc<dyn Fn(Output, &str) + Send + Sync>;

/// Writes to the process's standard output and standard error.
#[must_use]
pub fn standard() -> Writer {
    Arc::new(|output, line| {
        let _ = match output {
            Output::Stdout => writeln!(std::io::stdout(), "{line}"),
            Output::Stderr => writeln!(std::io::stderr(), "{line}"),
        };
    })
}

#[derive(Clone)]
pub(crate) struct Logger {
    pub(crate) level: LogLevel,
    pub(crate) writer: Writer,
}

impl Logger {
    fn write(&self, output: Output, label: &str, message: &str) {
        let now = jiff::ZonedDateTime::now().strftime("%Y-%m-%d %H:%M:%S");
        (self.writer)(output, &format!("{now} [{label}] {message}"));
    }

    pub(crate) fn debug(&self, message: &str) {
        if self.level == LogLevel::Verbose {
            self.write(Output::Stdout, "DEBUG", message);
        }
    }

    pub(crate) fn info(&self, message: &str) {
        if matches!(self.level, LogLevel::Info | LogLevel::Verbose) {
            self.write(Output::Stdout, "INFO", message);
        }
    }

    pub(crate) fn error(&self, message: &str) {
        if self.level != LogLevel::Silent {
            self.write(Output::Stderr, "ERROR", message);
        }
    }
}

/// A duration as the PHP agent's `round($duration, 3)` writes it, such as `0.012s`.
pub(crate) fn seconds(duration: Duration) -> String {
    let millis = (duration.as_secs_f64() * 1_000.0).round();
    format!("{}s", millis / 1_000.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn log_levels_are_read() {
        assert_eq!(LogLevel::parse("verbose"), LogLevel::Verbose);
        assert_eq!(LogLevel::parse("ERROR"), LogLevel::Error);
        assert_eq!(LogLevel::parse("critical"), LogLevel::Silent);
        assert_eq!(LogLevel::parse(""), LogLevel::Info);
    }

    #[test]
    fn durations_are_seconds_to_the_millisecond() {
        assert_eq!(seconds(Duration::from_micros(12_400)), "0.012s");
        assert_eq!(seconds(Duration::from_secs(1)), "1s");
        assert_eq!(seconds(Duration::from_millis(1_500)), "1.5s");
    }
}
