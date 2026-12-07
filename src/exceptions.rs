//! Exception records, from the errors the application reports.

use std::fmt::Write as _;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::SystemTime;

use serde::Serialize;

use crate::core::Core;
use crate::execution::{Execution, Reported};
use crate::hashing::xxh128;
use crate::hooks::Exception;
use crate::records::{ExceptionRecord, MEDIUM_TEXT, Record, TEXT, Timestamp, encode, restrict};

/// The Rust version the application was built with, which fills the `php_version` field.
const RUST_VERSION: &str = env!("NIGHTWATCH_RUSTC_VERSION");

/// Records an error the application reported, as `Core::report` does: an unsampled execution is
/// sampled again at the exception rate. The exception counts as handled unless the execution
/// fails with it.
pub(crate) fn record(execution: &Arc<Execution>, error: &laravel::Error) {
    let core = Arc::clone(&execution.core);
    if execution.is_paused() {
        return;
    }
    if !execution.is_sampling() {
        execution.sample(core.config.sampling.exceptions);
    }

    let at = SystemTime::now();
    let (mut exception, frames) = describe(&core, error);
    for redact in &core.config.hooks.redact_exceptions {
        Core::ignoring(execution, || redact(&mut exception));
    }
    let trace = serialize_trace(&core, &exception, &frames);
    let reported = Arc::new(Reported {
        handled: std::sync::atomic::AtomicBool::new(true),
        message: exception.message.clone(),
    });
    let stage = execution.stage();
    {
        let mut state = execution.state();
        state.count.exceptions += 1;
        state.reported.push(Arc::clone(&reported));
        let excess = state.reported.len().saturating_sub(50);
        state.reported.drain(..excess);
    }

    let group = xxh128(&format!(
        "{},{},{},{}",
        exception.class, exception.code, exception.file, exception.line
    ));
    let timestamp = Timestamp::of(at);
    execution.write(Box::new(move |execution| {
        Some(Record::Exception(Box::new(ExceptionRecord {
            v: 3,
            t: "exception",
            timestamp,
            fields: execution.fields(Some(group), stage),
            class: restrict(&exception.class, TEXT),
            file: restrict(&exception.file, TEXT),
            line: exception.line,
            message: restrict(&exception.message, TEXT),
            code: restrict(&exception.code, TEXT),
            trace: restrict(&trace, MEDIUM_TEXT),
            handled: exception.handled && reported.handled.load(Ordering::Relaxed),
            php_version: RUST_VERSION.to_owned(),
            laravel_version: laravel::VERSION.to_owned(),
        })))
    }));
}

/// One frame of a backtrace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Frame {
    pub(crate) function: String,
    pub(crate) file: String,
    pub(crate) line: u32,
}

/// The exception's class, message, and location, and the frames of its backtrace when the
/// error captured one.
fn describe(core: &Core, error: &laravel::Error) -> (Exception, Vec<Frame>) {
    let mut message = error.to_string();
    let mut location = error
        .location()
        .map(|location| (location.file().to_owned(), location.line()));
    // A panic's message starts with where it happened: `panic at src/main.rs:3:9: the message`.
    if let Some(rest) = message.strip_prefix("panic at ")
        && let Some((at, text)) = rest.split_once(": ")
    {
        let mut parts = at.rsplitn(3, ':');
        let (_column, line, file) = (parts.next(), parts.next(), parts.next());
        if let (Some(file), Some(line)) = (file, line.and_then(|line| line.parse().ok())) {
            location.get_or_insert((file.to_owned(), line));
            message = text.to_owned();
        }
    } else if let Some(rest) = message.strip_prefix("panic: ") {
        message = rest.to_owned();
    }
    let frames = error
        .backtrace()
        .map(|trace| parse_backtrace(&trace.to_string()))
        .unwrap_or_default();
    let (file, line) = location
        .or_else(|| {
            frames
                .iter()
                .find(|frame| is_application_file(core, &frame.file))
                .or_else(|| frames.first())
                .map(|frame| (frame.file.clone(), frame.line))
        })
        .unwrap_or_default();

    (
        Exception {
            class: error.type_name().to_owned(),
            message,
            code: "0".to_owned(),
            file: normalize_file(core, &file),
            line,
            handled: true,
        },
        frames,
    )
}

/// Reads a backtrace as `std::backtrace::Backtrace` writes it, leaving out the frames of the
/// standard library, the runtime, and this package.
pub(crate) fn parse_backtrace(trace: &str) -> Vec<Frame> {
    let mut frames = Vec::new();
    let mut lines = trace.lines().peekable();
    while let Some(line) = lines.next() {
        let Some((number, function)) = line.trim().split_once(": ") else {
            continue;
        };
        if number.parse::<usize>().is_err() {
            continue;
        }
        let mut frame = Frame {
            function: function.trim().to_owned(),
            file: String::new(),
            line: 0,
        };
        if let Some(at) = lines.peek().and_then(|next| next.trim().strip_prefix("at ")) {
            let mut parts = at.rsplitn(3, ':');
            let (_column, line, file) = (parts.next(), parts.next(), parts.next());
            if let (Some(file), Some(line)) = (file, line.and_then(|line| line.parse().ok())) {
                frame.file = file.to_owned();
                frame.line = line;
            }
            lines.next();
        }
        let skipped = [
            "std::",
            "core::",
            "alloc::",
            "tokio::",
            "laravel_nightwatch::",
            "__rust",
            "<",
        ]
        .iter()
        .any(|prefix| frame.function.starts_with(prefix))
            || frame.file.starts_with("/rustc/");
        if !skipped {
            frames.push(frame);
        }
    }

    frames
}

/// Whether `file` is in the application's own code, rather than a dependency's.
fn is_application_file(core: &Core, file: &str) -> bool {
    if file.is_empty() || file.contains("/registry/src/") || file.contains("/git/checkouts/") {
        return false;
    }
    let base = core.config.base_path.to_string_lossy();
    Path::new(file).is_relative() || (!base.is_empty() && file.starts_with(&format!("{base}/")))
}

/// `file` relative to the application's base path, and a dependency's from its crate's directory.
fn normalize_file(core: &Core, file: &str) -> String {
    let base = core.config.base_path.to_string_lossy();
    if !base.is_empty()
        && let Some(relative) = file.strip_prefix(&format!("{base}/"))
    {
        return relative.to_owned();
    }

    source_path(file).to_owned()
}

/// A source file's path, from its crate's directory for a dependency, as Laravel writes an
/// error's location.
pub(crate) fn source_path(file: &str) -> &str {
    if let Some((_, path)) = file.split_once("/registry/src/") {
        return path.split_once('/').map_or(path, |(_, crate_path)| crate_path);
    }

    file.split_once("/git/checkouts/").map_or(file, |(_, path)| path)
}

/// Encodes the trace as `ExceptionSensor` does: the failure's location first, then each frame,
/// with the source around frames in the application when source capture is on.
fn serialize_trace(core: &Core, exception: &Exception, frames: &[Frame]) -> String {
    #[derive(Serialize)]
    struct TraceFrame {
        file: String,
        source: String,
        code: Option<serde_json::Value>,
    }

    let mut captured = 0;
    let mut code = |file: &str, line: u32| {
        if !core.config.capture_exception_source_code || captured >= 10 || line == 0 || !is_application_file(core, file)
        {
            return None;
        }
        let path = if Path::new(file).is_relative() {
            core.config.base_path.join(file)
        } else {
            Path::new(file).to_path_buf()
        };
        let excerpt = source_excerpt(&path, line, 5)?;
        captured += 1;
        Some(excerpt)
    };
    let location = |file: &str, line: u32| {
        let file = normalize_file(core, file);
        if line > 0 { format!("{file}:{line}") } else { file }
    };

    let mut trace = vec![TraceFrame {
        file: location(&exception.file, exception.line),
        source: String::new(),
        code: code(&exception.file, exception.line),
    }];
    for frame in frames {
        trace.push(TraceFrame {
            file: location(&frame.file, frame.line),
            source: format!("{}()", frame.function),
            code: code(&frame.file, frame.line),
        });
    }

    encode(&trace).unwrap_or_else(|_| "[]".to_owned())
}

/// The lines around `line`, as a JSON object keyed by line number, in order.
fn source_excerpt(path: &Path, line: u32, context: u32) -> Option<serde_json::Value> {
    let source = std::fs::read_to_string(path).ok()?;
    let first = line.saturating_sub(context).max(1);
    let mut excerpt = serde_json::Map::new();
    for (number, text) in (1_u32..).zip(source.lines()) {
        if number > line + context {
            break;
        }
        if number >= first {
            let mut key = String::new();
            let _ = write!(key, "{number}");
            excerpt.insert(key, serde_json::Value::String(text.trim_end_matches('\r').to_owned()));
        }
    }

    (!excerpt.is_empty()).then_some(serde_json::Value::Object(excerpt))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_backtrace_is_read_without_the_runtimes_frames() {
        let trace = "   0: std::backtrace::Backtrace::create\n             at /rustc/abc/library/std/src/backtrace.rs:331:13\n   1: app::orders::show\n             at ./src/orders.rs:42:9\n   2: tokio::runtime::task::raw::poll\n             at /home/u/.cargo/registry/src/index.crates.io-1/tokio-1.0.0/src/runtime/task/raw.rs:1:1\n   3: main\n";
        assert_eq!(
            parse_backtrace(trace),
            [
                Frame {
                    function: "app::orders::show".into(),
                    file: "./src/orders.rs".into(),
                    line: 42
                },
                Frame {
                    function: "main".into(),
                    file: String::new(),
                    line: 0
                },
            ]
        );
    }

    #[test]
    fn source_excerpts_are_keyed_by_line() {
        let dir = std::env::temp_dir().join(format!("nightwatch-{}", crate::hashing::uuid()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("source.rs");
        std::fs::write(&file, "one\ntwo\nthree\nfour\n").unwrap();
        let excerpt = source_excerpt(&file, 2, 1).unwrap();
        assert_eq!(excerpt.to_string(), r#"{"1":"one","2":"two","3":"three"}"#);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
