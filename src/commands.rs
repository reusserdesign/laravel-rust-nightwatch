//! Command records.

use std::sync::Arc;
use std::time::SystemTime;

use crate::core::{Core, milliseconds};
use crate::execution::{Execution, Stage};
use crate::hashing::xxh128;
use crate::hooks::Command;
use crate::layer::{Fields, Value, serialized_context};
use crate::records::{CommandRecord, Record, Timestamp, micros};

/// Records a command from the console's `Command finished` line and sends its records, as
/// `CommandSensor` does.
pub(crate) fn finish_command(execution: &Arc<Execution>, fields: &Fields) {
    let core = Arc::clone(&execution.core);
    let duration = milliseconds(fields.get("duration_ms").map_or(0.0, Value::number));
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "clamped to an exit code"
    )]
    let exit_code = fields.get("exit_code").map_or(0.0, Value::number).clamp(0.0, 255.0) as u8;
    if exit_code != 0 {
        execution.fail_with(None);
    }
    let name = execution.state().name.clone();
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let line = if arguments.contains(&name) {
        arguments.join(" ")
    } else {
        name.clone()
    };
    let mut command = Command {
        class: name.clone(),
        name,
        command: line,
        exit_code,
        duration,
    };
    for redact in &core.config.hooks.redact_commands {
        Core::ignoring(execution, || redact(&mut command));
    }

    let started = SystemTime::now().checked_sub(duration).unwrap_or_else(SystemTime::now);
    execution.enter(Stage::End);
    let mut counters = execution.counters();
    counters.context = serialized_context();
    execution.write(Box::new(move |execution| {
        Some(Record::Command(Box::new(CommandRecord {
            v: 1,
            t: "command",
            timestamp: Timestamp::of(started),
            deploy: execution.core.deploy.clone(),
            server: execution.core.server.clone(),
            _group: xxh128(&command.name),
            trace_id: execution.trace.clone(),
            class: command.class,
            name: command.name,
            command: command.command,
            exit_code: command.exit_code,
            duration: micros(command.duration),
            bootstrap: 0,
            action: micros(command.duration),
            terminating: 0,
            counters,
        })))
    }));
    execution.finish();
}
