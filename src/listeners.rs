//! The framework events that become records: job attempts, scheduled tasks, reported errors, and
//! queries.

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use laravel::event::Event;
use laravel::queue::events::{JobFailed, JobOutcome, JobProcessed};
use laravel::schedule::TaskInfo;
use laravel::schedule::events::{ScheduledTaskFailed, ScheduledTaskFinished, ScheduledTaskSkipped};

use crate::core::Core;
use crate::execution::{Execution, Source};
use crate::hashing::xxh128;
use crate::layer::{current_execution, serialized_context};
use crate::records::{JobAttemptRecord, Record, ScheduledTaskRecord, Timestamp, micros};

/// Records a job attempt once the worker finishes it, and sends the attempt's records, as
/// `JobAttemptSensor` does.
pub(crate) async fn job_processed(event: Event<JobProcessed>) {
    let Some(execution) = current_execution().filter(|execution| execution.source == Source::Job) else {
        return;
    };
    let status = match event.outcome {
        JobOutcome::Released => "released",
        JobOutcome::Retrying => "released",
        JobOutcome::Failed => "failed",
        _ => "processed",
    };
    if matches!(event.outcome, JobOutcome::Retrying | JobOutcome::Failed) {
        execution.fail_with(None);
    }
    let duration: Duration = event.duration.into();
    let started = SystemTime::now().checked_sub(duration).unwrap_or_else(SystemTime::now);
    let mut counters = execution.counters();
    counters.context = serialized_context();
    let job = event.job.clone();
    let core = Arc::clone(&execution.core);
    execution.write(Box::new(move |execution| {
        Some(Record::JobAttempt(Box::new(JobAttemptRecord {
            v: 1,
            t: "job-attempt",
            timestamp: Timestamp::of(started),
            deploy: core.deploy.clone(),
            server: core.server.clone(),
            _group: xxh128(&job.name),
            trace_id: execution.trace.clone(),
            user: execution.state().user_id.clone(),
            job_id: job.id.to_string(),
            attempt_id: execution.id.clone(),
            attempt: job.attempt,
            name: job.name,
            connection: job.connection,
            queue: job.queue,
            status,
            duration: micros(duration),
            counters,
        })))
    }));
    execution.finish();
}

/// Marks the exception a job failed with for good as unhandled.
pub(crate) async fn job_failed(event: Event<JobFailed>) {
    if let Some(execution) = current_execution().filter(|execution| execution.source == Source::Job) {
        execution.fail_with(Some(&event.error.to_string()));
    }
}

/// Records a scheduled task that ran.
pub(crate) async fn task_finished(event: Event<ScheduledTaskFinished>) {
    let result = &event.result;
    let status = if result.error.is_some() { "failed" } else { "processed" };
    if let Some(error) = &result.error
        && let Some(execution) = task_execution()
    {
        execution.fail_with(Some(&error.to_string()));
    }
    record_task(task_execution(), &result.task, status, result.duration.into());
}

/// Records a scheduled task whose check, lock, or hook failed before it ran. A task that ran and
/// failed was recorded when it finished.
pub(crate) async fn task_failed(event: Event<ScheduledTaskFailed>) {
    let Some(execution) = task_execution() else {
        return;
    };
    if execution.is_paused() {
        return;
    }
    if let Some(error) = &event.result.error {
        execution.fail_with(Some(&error.to_string()));
    }
    record_task(
        Some(execution),
        &event.result.task,
        "failed",
        event.result.duration.into(),
    );
}

/// Records a scheduled task that didn't run. It has no span, so it gets an execution of its own.
pub(crate) async fn task_skipped(event: Event<ScheduledTaskSkipped>) {
    let Some(core) = Core::current() else {
        return;
    };
    let execution = Arc::new(core.execution(Source::Schedule, None, None));
    execution.state().name.clone_from(&event.task.name);
    execution.sample(core.config.sampling.scheduled_tasks);
    record_task(Some(execution), &event.task, "skipped", Duration::ZERO);
}

/// The scheduled task the current code runs in.
fn task_execution() -> Option<Arc<Execution>> {
    current_execution().filter(|execution| execution.source == Source::Schedule)
}

/// Writes a scheduled task record and sends the task's records, as `ScheduledTaskSensor` does.
fn record_task(execution: Option<Arc<Execution>>, task: &TaskInfo, status: &'static str, duration: Duration) {
    let Some(execution) = execution else {
        return;
    };
    if execution.is_paused() {
        return;
    }
    let core = Arc::clone(&execution.core);
    let group = xxh128(&format!("{},{},UTC", task.name, task.expression));
    let started = execution.state().started;
    let mut counters = execution.counters();
    counters.context = serialized_context();
    let (name, cron) = (task.name.clone(), task.expression.clone());
    execution.write(Box::new(move |execution| {
        Some(Record::ScheduledTask(Box::new(ScheduledTaskRecord {
            v: 1,
            t: "scheduled-task",
            timestamp: Timestamp::of(started),
            deploy: core.deploy.clone(),
            server: core.server.clone(),
            _group: group,
            trace_id: execution.trace.clone(),
            name,
            cron,
            timezone: "UTC".to_owned(),
            repeat_seconds: 0,
            without_overlapping: false,
            on_one_server: false,
            run_in_background: false,
            even_in_maintenance_mode: false,
            status,
            duration: micros(duration),
            counters,
        })))
    }));
    execution.finish();
}

/// The reporter: records every error the application reports.
pub(crate) fn report(error: &laravel::Error) {
    if let Some(execution) = current_execution()
        && execution.core.config.enabled
    {
        crate::exceptions::record(&execution, error);
    }
}

/// Records a query that ran, from the database's query listener.
#[cfg(feature = "database")]
pub(crate) fn query(info: &laravel::db::QueryInfo) {
    let Some(execution) = current_execution() else {
        return;
    };
    if execution.is_paused() {
        return;
    }
    let core = Arc::clone(&execution.core);
    let location = info.location;
    let duration: Duration = info.elapsed.into();
    core.query(
        &execution,
        crate::hooks::Query {
            sql: info.sql.clone(),
            file: crate::exceptions::source_path(location.file()).to_owned(),
            line: location.line(),
            duration,
            connection: info.connection.clone(),
            connection_type: if info.read { "read" } else { "write" }.to_owned(),
        },
        SystemTime::now(),
    );
}
