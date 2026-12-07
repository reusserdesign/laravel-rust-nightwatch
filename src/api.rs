//! What an application calls itself: sampling, pausing, reporting, and recording the work
//! Laravel for Rust has no event for.

use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use laravel::http::{Middleware, Next, Request, Response};

use crate::core::{Core, HIDDEN_SAMPLING};
use crate::execution::Execution;
use crate::hashing::xxh128;
use crate::hooks::{Notification, QueuedJob};
use crate::layer::current_execution;
use crate::records::{NotificationRecord, Record, TINY_TEXT, Timestamp, micros, restrict};

/// Decides, with probability `rate`, whether the records of the request, command, job, or
/// scheduled task the code runs in are sent, as `Nightwatch::sample` does. The jobs it dispatches
/// afterward follow the decision. Returns the decision.
///
/// ```no_run
/// laravel_nightwatch::sample(0.1);
/// ```
pub fn sample(rate: f64) -> bool {
    let Some(execution) = current_execution() else {
        return false;
    };
    let sampled = execution.sample(rate);
    laravel::context::add_hidden(HIDDEN_SAMPLING, sampled);

    sampled
}

/// Drops the records of the work the code runs in, as `Nightwatch::dontSample` does.
pub fn dont_sample() {
    sample(0.0);
}

/// Whether the records of the work the code runs in are sent.
#[must_use]
pub fn sampling() -> bool {
    current_execution().is_some_and(|execution| execution.is_sampling())
}

/// Runs `work` without recording anything it does, as `Nightwatch::ignore` does. The jobs it
/// dispatches aren't sampled.
///
/// ```no_run
/// # async fn example() {
/// let report = laravel_nightwatch::ignore(async {
///     // Queries and logs here aren't recorded...
/// })
/// .await;
/// # }
/// ```
pub async fn ignore<F: Future>(work: F) -> F::Output {
    let execution = current_execution();
    let previous =
        laravel::context::Context::current().and_then(|_| laravel::context::get_hidden::<bool>(HIDDEN_SAMPLING));
    if let Some(execution) = &execution {
        execution.state().paused += 1;
    }
    if laravel::context::Context::current().is_some() {
        laravel::context::add_hidden(HIDDEN_SAMPLING, false);
    }
    let output = work.await;
    if let Some(execution) = &execution {
        execution.state().paused -= 1;
    }
    if laravel::context::Context::current().is_some() {
        match previous {
            Some(previous) => laravel::context::add_hidden(HIDDEN_SAMPLING, previous),
            None => laravel::context::forget_hidden(HIDDEN_SAMPLING),
        }
    }

    output
}

/// Stops recording the work the code runs in until [`resume`], as `Nightwatch::pause` does.
pub fn pause() {
    if let Some(execution) = current_execution() {
        let mut state = execution.state();
        state.paused = state.paused.max(1);
    }
}

/// Records the work the code runs in again after [`pause`].
pub fn resume() {
    if let Some(execution) = current_execution() {
        execution.state().paused = 0;
    }
}

/// Whether recording the work the code runs in is paused.
#[must_use]
pub fn paused() -> bool {
    current_execution().is_some_and(|execution| execution.state().paused > 0)
}

/// Records `error` as a handled exception of the work the code runs in, without logging it, as
/// `Nightwatch::report` does. Use `laravel::report` to log and report it as well.
pub fn report(error: impl Into<laravel::Error>) {
    if let Some(execution) = current_execution()
        && execution.core.config.enabled
    {
        crate::exceptions::record(&execution, &error.into());
    }
}

/// Records a notification sent on `channel`, which took `duration`. Laravel for Rust has no event
/// for a sent notification, so call it where the application sends them, or use [`notify`]:
///
/// ```no_run
/// # struct InvoicePaid;
/// laravel_nightwatch::record_notification::<InvoicePaid>("mail", std::time::Duration::from_millis(40), false);
/// ```
pub fn record_notification<N: ?Sized>(channel: &str, duration: Duration, failed: bool) {
    record_notification_named(channel, std::any::type_name::<N>(), duration, failed);
}

/// Sends a notification and records it, as `NotificationSensor` does when Laravel's
/// `NotificationSent` event fires:
///
/// ```no_run
/// # use laravel::notification;
/// # struct User; struct InvoicePaid;
/// # async fn example(user: &User) -> laravel::Result<()> {
/// # let send = async { Ok::<(), laravel::Error>(()) };
/// laravel_nightwatch::notify::<InvoicePaid, _>("mail", send).await?;
/// # Ok(()) }
/// ```
///
/// # Errors
///
/// Returns the send's error, after recording the notification as failed.
pub async fn notify<N: ?Sized, T>(channel: &str, send: impl Future<Output = laravel::Result<T>>) -> laravel::Result<T> {
    let started = Instant::now();
    let sent = send.await;
    record_notification::<N>(channel, started.elapsed(), sent.is_err());
    sent
}

fn record_notification_named(channel: &str, class: &str, duration: Duration, failed: bool) {
    let Some(execution) = current_execution() else {
        return;
    };
    let core = Arc::clone(&execution.core);
    if !core.config.enabled || core.config.filtering.ignore_notifications || execution.is_paused() {
        return;
    }
    let notification = Notification {
        channel: channel.to_owned(),
        class: class.to_owned(),
        duration,
        failed,
    };
    if core
        .config
        .hooks
        .reject_notifications
        .iter()
        .any(|reject| Core::ignoring(&execution, || reject(&notification)))
    {
        return;
    }
    let stage = execution.stage();
    execution.state().count.notifications += 1;
    let group = xxh128(&notification.class);
    let now = SystemTime::now();
    let timestamp = Timestamp::of(now.checked_sub(duration).unwrap_or(now));
    execution.write(Box::new(move |execution: &Execution| {
        Some(Record::Notification(Box::new(NotificationRecord {
            v: 1,
            t: "notification",
            timestamp,
            fields: execution.fields(Some(group), stage),
            channel: restrict(&notification.channel, TINY_TEXT),
            class: restrict(&notification.class, TINY_TEXT),
            duration: micros(notification.duration),
            failed: notification.failed,
        })))
    }));
}

/// Records a job pushed to a queue, from the payload the queue stores. [`RecordQueuedJobs`]
/// calls it for each job its driver pushes.
///
/// [`RecordQueuedJobs`]: crate::RecordQueuedJobs
pub fn record_queued_job(connection: &str, queue: &str, payload: &str, duration: Duration) {
    let Some(execution) = current_execution() else {
        return;
    };
    let core = Arc::clone(&execution.core);
    if !core.config.enabled || execution.is_paused() {
        return;
    }
    let stored: serde_json::Value = serde_json::from_str(payload).unwrap_or_default();
    let text = |key: &str| {
        stored
            .get(key)
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default()
            .to_owned()
    };
    let name = match text("display_name") {
        name if name.is_empty() => text("job"),
        name => name,
    };
    core.queued_job(
        &execution,
        QueuedJob {
            job_id: text("id"),
            name,
            connection: connection.to_owned(),
            queue: if queue.is_empty() { "default" } else { queue }.to_owned(),
            duration,
        },
        SystemTime::now(),
    );
}

/// Route middleware that samples the route's requests at a rate of its own instead of
/// `NIGHTWATCH_REQUEST_SAMPLE_RATE`, as laravel/nightwatch's `Sample` middleware does:
///
/// ```no_run
/// use laravel_nightwatch::Sample;
///
/// # fn routes(route: &mut laravel::routing::Router) {
/// # async fn deep() {}
/// route.get("/health/deep", deep).middleware(Sample::rate(0.1));
/// # }
/// ```
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Sample {
    rate: f64,
}

impl Sample {
    /// Samples the route's requests at `rate`.
    #[must_use]
    pub const fn rate(rate: f64) -> Self {
        Self { rate }
    }

    /// Sends every request's records.
    #[must_use]
    pub const fn always() -> Self {
        Self::rate(1.0)
    }

    /// Drops every request's records.
    #[must_use]
    pub const fn never() -> Self {
        Self::rate(0.0)
    }
}

impl Middleware for Sample {
    async fn handle(&self, request: Request, next: Next) -> laravel::Result<Response> {
        sample(self.rate);
        Ok(next.run(request).await)
    }
}
