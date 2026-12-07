//! The `tracing` layer that follows the framework's spans and log lines.
//!
//! Each request, command, job attempt, and scheduled task runs in a span of its own, which the
//! layer gives an [`Execution`]. Work inside the span belongs to that execution: the layer turns
//! the framework's cache, outgoing request, and mail spans and lines into records, and every other
//! line at or above the log level into a log record.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Instant, SystemTime};

use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record as SpanRecord};
use tracing::{Event, Subscriber};
use tracing_subscriber::Registry;
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::registry::LookupSpan;

use crate::config::Level;
use crate::core::{Core, HIDDEN_SAMPLING, HIDDEN_TRACE, HIDDEN_USER, lock, milliseconds};
use crate::execution::{Execution, Source, Stage};
use crate::hooks::{CacheEvent, DEFAULT_VENDOR_COMMANDS, Mail, OutgoingRequest};
use crate::records::{LogRecord, Record, TEXT, TINY_TEXT, Timestamp, restrict};

/// Commands that aren't executions of their own: workers and the scheduler, whose jobs and tasks
/// are, and the commands laravel/nightwatch leaves out.
const NOT_EXECUTIONS: [&str; 10] = [
    "queue:work",
    "queue:listen",
    "horizon:work",
    "vapor:work",
    "schedule:run",
    "schedule:work",
    "vapor:schedule",
    "help",
    "inspire",
    "schedule:finish",
];

/// The layer that records an application's work for Nightwatch.
///
/// The service provider adds it to the application's log layers, so an application doesn't add
/// it itself. Tests that don't run the application's logger install it with
/// [`testing::install`](crate::testing::install).
#[derive(Debug, Clone, Copy, Default)]
pub struct NightwatchLayer {
    _private: (),
}

impl NightwatchLayer {
    /// The layer.
    #[must_use]
    pub const fn new() -> Self {
        Self { _private: () }
    }
}

/// A field's value, as a span or line recorded it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Value {
    Text(String),
    Int(i64),
    Float(f64),
    Bool(bool),
}

impl Value {
    pub(crate) fn text(&self) -> String {
        match self {
            Self::Text(text) => text.clone(),
            Self::Int(n) => n.to_string(),
            Self::Float(n) => n.to_string(),
            Self::Bool(b) => b.to_string(),
        }
    }

    pub(crate) fn number(&self) -> f64 {
        #[expect(clippy::cast_precision_loss, reason = "durations and counts are far below 2^53")]
        match self {
            Self::Int(n) => *n as f64,
            Self::Float(n) => *n,
            Self::Text(text) => text.parse().unwrap_or(0.0),
            Self::Bool(b) => f64::from(u8::from(*b)),
        }
    }

    fn json(&self) -> serde_json::Value {
        match self {
            Self::Text(text) => serde_json::Value::String(text.clone()),
            Self::Int(n) => (*n).into(),
            Self::Float(n) => (*n).into(),
            Self::Bool(b) => (*b).into(),
        }
    }
}

/// The fields a span or line recorded, in order.
#[derive(Debug, Clone, Default)]
pub(crate) struct Fields(pub(crate) Vec<(&'static str, Value)>);

impl Fields {
    pub(crate) fn get(&self, name: &str) -> Option<&Value> {
        self.0
            .iter()
            .rev()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| value)
    }

    pub(crate) fn text(&self, name: &str) -> String {
        self.get(name).map(Value::text).unwrap_or_default()
    }

    fn set(&mut self, name: &'static str, value: Value) {
        match self.0.iter_mut().find(|(key, _)| *key == name) {
            Some((_, slot)) => *slot = value,
            None => self.0.push((name, value)),
        }
    }
}

impl Visit for Fields {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.set(field.name(), Value::Text(format!("{value:?}")));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.set(field.name(), Value::Text(value.to_owned()));
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.set(field.name(), Value::Int(value));
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.set(field.name(), Value::Int(i64::try_from(value).unwrap_or(i64::MAX)));
    }

    fn record_f64(&mut self, field: &Field, value: f64) {
        self.set(field.name(), Value::Float(value));
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.set(field.name(), Value::Bool(value));
    }

    fn record_error(&mut self, field: &Field, value: &(dyn std::error::Error + 'static)) {
        self.set(field.name(), Value::Text(value.to_string()));
    }
}

/// The span of a request, command, job attempt, or scheduled task.
#[derive(Debug)]
pub(crate) struct Root {
    pub(crate) source: Source,
    pub(crate) fields: Mutex<Fields>,
    pub(crate) created: SystemTime,
    pub(crate) created_at: Instant,
    slot: OnceLock<Arc<Execution>>,
}

impl Root {
    /// The span's execution, which a request's middleware starts, and which starts with the first
    /// work of a command, job attempt, or scheduled task.
    pub(crate) fn execution(&self) -> Option<Arc<Execution>> {
        if let Some(execution) = self.slot.get() {
            return Some(Arc::clone(execution));
        }
        if self.source == Source::Request {
            return None;
        }
        let core = Core::current()?;
        let execution = self.slot.get_or_init(|| Arc::new(self.start(&core)));

        Some(Arc::clone(execution))
    }

    /// Starts the request's execution, with the middleware's details.
    pub(crate) fn start_request(&self, start: impl FnOnce() -> Execution) -> Arc<Execution> {
        Arc::clone(self.slot.get_or_init(|| Arc::new(start())))
    }

    fn start(&self, core: &Arc<Core>) -> Execution {
        let fields = lock(&self.fields).clone();
        let hidden_trace = laravel::context::get_hidden::<String>(HIDDEN_TRACE);
        let hidden_sampling = laravel::context::get_hidden::<bool>(HIDDEN_SAMPLING);
        let hooks = &core.config.hooks;
        let execution = match self.source {
            Source::Request | Source::Command => {
                let name = fields.text("command");
                let execution = core.execution(Source::Command, hidden_trace, None);
                {
                    let mut state = execution.state();
                    state.preview = restrict(&name, TINY_TEXT);
                    state.name = name.clone();
                }
                if !hooks.capture_default_vendor_commands && DEFAULT_VENDOR_COMMANDS.contains(&name.as_str()) {
                    execution.sample(0.0);
                } else if let Some(sampled) = hidden_sampling {
                    execution.sample(if sampled { 1.0 } else { 0.0 });
                } else {
                    execution.sample(core.config.sampling.commands);
                }
                execution
            }
            Source::Job => {
                let execution = core.execution(Source::Job, hidden_trace, Some(crate::hashing::uuid()));
                execution.state().preview = restrict(&fields.text("job"), TINY_TEXT);
                if let Some(user) = laravel::context::get_hidden::<String>(HIDDEN_USER) {
                    execution.set_user(&user, None);
                }
                execution.sample(if hidden_sampling.unwrap_or(true) { 1.0 } else { 0.0 });
                execution
            }
            Source::Schedule => {
                let name = fields.text("task");
                let execution = core.execution(Source::Schedule, None, None);
                {
                    let mut state = execution.state();
                    state.preview = restrict(&name, TINY_TEXT);
                    state.name = name.clone();
                }
                let command = name.split_whitespace().next().unwrap_or_default();
                if !hooks.capture_default_vendor_commands && DEFAULT_VENDOR_COMMANDS.contains(&command) {
                    execution.sample(0.0);
                } else {
                    execution.sample(core.config.sampling.scheduled_tasks);
                }
                execution
            }
        };
        {
            let mut state = execution.state();
            state.started = self.created;
            state.started_at = self.created_at;
        }
        execution.enter(Stage::Action);
        if execution.source != Source::Job {
            laravel::context::add_hidden(HIDDEN_TRACE, &execution.trace);
            laravel::context::add_hidden(HIDDEN_SAMPLING, execution.is_sampling());
        }

        execution
    }
}

/// A framework span whose work becomes a record when it closes.
#[derive(Debug)]
struct Leaf {
    kind: LeafKind,
    fields: Fields,
    started: Instant,
    execution: Arc<Execution>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LeafKind {
    OutgoingRequest,
    Cache,
    MailSend,
}

/// The source of a root span, from its target and name.
fn root_source(target: &str, name: &str) -> Option<Source> {
    match (target, name) {
        ("laravel::request", "request") => Some(Source::Request),
        ("laravel::console", "command") => Some(Source::Command),
        ("laravel::queue", "job") => Some(Source::Job),
        ("laravel::schedule", "scheduled_task") => Some(Source::Schedule),
        _ => None,
    }
}

/// The root that the span `id` belongs to, nearest first.
fn root_of<S>(ctx: &Context<'_, S>, id: &Id) -> Option<Arc<Root>>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    ctx.span(id)?
        .scope()
        .find_map(|span| span.extensions().get::<Arc<Root>>().cloned())
}

impl<S> Layer<S> for NightwatchLayer
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        let metadata = attrs.metadata();
        let target = metadata.target();
        if !target.starts_with("laravel::") {
            return;
        }
        let mut fields = Fields::default();
        attrs.record(&mut fields);

        if let Some(source) = root_source(target, metadata.name()) {
            let Some(span) = ctx.span(id) else {
                return;
            };
            let nested = span
                .scope()
                .skip(1)
                .any(|parent| parent.extensions().get::<Arc<Root>>().is_some());
            // A job that runs inline, on the sync connection, belongs to the work that dispatched it.
            if source == Source::Job && nested {
                return;
            }
            if source == Source::Command && NOT_EXECUTIONS.contains(&fields.text("command").as_str()) {
                return;
            }
            let root = Arc::new(Root {
                source,
                fields: Mutex::new(fields),
                created: SystemTime::now(),
                created_at: Instant::now(),
                slot: OnceLock::new(),
            });
            span.extensions_mut().insert(Arc::clone(&root));
            drop(span);
            // A command and a scheduled task start in their own context, so they start now and
            // carry their trace into the jobs they dispatch. A job's context gets its dispatcher's
            // values only once it runs.
            if matches!(source, Source::Command | Source::Schedule) {
                let _ = root.execution();
            }
            return;
        }

        let kind = match (target, metadata.name(), fields.text("otel.name").as_str()) {
            ("laravel::http::client", "http_client", _) => LeafKind::OutgoingRequest,
            ("laravel::cache", "cache", "cache.put" | "cache.remove" | "cache.increment") => LeafKind::Cache,
            ("laravel::mail", "mail", "mail.send") => LeafKind::MailSend,
            ("laravel::mail", "mail", "mail.render") => {
                if let Some(execution) = execution_of(&ctx, id) {
                    let mut state = execution.state();
                    state
                        .mailables
                        .push((fields.text("mail.message.id"), fields.text("mail.mailable")));
                    let excess = state.mailables.len().saturating_sub(100);
                    state.mailables.drain(..excess);
                }
                return;
            }
            _ => return,
        };
        let Some(execution) = execution_of(&ctx, id) else {
            return;
        };
        if let Some(span) = ctx.span(id) {
            span.extensions_mut().insert(Leaf {
                kind,
                fields,
                started: Instant::now(),
                execution,
            });
        }
    }

    fn on_record(&self, id: &Id, values: &SpanRecord<'_>, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(id) else {
            return;
        };
        let mut extensions = span.extensions_mut();
        if let Some(leaf) = extensions.get_mut::<Leaf>() {
            values.record(&mut leaf.fields);
        } else if let Some(root) = extensions.get_mut::<Arc<Root>>() {
            values.record(&mut *lock(&root.fields));
        }
    }

    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let metadata = event.metadata();
        let target = metadata.target();
        let framework = target == "laravel" || target.starts_with("laravel::");
        if !framework && *metadata.level() == tracing::Level::TRACE {
            return;
        }
        let Some(span) = ctx.event_span(event) else {
            return;
        };
        let Some(root) = root_of(&ctx, &span.id()) else {
            return;
        };
        drop(span);
        let Some(execution) = root.execution() else {
            return;
        };
        if execution.is_paused() {
            return;
        }

        let mut fields = Fields::default();
        event.record(&mut fields);
        let message = fields.text("message");
        let core = Arc::clone(&execution.core);
        match target {
            "laravel::cache" => {
                cache_event(&core, &execution, &message, &fields);
                return;
            }
            "laravel::console" if message == "Command finished" => {
                if execution.source == Source::Command {
                    crate::commands::finish_command(&execution, &fields);
                }
                return;
            }
            "laravel::request" | "laravel::http::client" | "laravel::db" | "laravel::redis" | "laravel::view" => {
                return;
            }
            "laravel::queue" if message == "Job processed" => return,
            "laravel::mail" if message == "Mail sent" => return,
            _ => {}
        }

        let level = Level::of(*metadata.level());
        if level < core.config.filtering.log_level {
            return;
        }
        log(&execution, level, &message, &fields);
    }

    fn on_close(&self, id: Id, ctx: Context<'_, S>) {
        let Some(span) = ctx.span(&id) else {
            return;
        };
        let mut extensions = span.extensions_mut();
        let leaf = extensions.remove::<Leaf>();
        let root = extensions.remove::<Arc<Root>>();
        drop(extensions);
        drop(span);
        if let Some(leaf) = leaf {
            close_leaf(leaf);
        }
        if let Some(execution) = root.and_then(|root| root.slot.get().cloned()) {
            execution.finish();
        }
    }
}

/// The execution that the span `id` belongs to.
fn execution_of<S>(ctx: &Context<'_, S>, id: &Id) -> Option<Arc<Execution>>
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    let execution = root_of(ctx, id)?.execution()?;
    (!execution.is_paused()).then_some(execution)
}

/// The root of the current span, which code in a request, command, job, or task belongs to.
pub(crate) fn current_root() -> Option<Arc<Root>> {
    tracing::dispatcher::get_default(|dispatch| {
        let registry = dispatch.downcast_ref::<Registry>()?;
        let id = dispatch.current_span().id()?.clone();
        registry
            .span(&id)?
            .scope()
            .find_map(|span| span.extensions().get::<Arc<Root>>().cloned())
    })
}

/// The execution that the current code belongs to.
pub(crate) fn current_execution() -> Option<Arc<Execution>> {
    current_root()?.execution()
}

/// Records a cache event from one of the framework's cache lines.
fn cache_event(core: &Core, execution: &Execution, message: &str, fields: &Fields) {
    let kind = match message {
        "Cache hit" => "hit",
        "Cache missed" => "miss",
        "Cache key written" => "write",
        "Cache key forgotten" => "delete",
        _ => return,
    };
    let duration = milliseconds(fields.get("duration_ms").map_or(0.0, Value::number));
    let ttl = fields.get("ttl_seconds").map_or(0.0, Value::number);
    let at = SystemTime::now();
    core.cache_event(
        execution,
        CacheEvent {
            store: fields.text("store"),
            key: fields.text("key"),
            kind: kind.to_owned(),
            duration,
            ttl: std::time::Duration::try_from_secs_f64(ttl).unwrap_or_default(),
        },
        at.checked_sub(duration).unwrap_or(at),
    );
}

/// Records the work of a framework span once it closes.
fn close_leaf(leaf: Leaf) {
    let execution = leaf.execution;
    if execution.is_paused() {
        return;
    }
    let core = Arc::clone(&execution.core);
    let duration = leaf.started.elapsed();
    let failed = leaf.fields.text("otel.status_code") == "error";
    let now = SystemTime::now();
    match leaf.kind {
        LeafKind::OutgoingRequest => {
            let status = leaf.fields.get("status").map_or(0.0, Value::number);
            if status <= 0.0 {
                return;
            }
            let url = match leaf.fields.text("url.full") {
                url if url.is_empty() => leaf.fields.text("url"),
                url => url,
            };
            #[expect(clippy::cast_possible_truncation, clippy::cast_sign_loss, reason = "a status code")]
            let status_code = status as u16;
            core.outgoing_request(
                &execution,
                OutgoingRequest {
                    method: leaf.fields.text("method"),
                    url,
                    duration,
                    request_size: 0,
                    response_size: 0,
                    status_code,
                },
                now,
            );
        }
        LeafKind::Cache => {
            if !failed {
                return;
            }
            let kind = match leaf.fields.text("otel.name").as_str() {
                "cache.remove" => "delete-failure",
                _ => "write-failure",
            };
            core.cache_event(
                &execution,
                CacheEvent {
                    store: leaf.fields.text("cache.store"),
                    key: leaf.fields.text("cache.key"),
                    kind: kind.to_owned(),
                    duration,
                    ttl: std::time::Duration::ZERO,
                },
                now.checked_sub(duration).unwrap_or(now),
            );
        }
        LeafKind::MailSend => {
            let id = leaf.fields.text("mail.message.id");
            let class = {
                let state = execution.state();
                state
                    .mailables
                    .iter()
                    .rev()
                    .find(|(message, _)| *message == id)
                    .map(|(_, class)| class.clone())
                    .unwrap_or_default()
            };
            #[expect(clippy::cast_possible_truncation, clippy::cast_sign_loss, reason = "a count")]
            let to = leaf.fields.get("mail.recipients").map_or(0.0, Value::number) as u64;
            core.mail(
                &execution,
                Mail {
                    mailer: leaf.fields.text("mail.mailer"),
                    class,
                    to,
                    duration,
                    failed,
                    ..Mail::default()
                },
                now,
            );
        }
    }
}

/// Records a log line, as `LogSensor` does.
fn log(execution: &Execution, level: Level, message: &str, fields: &Fields) {
    let context: serde_json::Map<String, serde_json::Value> = fields
        .0
        .iter()
        .filter(|(key, _)| *key != "message" && !key.starts_with("log."))
        .map(|(key, value)| ((*key).to_owned(), value.json()))
        .collect();
    let context = serde_json::to_string(&context).unwrap_or_else(|_| failed_context());
    let extra = serialized_context();
    let stage = execution.stage();
    execution.state().count.logs += 1;
    let message = restrict(message, TEXT);
    let timestamp = Timestamp::now();
    execution.write(Box::new(move |execution| {
        Some(Record::Log(Box::new(LogRecord {
            v: 1,
            t: "log",
            timestamp,
            fields: execution.fields(None, stage),
            level: level.as_str().to_owned(),
            message,
            context: restrict(&context, TEXT),
            extra: restrict(&extra, TEXT),
        })))
    }));
}

fn failed_context() -> String {
    r#"{"_nightwatch_error":"Failed to serialize context"}"#.to_owned()
}

/// The values the current context carries for log lines, as JSON, as `RecordsContext` serializes
/// Laravel's `Context::all()`.
pub(crate) fn serialized_context() -> String {
    if laravel::context::Context::current().is_none() {
        return "{}".to_owned();
    }
    let all = laravel::context::all();
    let all: HashMap<_, _> = all.iter().collect();
    if all.is_empty() {
        return "{}".to_owned();
    }
    restrict(
        &serde_json::to_string(&laravel::context::all()).unwrap_or_else(|_| failed_context()),
        TEXT,
    )
}
