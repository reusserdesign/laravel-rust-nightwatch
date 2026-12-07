//! The hooks that reject or redact records before they're sent, as Nightwatch's
//! `rejectQueries`, `redactRequests`, and similar methods do, and the views of records they
//! receive.

use std::sync::Arc;
use std::time::Duration;

use http::HeaderMap;
use serde_json::{Map, Value};

type Reject<T> = Arc<dyn Fn(&T) -> bool + Send + Sync>;
type Redact<T> = Arc<dyn Fn(&mut T) + Send + Sync>;
type Ingesting = Arc<dyn Fn(&IngestingEvents) -> bool + Send + Sync>;
type Unrecoverable = Arc<dyn Fn(&std::io::Error) + Send + Sync>;

/// The hooks that reject or redact records before they're sent. A reject hook that returns `true`
/// drops the record. A redact hook changes the record in place. Hooks run with Nightwatch paused,
/// so their own work isn't recorded.
///
/// ```
/// use laravel_nightwatch::Nightwatch;
///
/// Nightwatch::new().configure(|config| {
///     config
///         .hooks
///         .reject_queries(|query| query.sql.contains("telescope_entries"))
///         .redact_requests(|request| request.ip.clear())
///         .reject_cache_keys(["^sessions:"]);
/// });
/// ```
#[derive(Clone, Default)]
pub struct Hooks {
    pub(crate) reject_cache_events: Vec<Reject<CacheEvent>>,
    pub(crate) reject_mail: Vec<Reject<Mail>>,
    pub(crate) reject_notifications: Vec<Reject<Notification>>,
    pub(crate) reject_outgoing_requests: Vec<Reject<OutgoingRequest>>,
    pub(crate) reject_queries: Vec<Reject<Query>>,
    pub(crate) reject_queued_jobs: Vec<Reject<QueuedJob>>,
    pub(crate) reject_cache_keys: Vec<String>,
    pub(crate) capture_default_vendor_cache_keys: bool,
    pub(crate) capture_default_vendor_commands: bool,
    pub(crate) redact_cache_events: Vec<Redact<CacheEvent>>,
    pub(crate) redact_commands: Vec<Redact<Command>>,
    pub(crate) redact_exceptions: Vec<Redact<Exception>>,
    pub(crate) redact_mail: Vec<Redact<Mail>>,
    pub(crate) redact_outgoing_requests: Vec<Redact<OutgoingRequest>>,
    pub(crate) redact_queries: Vec<Redact<Query>>,
    pub(crate) redact_requests: Vec<Redact<Request>>,
    pub(crate) ingesting: Vec<Ingesting>,
    pub(crate) unrecoverable: Vec<Unrecoverable>,
}

impl Hooks {
    /// Drops the cache events a hook returns `true` for, as `Nightwatch::rejectCacheEvents` does.
    pub fn reject_cache_events(&mut self, hook: impl Fn(&CacheEvent) -> bool + Send + Sync + 'static) -> &mut Self {
        self.reject_cache_events.push(Arc::new(hook));
        self
    }

    /// Drops the mail a hook returns `true` for, as `Nightwatch::rejectMail` does.
    pub fn reject_mail(&mut self, hook: impl Fn(&Mail) -> bool + Send + Sync + 'static) -> &mut Self {
        self.reject_mail.push(Arc::new(hook));
        self
    }

    /// Drops the notifications a hook returns `true` for, as `Nightwatch::rejectNotifications`
    /// does.
    pub fn reject_notifications(&mut self, hook: impl Fn(&Notification) -> bool + Send + Sync + 'static) -> &mut Self {
        self.reject_notifications.push(Arc::new(hook));
        self
    }

    /// Drops the outgoing requests a hook returns `true` for, as
    /// `Nightwatch::rejectOutgoingRequests` does.
    pub fn reject_outgoing_requests(
        &mut self,
        hook: impl Fn(&OutgoingRequest) -> bool + Send + Sync + 'static,
    ) -> &mut Self {
        self.reject_outgoing_requests.push(Arc::new(hook));
        self
    }

    /// Drops the queries a hook returns `true` for, as `Nightwatch::rejectQueries` does.
    pub fn reject_queries(&mut self, hook: impl Fn(&Query) -> bool + Send + Sync + 'static) -> &mut Self {
        self.reject_queries.push(Arc::new(hook));
        self
    }

    /// Drops the queued jobs a hook returns `true` for, as `Nightwatch::rejectQueuedJobs` does.
    pub fn reject_queued_jobs(&mut self, hook: impl Fn(&QueuedJob) -> bool + Send + Sync + 'static) -> &mut Self {
        self.reject_queued_jobs.push(Arc::new(hook));
        self
    }

    /// Drops the cache events of keys that match one of these regular expressions, or equal one
    /// of them when it isn't one, as `Nightwatch::rejectCacheKeys` does.
    pub fn reject_cache_keys<I, S>(&mut self, keys: I) -> &mut Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.reject_cache_keys.extend(keys.into_iter().map(Into::into));
        self
    }

    /// Keeps the cache events of the keys that frameworks and packages use themselves, which
    /// [`DEFAULT_VENDOR_CACHE_KEYS`] lists and which are dropped unless set.
    pub fn capture_default_vendor_cache_keys(&mut self) -> &mut Self {
        self.capture_default_vendor_cache_keys = true;
        self
    }

    /// Samples the commands that [`DEFAULT_VENDOR_COMMANDS`] lists, which aren't sampled unless
    /// set.
    pub fn capture_default_vendor_commands(&mut self) -> &mut Self {
        self.capture_default_vendor_commands = true;
        self
    }

    /// Changes cache events before they're sent, as `Nightwatch::redactCacheEvents` does.
    pub fn redact_cache_events(&mut self, hook: impl Fn(&mut CacheEvent) + Send + Sync + 'static) -> &mut Self {
        self.redact_cache_events.push(Arc::new(hook));
        self
    }

    /// Changes commands before they're sent, as `Nightwatch::redactCommands` does.
    pub fn redact_commands(&mut self, hook: impl Fn(&mut Command) + Send + Sync + 'static) -> &mut Self {
        self.redact_commands.push(Arc::new(hook));
        self
    }

    /// Changes exceptions before they're sent, as `Nightwatch::redactExceptions` does.
    pub fn redact_exceptions(&mut self, hook: impl Fn(&mut Exception) + Send + Sync + 'static) -> &mut Self {
        self.redact_exceptions.push(Arc::new(hook));
        self
    }

    /// Changes mail before it's sent, as `Nightwatch::redactMail` does.
    pub fn redact_mail(&mut self, hook: impl Fn(&mut Mail) + Send + Sync + 'static) -> &mut Self {
        self.redact_mail.push(Arc::new(hook));
        self
    }

    /// Changes outgoing requests before they're sent, as `Nightwatch::redactOutgoingRequests`
    /// does.
    pub fn redact_outgoing_requests(
        &mut self,
        hook: impl Fn(&mut OutgoingRequest) + Send + Sync + 'static,
    ) -> &mut Self {
        self.redact_outgoing_requests.push(Arc::new(hook));
        self
    }

    /// Changes queries before they're sent, as `Nightwatch::redactQueries` does.
    pub fn redact_queries(&mut self, hook: impl Fn(&mut Query) + Send + Sync + 'static) -> &mut Self {
        self.redact_queries.push(Arc::new(hook));
        self
    }

    /// Changes requests before they're sent, as `Nightwatch::redactRequests` does.
    pub fn redact_requests(&mut self, hook: impl Fn(&mut Request) + Send + Sync + 'static) -> &mut Self {
        self.redact_requests.push(Arc::new(hook));
        self
    }

    /// Runs before records are sent to the agent. A hook that returns `false` drops them, as a
    /// listener of laravel/nightwatch's `IngestingEvents` that returns `false` does.
    pub fn ingesting(&mut self, hook: impl Fn(&IngestingEvents) -> bool + Send + Sync + 'static) -> &mut Self {
        self.ingesting.push(Arc::new(hook));
        self
    }

    /// Receives the errors Nightwatch can't recover from, such as an agent that isn't running, as
    /// `Nightwatch::handleUnrecoverableExceptionsUsing` does. They're dropped unless set.
    pub fn handle_unrecoverable_errors(&mut self, hook: impl Fn(&std::io::Error) + Send + Sync + 'static) -> &mut Self {
        self.unrecoverable.push(Arc::new(hook));
        self
    }
}

/// The patterns of cache keys that are dropped unless
/// [`Hooks::capture_default_vendor_cache_keys`] is set.
pub const DEFAULT_VENDOR_CACHE_KEYS: [&str; 8] = [
    "(^laravel_vapor_job_attemp(t?)s:)",
    "^illuminate:",
    "^framework/schedule",
    "^laravel:pulse:",
    "^laravel:reverb:",
    "^nova",
    "^telescope:",
    "^livewire-checksum-failures:",
];

/// The commands that aren't sampled unless [`Hooks::capture_default_vendor_commands`] is set:
/// Laravel's, Horizon's, and Nightwatch's own housekeeping.
pub const DEFAULT_VENDOR_COMMANDS: [&str; 14] = [
    "auth:clear-resets",
    "config:cache",
    "horizon:snapshot",
    "horizon:status",
    "horizon:supervisor",
    "inertia:start-ssr",
    "invoke-serialized-closure",
    "model:prune",
    "nightwatch:agent",
    "nightwatch:status",
    "octane:status",
    "queue:monitor",
    "reverb:start",
    "schedule:list",
];

/// A request record, for hooks.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Request {
    pub method: String,
    pub url: String,
    pub route_name: String,
    pub route_methods: Vec<String>,
    pub route_domain: String,
    pub route_path: String,
    pub route_action: String,
    pub ip: String,
    pub duration: Duration,
    pub status_code: u16,
    pub request_size: u64,
    pub response_size: u64,
    /// The request's headers, before [`Config::redact_headers`](crate::Config::redact_headers)
    /// applies.
    pub headers: HeaderMap,
    /// The request's input, which is only sent for a `500` when
    /// [`Config::capture_request_payload`](crate::Config::capture_request_payload) is set.
    pub payload: Map<String, Value>,
}

/// A query record, for hooks.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Query {
    pub sql: String,
    pub file: String,
    pub line: u32,
    pub duration: Duration,
    pub connection: String,
    /// `read` or `write`, or empty when unknown.
    pub connection_type: String,
}

/// A cache event record, for hooks.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct CacheEvent {
    pub store: String,
    pub key: String,
    /// `hit`, `miss`, `write`, `write-failure`, `delete`, or `delete-failure`.
    pub kind: String,
    pub duration: Duration,
    pub ttl: Duration,
}

/// A command record, for hooks.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Command {
    pub class: String,
    pub name: String,
    pub command: String,
    pub exit_code: u8,
    pub duration: Duration,
}

/// An exception record, for hooks.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Exception {
    pub class: String,
    pub message: String,
    pub code: String,
    pub file: String,
    pub line: u32,
    pub handled: bool,
}

/// A mail record, for hooks.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct Mail {
    pub mailer: String,
    pub class: String,
    pub subject: String,
    pub to: u64,
    pub cc: u64,
    pub bcc: u64,
    pub attachments: u64,
    pub duration: Duration,
    pub failed: bool,
}

/// A notification record, for hooks.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Notification {
    pub channel: String,
    pub class: String,
    pub duration: Duration,
    pub failed: bool,
}

/// An outgoing request record, for hooks.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct OutgoingRequest {
    pub method: String,
    pub url: String,
    pub duration: Duration,
    pub request_size: u64,
    pub response_size: u64,
    pub status_code: u16,
}

/// A queued job record, for hooks.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct QueuedJob {
    pub job_id: String,
    pub name: String,
    pub connection: String,
    pub queue: String,
    pub duration: Duration,
}

/// The authenticated user, as the user record names them: the user's name and a username such as
/// an email address.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UserDetails {
    /// The user's name.
    pub name: String,
    /// The user's username, such as an email address.
    pub username: String,
}

/// The records about to be sent to the agent, which [`Hooks::ingesting`] hooks see.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct IngestingEvents {
    /// The records, as they're serialized.
    pub records: Vec<Value>,
}

impl IngestingEvents {
    /// How many records are events: every record except user records.
    #[must_use]
    pub fn event_count(&self) -> usize {
        self.records
            .iter()
            .filter(|record| record.get("t").and_then(Value::as_str) != Some("user"))
            .count()
    }
}
