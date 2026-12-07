//! The running Nightwatch service: the settings, the transport to the agent, and the records of
//! work inside executions.

use std::io::{Read as _, Write as _};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, SystemTime};

use regex::Regex;

use crate::address::Address;
use crate::config::Config;
use crate::execution::{Execution, Source};
use crate::hashing::{token_hash, xxh128};
use crate::hooks::{CacheEvent, DEFAULT_VENDOR_CACHE_KEYS, IngestingEvents, Mail, OutgoingRequest, Query, QueuedJob};
use crate::records::{
    CacheEventRecord, MEDIUM_TEXT, MailRecord, OutgoingRequestRecord, QueryRecord, QueuedJobRecord, Record, TEXT,
    TINY_TEXT, Timestamp, encode, micros, restrict,
};
use crate::users::Users;
use crate::wire;

/// Hidden context keys, which carry Nightwatch's trace, sampling decision, and user into the
/// queued jobs a request dispatches, as laravel/nightwatch keeps them in Laravel's hidden context.
pub(crate) const HIDDEN_TRACE: &str = "nightwatch_trace_id";
pub(crate) const HIDDEN_SAMPLING: &str = "nightwatch_should_sample";
pub(crate) const HIDDEN_USER: &str = "nightwatch_user_id";

/// The config section that reaches the application's [`Core`] from anywhere in it.
#[derive(Clone, Default)]
pub(crate) struct Handle(pub(crate) Arc<OnceLock<Arc<Core>>>);

pub(crate) struct Core {
    pub(crate) config: Config,
    pub(crate) deploy: String,
    pub(crate) server: String,
    pub(crate) token_hash: String,
    pub(crate) address: Address,
    reject_keys: Vec<KeyMatcher>,
    pub(crate) users: Option<Arc<dyn Users>>,
}

impl std::fmt::Debug for Core {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Core")
            .field("config", &self.config)
            .field("address", &self.address)
            .finish_non_exhaustive()
    }
}

impl Core {
    pub(crate) fn new(config: Config, users: Option<Arc<dyn Users>>) -> Self {
        let address = Address::parse(&config.ingest.uri, &config.base_path)
            .unwrap_or_else(|_| Address::Tcp(config.ingest.uri.clone()));
        let mut keys: Vec<String> = Vec::new();
        if !config.hooks.capture_default_vendor_cache_keys {
            keys.extend(DEFAULT_VENDOR_CACHE_KEYS.iter().map(|key| (*key).to_owned()));
        }
        keys.extend(config.hooks.reject_cache_keys.iter().cloned());
        let reject_keys = keys
            .into_iter()
            .map(|key| KeyMatcher {
                pattern: Regex::new(&key).ok(),
                text: key,
            })
            .collect();

        Self {
            deploy: restrict(&config.deployment, TINY_TEXT),
            server: restrict(&config.server, TINY_TEXT),
            token_hash: token_hash(&config.token),
            address,
            reject_keys,
            users,
            config,
        }
    }

    /// The application's core, when the code runs inside an application that installed the
    /// package.
    pub(crate) fn current() -> Option<Arc<Self>> {
        laravel::context::Context::current()?;
        laravel::config().get::<Handle>()?.0.get().cloned()
    }

    /// Starts an execution.
    pub(crate) fn execution(self: &Arc<Self>, source: Source, trace: Option<String>, id: Option<String>) -> Execution {
        Execution::new(Arc::clone(self), source, trace, id)
    }

    /// Checks that the agent is running and accepting connections, as `nightwatch:status` does.
    pub(crate) fn ping(&self) -> std::io::Result<()> {
        self.transmit(wire::PING)
    }

    /// Runs the ingesting hooks, and reports whether every one let the records through.
    pub(crate) fn ingesting(&self, records: &[Record]) -> bool {
        if self.config.hooks.ingesting.is_empty() {
            return true;
        }
        let event = IngestingEvents {
            records: records
                .iter()
                .filter_map(|record| serde_json::to_value(record).ok())
                .collect(),
        };
        self.config.hooks.ingesting.iter().all(|hook| hook(&event))
    }

    /// Sends records to the agent as a JSON array.
    pub(crate) fn send(&self, records: &[Record]) {
        let result = encode(&records)
            .map_err(std::io::Error::other)
            .and_then(|body| self.transmit(&body));
        if let Err(error) = result {
            self.unrecoverable(&error);
        }
    }

    /// Sends one payload over a new connection and waits for the agent's `2:OK`, as
    /// laravel/nightwatch's `Ingest` does.
    fn transmit(&self, body: &str) -> std::io::Result<()> {
        let mut stream = self
            .address
            .connect(self.config.ingest.connection_timeout)
            .map_err(|error| std::io::Error::new(error.kind(), format!("Failed connecting to the agent: {error}")))?;
        stream.set_timeout(self.config.ingest.timeout)?;
        stream
            .write_all(&wire::frame(&self.token_hash, body))
            .map_err(|error| std::io::Error::new(error.kind(), format!("Unable to write to stream: {error}")))?;
        let mut answer = [0_u8; 4];
        let mut read = 0;
        while read < answer.len() {
            match stream.read(&mut answer[read..]) {
                Ok(0) => break,
                Ok(n) => read += n,
                Err(error) if read == 0 => {
                    return Err(std::io::Error::new(
                        error.kind(),
                        format!("Unexpected response from agent []: {error}"),
                    ));
                }
                Err(_) => break,
            }
        }
        if &answer[..read] != wire::ACK.as_bytes() {
            return Err(std::io::Error::other(format!(
                "Unexpected response from agent [{}]",
                String::from_utf8_lossy(&answer[..read])
            )));
        }

        Ok(())
    }

    /// Hands an error Nightwatch can't recover from to the application's handlers.
    pub(crate) fn unrecoverable(&self, error: &std::io::Error) {
        for handle in &self.config.hooks.unrecoverable {
            let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| handle(error)));
        }
    }

    /// Runs a hook with the execution paused, so its own work isn't recorded.
    pub(crate) fn ignoring<T>(execution: &Execution, hook: impl FnOnce() -> T) -> T {
        execution.state().paused += 1;
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(hook));
        execution.state().paused -= 1;
        match result {
            Ok(result) => result,
            Err(panic) => std::panic::resume_unwind(panic),
        }
    }

    /// Records a query, as `QuerySensor` does.
    #[cfg_attr(
        not(feature = "database"),
        expect(dead_code, reason = "queries are recorded with the database feature")
    )]
    pub(crate) fn query(&self, execution: &Execution, mut query: Query, at: SystemTime) {
        if self.config.filtering.ignore_queries {
            return;
        }
        let hooks = &self.config.hooks;
        if hooks
            .reject_queries
            .iter()
            .any(|reject| Self::ignoring(execution, || reject(&query)))
        {
            return;
        }
        for redact in &hooks.redact_queries {
            Self::ignoring(execution, || redact(&mut query));
        }

        let stage = execution.stage();
        execution.state().count.queries += 1;
        let group = xxh128(&format!("{},{}", query.connection, query_group(&query.sql)));
        let timestamp = Timestamp::of(at.checked_sub(query.duration).unwrap_or(at));
        execution.write(Box::new(move |execution| {
            Some(Record::Query(Box::new(QueryRecord {
                v: 1,
                t: "query",
                timestamp,
                fields: execution.fields(Some(group), stage),
                sql: restrict(&query.sql, MEDIUM_TEXT),
                file: restrict(&query.file, TINY_TEXT),
                line: query.line,
                duration: micros(query.duration),
                connection: restrict(&query.connection, TINY_TEXT),
                connection_type: query.connection_type,
            })))
        }));
    }

    /// Records a cache event, as `CacheEventSensor` does.
    pub(crate) fn cache_event(&self, execution: &Execution, mut event: CacheEvent, at: SystemTime) {
        if self.config.filtering.ignore_cache_events || self.reject_keys.iter().any(|m| m.matches(&event.key)) {
            return;
        }
        let hooks = &self.config.hooks;
        if hooks
            .reject_cache_events
            .iter()
            .any(|reject| Self::ignoring(execution, || reject(&event)))
        {
            return;
        }
        for redact in &hooks.redact_cache_events {
            Self::ignoring(execution, || redact(&mut event));
        }

        let stage = execution.stage();
        execution.state().count.cache_events += 1;
        let group = xxh128(&format!("{},{}", event.store, event.key));
        let timestamp = Timestamp::of(at);
        execution.write(Box::new(move |execution| {
            Some(Record::CacheEvent(Box::new(CacheEventRecord {
                v: 1,
                t: "cache-event",
                timestamp,
                fields: execution.fields(Some(group), stage),
                store: restrict(&event.store, TINY_TEXT),
                key: restrict(&event.key, TINY_TEXT),
                kind: event.kind,
                duration: micros(event.duration),
                ttl: event.ttl.as_secs(),
            })))
        }));
    }

    /// Records an email, as `MailSensor` does.
    pub(crate) fn mail(&self, execution: &Execution, mut mail: Mail, at: SystemTime) {
        if self.config.filtering.ignore_mail {
            return;
        }
        let hooks = &self.config.hooks;
        if hooks
            .reject_mail
            .iter()
            .any(|reject| Self::ignoring(execution, || reject(&mail)))
        {
            return;
        }
        for redact in &hooks.redact_mail {
            Self::ignoring(execution, || redact(&mut mail));
        }

        let stage = execution.stage();
        execution.state().count.mail += 1;
        let group = xxh128(&mail.class);
        let timestamp = Timestamp::of(at.checked_sub(mail.duration).unwrap_or(at));
        execution.write(Box::new(move |execution| {
            Some(Record::Mail(Box::new(MailRecord {
                v: 1,
                t: "mail",
                timestamp,
                fields: execution.fields(Some(group), stage),
                mailer: restrict(&mail.mailer, TINY_TEXT),
                class: restrict(&mail.class, TINY_TEXT),
                subject: restrict(&mail.subject, TINY_TEXT),
                to: mail.to,
                cc: mail.cc,
                bcc: mail.bcc,
                attachments: mail.attachments,
                duration: micros(mail.duration),
                failed: mail.failed,
            })))
        }));
    }

    /// Records an outgoing request, as `OutgoingRequestSensor` does.
    pub(crate) fn outgoing_request(&self, execution: &Execution, mut request: OutgoingRequest, at: SystemTime) {
        if self.config.filtering.ignore_outgoing_requests {
            return;
        }
        request.url = without_credentials(&request.url);
        let hooks = &self.config.hooks;
        if hooks
            .reject_outgoing_requests
            .iter()
            .any(|reject| Self::ignoring(execution, || reject(&request)))
        {
            return;
        }
        for redact in &hooks.redact_outgoing_requests {
            Self::ignoring(execution, || redact(&mut request));
        }

        let host = host_of(&request.url);
        let stage = execution.stage();
        execution.state().count.outgoing_requests += 1;
        let group = xxh128(&host);
        let timestamp = Timestamp::of(at.checked_sub(request.duration).unwrap_or(at));
        execution.write(Box::new(move |execution| {
            Some(Record::OutgoingRequest(Box::new(OutgoingRequestRecord {
                v: 1,
                t: "outgoing-request",
                timestamp,
                fields: execution.fields(Some(group), stage),
                host: restrict(&host, TINY_TEXT),
                method: restrict(&request.method, TINY_TEXT),
                url: restrict(&request.url, TEXT),
                duration: micros(request.duration),
                request_size: request.request_size,
                response_size: request.response_size,
                status_code: request.status_code,
            })))
        }));
    }

    /// Records a job pushed to a queue, as `QueuedJobSensor` does.
    pub(crate) fn queued_job(&self, execution: &Execution, job: QueuedJob, at: SystemTime) {
        if self
            .config
            .hooks
            .reject_queued_jobs
            .iter()
            .any(|reject| Self::ignoring(execution, || reject(&job)))
        {
            return;
        }

        let stage = execution.stage();
        execution.state().count.jobs_queued += 1;
        let group = xxh128(&job.name);
        let timestamp = Timestamp::of(at);
        execution.write(Box::new(move |execution| {
            Some(Record::QueuedJob(Box::new(QueuedJobRecord {
                v: 1,
                t: "queued-job",
                timestamp,
                fields: execution.fields(Some(group), stage),
                job_id: job.job_id,
                name: restrict(&job.name, TEXT),
                connection: restrict(&job.connection, TINY_TEXT),
                queue: restrict(&job.queue, TINY_TEXT),
                duration: micros(job.duration),
            })))
        }));
    }
}

/// Matches cache keys, as a regular expression or else exactly.
struct KeyMatcher {
    text: String,
    pattern: Option<Regex>,
}

impl KeyMatcher {
    fn matches(&self, key: &str) -> bool {
        let Some(pattern) = &self.pattern else {
            return key == self.text;
        };
        // laravel/nightwatch keeps Laravel's flexible cache markers.
        if self.text == "^illuminate:" && key.starts_with("illuminate:cache:flexible:created:") {
            return false;
        }

        pattern.is_match(key)
    }
}

/// Collapses the lists of placeholders in `in (...)` and `values (...)` clauses, so the same query
/// with more values groups together, as `QuerySensor` does.
#[cfg_attr(
    not(feature = "database"),
    expect(dead_code, reason = "queries are recorded with the database feature")
)]
pub(crate) fn query_group(sql: &str) -> String {
    static IN_LIST: OnceLock<Regex> = OnceLock::new();
    static VALUES_LIST: OnceLock<Regex> = OnceLock::new();
    let in_list = IN_LIST.get_or_init(|| Regex::new(r"in \([\d?\s,]+\)").expect("a valid pattern"));
    let sql = in_list.replace_all(sql, "in (...?)");
    if !sql.contains("insert") {
        return sql.into_owned();
    }
    let values = VALUES_LIST.get_or_init(|| Regex::new(r"values [(?,\s)]+").expect("a valid pattern"));

    values.replace_all(&sql, "values ...").into_owned()
}

/// Removes the user and password from a URL, as `OutgoingRequestSensor` does.
fn without_credentials(url: &str) -> String {
    let Some((scheme, rest)) = url.split_once("://") else {
        return url.to_owned();
    };
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, path) = rest.split_at(authority_end);
    match authority.rsplit_once('@') {
        Some((_, host)) => format!("{scheme}://{host}{path}"),
        None => url.to_owned(),
    }
}

/// The host of a URL, without its port.
fn host_of(url: &str) -> String {
    let rest = url.split_once("://").map_or(url, |(_, rest)| rest);
    let authority = &rest[..rest.find(['/', '?', '#']).unwrap_or(rest.len())];
    let authority = authority.rsplit_once('@').map_or(authority, |(_, host)| host);
    if let Some(bracketed) = authority.strip_prefix('[') {
        return bracketed.split(']').next().unwrap_or_default().to_owned();
    }

    authority.split(':').next().unwrap_or_default().to_owned()
}

/// The most memory the process has held, as the operating system reports it. Rust has no
/// per-request peak, so records carry the process's.
pub(crate) fn peak_memory_usage() -> u64 {
    #[cfg(unix)]
    {
        // SAFETY: `getrusage` only writes into the zeroed struct it's given.
        let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
        // SAFETY: `usage` is a valid, writable `rusage`.
        if unsafe { libc::getrusage(libc::RUSAGE_SELF, &raw mut usage) } != 0 {
            return 0;
        }
        let max = u64::try_from(usage.ru_maxrss).unwrap_or(0);
        // macOS reports bytes, and Linux kilobytes.
        if cfg!(target_os = "macos") { max } else { max * 1024 }
    }
    #[cfg(not(unix))]
    {
        0
    }
}

/// A duration given in milliseconds, as Laravel's log lines write `duration_ms`.
pub(crate) fn milliseconds(ms: f64) -> Duration {
    Duration::try_from_secs_f64(ms / 1_000.0).unwrap_or_default()
}

pub(crate) fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_groups_collapse_lists() {
        assert_eq!(
            query_group("select * from users where id in (?, ?, ?)"),
            "select * from users where id in (...?)"
        );
        assert_eq!(
            query_group("insert into users (a, b) values (?, ?), (?, ?)"),
            "insert into users (a, b) values ..."
        );
        assert_eq!(
            query_group("select * from users where a = ?"),
            "select * from users where a = ?"
        );
    }

    #[test]
    fn vendor_cache_keys_are_matched() {
        let config = Config::from_env(&laravel::config::Env::default(), "info", std::path::PathBuf::new());
        let core = Core::new(config, None);
        let rejected = |key: &str| core.reject_keys.iter().any(|m| m.matches(key));
        assert!(rejected("illuminate:queue:restart"));
        assert!(rejected("telescope:dump-watcher"));
        assert!(rejected("laravel_vapor_job_attempts:1"));
        assert!(!rejected("illuminate:cache:flexible:created:posts"));
        assert!(!rejected("posts:1"));
    }

    #[test]
    fn urls_lose_their_credentials_and_give_their_host() {
        assert_eq!(
            without_credentials("https://user:secret@api.example.com:8443/rates?x=1"),
            "https://api.example.com:8443/rates?x=1"
        );
        assert_eq!(
            without_credentials("https://example.com/a@b"),
            "https://example.com/a@b"
        );
        assert_eq!(host_of("https://api.example.com:8443/rates"), "api.example.com");
        assert_eq!(host_of("http://[::1]:8080/"), "::1");
    }

    #[test]
    fn peak_memory_is_reported() {
        assert!(peak_memory_usage() > 0);
    }
}
