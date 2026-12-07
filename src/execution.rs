//! The state of one request, command, job attempt, or scheduled task, as laravel/nightwatch's
//! `RequestState` and `CommandState` are, with its own buffer of records. Rust serves many at once,
//! so each has its own.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant, SystemTime};

use crate::core::Core;
use crate::hooks::UserDetails;
use crate::records::{Counters, ExecutionFields, Record, TINY_TEXT, restrict};

/// Execution stages, as laravel/nightwatch's `ExecutionStage` names them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Stage {
    Bootstrap,
    BeforeMiddleware,
    Action,
    Render,
    AfterMiddleware,
    Sending,
    Terminating,
    End,
}

impl Stage {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Bootstrap => "bootstrap",
            Self::BeforeMiddleware => "before_middleware",
            Self::Action => "action",
            Self::Render => "render",
            Self::AfterMiddleware => "after_middleware",
            Self::Sending => "sending",
            Self::Terminating => "terminating",
            Self::End => "end",
        }
    }

    const fn index(self) -> usize {
        self as usize
    }
}

/// What started an execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Source {
    Request,
    Command,
    Job,
    Schedule,
}

impl Source {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Request => "request",
            Self::Command => "command",
            Self::Job => "job",
            Self::Schedule => "schedule",
        }
    }
}

/// Builds a record when the buffer is sent, so fields only known at the end, such as the user,
/// are filled in.
pub(crate) type Resolver = Box<dyn FnOnce(&Execution) -> Option<Record> + Send>;

/// An exception the execution reported, which stays handled unless the execution fails with it.
#[derive(Debug, Default)]
pub(crate) struct Reported {
    pub(crate) handled: AtomicBool,
    pub(crate) message: String,
}

pub(crate) struct State {
    pub(crate) started: SystemTime,
    pub(crate) started_at: Instant,
    pub(crate) stage: Stage,
    stage_at: Instant,
    durations: [Duration; 8],
    pub(crate) count: Counters,
    pub(crate) preview: String,
    pub(crate) user_id: String,
    pub(crate) user: Option<UserDetails>,
    pub(crate) sampling: bool,
    pub(crate) paused: u32,
    buffer: VecDeque<Resolver>,
    ingesting: bool,
    pub(crate) finished: bool,
    /// The command's or task's name.
    pub(crate) name: String,
    /// The exceptions reported, newest last, whose handled flags the end of the execution settles.
    pub(crate) reported: Vec<Arc<Reported>>,
    /// The mailable of each email rendered, by message ID, for the email's record once it's sent.
    pub(crate) mailables: Vec<(String, String)>,
    /// The request's route: its handler, URI pattern, and domain.
    pub(crate) route: Option<(String, String, String)>,
    /// The request's input, kept for a failure's payload.
    pub(crate) payload: Option<serde_json::Map<String, serde_json::Value>>,
}

pub(crate) struct Execution {
    pub(crate) core: Arc<Core>,
    pub(crate) source: Source,
    pub(crate) trace: String,
    pub(crate) id: String,
    state: Mutex<State>,
}

impl std::fmt::Debug for Execution {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Execution")
            .field("source", &self.source)
            .field("trace", &self.trace)
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl Execution {
    pub(crate) fn new(core: Arc<Core>, source: Source, trace: Option<String>, id: Option<String>) -> Self {
        let trace = trace
            .filter(|trace| !trace.is_empty())
            .unwrap_or_else(crate::hashing::uuid);
        let id = id.unwrap_or_else(|| trace.clone());
        let now = Instant::now();

        Self {
            core,
            source,
            trace,
            id,
            state: Mutex::new(State {
                started: SystemTime::now(),
                started_at: now,
                stage: Stage::Bootstrap,
                stage_at: now,
                durations: [Duration::ZERO; 8],
                count: Counters::default(),
                preview: String::new(),
                user_id: String::new(),
                user: None,
                sampling: true,
                paused: 0,
                buffer: VecDeque::new(),
                ingesting: false,
                finished: false,
                name: String::new(),
                reported: Vec::new(),
                mailables: Vec::new(),
                route: None,
                payload: None,
            }),
        }
    }

    pub(crate) fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Decides, with probability `rate`, whether the execution's records are sent, as
    /// `Nightwatch::sample` does. A rate outside 0 to 1 is 0.
    pub(crate) fn sample(&self, rate: f64) -> bool {
        let sampled = decide(rate);
        self.state().sampling = sampled;
        sampled
    }

    pub(crate) fn is_sampling(&self) -> bool {
        self.state().sampling
    }

    pub(crate) fn is_paused(&self) -> bool {
        let state = self.state();
        state.paused > 0 || state.finished
    }

    /// Moves the execution to `stage`, recording how long the last one took.
    pub(crate) fn enter(&self, stage: Stage) {
        let mut state = self.state();
        if state.stage == stage {
            return;
        }
        let now = Instant::now();
        let index = state.stage.index();
        let elapsed = now.saturating_duration_since(state.stage_at);
        state.durations[index] += elapsed;
        state.stage = stage;
        state.stage_at = now;
    }

    pub(crate) fn stage(&self) -> Stage {
        self.state().stage
    }

    pub(crate) fn duration_of(&self, stage: Stage) -> Duration {
        self.state().durations[stage.index()]
    }

    /// The fields a record of work in the execution carries. The user and preview are read when
    /// the record is sent.
    pub(crate) fn fields(&self, group: Option<String>, stage: Stage) -> ExecutionFields {
        let state = self.state();
        ExecutionFields {
            deploy: self.core.deploy.clone(),
            server: self.core.server.clone(),
            _group: group,
            trace_id: self.trace.clone(),
            execution_source: self.source.as_str(),
            execution_id: self.id.clone(),
            execution_preview: restrict(&state.preview, TINY_TEXT),
            execution_stage: stage.as_str(),
            user: state.user_id.clone(),
        }
    }

    /// Buffers a record, sending the buffer once it holds `event_buffer` records while the
    /// execution is sampled, or dropping the oldest record otherwise, as `RecordsBuffer` does.
    pub(crate) fn write(&self, record: Resolver) {
        let limit = self.core.config.ingest.event_buffer.max(1);
        let full = {
            let mut state = self.state();
            if state.ingesting || state.finished {
                return;
            }
            if state.buffer.len() >= limit {
                state.buffer.pop_front();
            }
            state.buffer.push_back(record);
            state.buffer.len() >= limit && state.sampling
        };
        if full {
            self.digest();
        }
    }

    /// Sends the buffered records.
    pub(crate) fn digest(&self) {
        let records: Vec<Resolver> = self.state().buffer.drain(..).collect();
        self.send(records);
    }

    /// Resolves records, lets the ingesting hooks see them, and sends them to the agent.
    fn send(&self, records: Vec<Resolver>) {
        let resolved: Vec<Record> = records.into_iter().filter_map(|resolve| resolve(self)).collect();
        if resolved.is_empty() {
            return;
        }
        self.state().ingesting = true;
        let allowed = self.core.ingesting(&resolved);
        self.state().ingesting = false;
        if allowed {
            self.core.send(&resolved);
        }
    }

    /// Sends the buffered records when the execution is sampled, and drops them otherwise, as
    /// `Core::finishExecution` does.
    pub(crate) fn finish(&self) {
        let sampling = {
            let state = self.state();
            if state.finished {
                return;
            }
            state.sampling
        };
        if sampling {
            self.digest();
        }
        let mut state = self.state();
        state.finished = true;
        state.buffer.clear();
    }

    /// The execution's counts, for its own record.
    pub(crate) fn counters(&self) -> Counters {
        let state = self.state();
        let mut counters = state.count.clone();
        counters.peak_memory_usage = crate::core::peak_memory_usage();
        counters.exception_preview = restrict(&counters.exception_preview, TINY_TEXT);
        counters
    }

    /// Marks the latest reported exception with `message`, or the latest of all when `message`
    /// is `None`, as the one the execution failed with.
    pub(crate) fn fail_with(&self, message: Option<&str>) {
        let mut state = self.state();
        let found = state
            .reported
            .iter()
            .rev()
            .find(|reported| message.is_none_or(|message| reported.message == message))
            .cloned();
        if let Some(reported) = found {
            reported.handled.store(false, Ordering::Relaxed);
            state.count.exception_preview = reported.message.clone();
        }
    }

    /// Remembers the authenticated user.
    pub(crate) fn set_user(&self, id: &str, details: Option<UserDetails>) {
        let mut state = self.state();
        state.user_id = restrict(id, TINY_TEXT);
        if details.is_some() {
            state.user = details;
        }
    }
}

/// Decides with probability `rate`. A rate outside 0 to 1 is 0.
pub(crate) fn decide(rate: f64) -> bool {
    if !(0.0..=1.0).contains(&rate) {
        return false;
    }
    rate >= 1.0 || random() < rate
}

/// A random number from 0 up to 1.
fn random() -> f64 {
    use std::hash::{BuildHasher as _, Hasher as _};

    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let mut hasher = std::collections::hash_map::RandomState::new().build_hasher();
    hasher.write_u64(COUNTER.fetch_add(1, Ordering::Relaxed));
    hasher.write_u128(
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos(),
    );
    #[expect(clippy::cast_precision_loss, reason = "53 random bits fit a double exactly")]
    let fraction = (hasher.finish() >> 11) as f64 / (1_u64 << 53) as f64;
    fraction
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rates_decide_as_laravel_nightwatch_does() {
        assert!(decide(1.0));
        assert!(!decide(0.0));
        assert!(!decide(1.5));
        assert!(!decide(-0.1));
        let kept = (0..10_000).filter(|_| decide(0.5)).count();
        assert!((4_000..6_000).contains(&kept), "{kept}");
    }

    #[test]
    fn random_numbers_are_below_one() {
        assert!((0..1_000).map(|_| random()).all(|n| (0.0..1.0).contains(&n)));
    }
}
