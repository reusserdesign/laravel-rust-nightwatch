//! Posting records to Nightwatch, as the agent's `Ingest` does: gzipped, when the buffer would
//! pass its size threshold or some seconds after the first record, with a limit on the requests in
//! flight.

use std::io::Write as _;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use flate2::Compression;
use flate2::write::GzEncoder;

use super::auth::{Answer, Authenticator, PostError, parse_answer, post};
use super::buffer::StreamBuffer;
use super::log::{Logger, seconds};
use crate::core::lock;

struct State {
    buffer: StreamBuffer,
    timer: Option<tokio::task::JoinHandle<()>>,
    in_flight: usize,
}

pub(crate) struct Ingester {
    pub(crate) client: reqwest::Client,
    pub(crate) headers: Vec<(&'static str, String)>,
    pub(crate) auth: Arc<Authenticator>,
    pub(crate) log: Logger,
    pub(crate) max_duration: Duration,
    pub(crate) limit: usize,
    state: Mutex<State>,
    idle: tokio::sync::Notify,
}

impl Ingester {
    pub(crate) fn new(
        client: reqwest::Client,
        headers: Vec<(&'static str, String)>,
        auth: Arc<Authenticator>,
        log: Logger,
        threshold: usize,
        max_duration: Duration,
        limit: usize,
    ) -> Self {
        Self {
            client,
            headers,
            auth,
            log,
            max_duration,
            limit,
            state: Mutex::new(State {
                buffer: StreamBuffer::new(threshold),
                timer: None,
                in_flight: 0,
            }),
            idle: tokio::sync::Notify::new(),
        }
    }

    /// Adds a payload, a JSON array of records.
    pub(crate) fn write(self: &Arc<Self>, payload: &str) {
        let mut state = lock(&self.state);
        if state.buffer.is_not_empty() && state.buffer.will_exceed_threshold_with(payload) {
            Self::cancel_delay(&mut state);
            self.digest(&mut state);
        }
        state.buffer.write(payload);
        if state.buffer.reached_threshold() {
            Self::cancel_delay(&mut state);
            self.digest(&mut state);
        } else if state.buffer.is_not_empty() && state.timer.is_none() {
            let this = Arc::downgrade(self);
            let delay = self.max_duration;
            state.timer = Some(tokio::spawn(async move {
                tokio::time::sleep(delay).await;
                if let Some(this) = this.upgrade() {
                    let mut state = lock(&this.state);
                    state.timer = None;
                    this.digest(&mut state);
                }
            }));
        }
    }

    /// Sends what is buffered and waits for every request in flight.
    pub(crate) async fn force_digest(self: &Arc<Self>) {
        {
            let mut state = lock(&self.state);
            Self::cancel_delay(&mut state);
            if state.buffer.is_not_empty() {
                self.digest(&mut state);
            }
        }
        loop {
            let idle = self.idle.notified();
            if lock(&self.state).in_flight == 0 {
                return;
            }
            idle.await;
        }
    }

    /// Drops every record until the account is back under its quota.
    pub(crate) fn pause(&self) {
        let mut state = lock(&self.state);
        state.buffer.flush();
        state.buffer.paused = true;
    }

    pub(crate) fn resume(&self) {
        lock(&self.state).buffer.paused = false;
    }

    fn cancel_delay(state: &mut State) {
        if let Some(timer) = state.timer.take() {
            timer.abort();
        }
    }

    fn digest(self: &Arc<Self>, state: &mut State) {
        if state.buffer.paused {
            return;
        }
        let payload = state.buffer.pull();
        if state.in_flight >= self.limit {
            self.log.error(&format!(
                "Ingest failed [0s]: Exceeded concurrent request limit. [{}] requests are processing",
                self.limit
            ));
            return;
        }
        let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
        let compressed = encoder.write_all(&payload).and_then(|()| encoder.finish());
        let Ok(compressed) = compressed else {
            self.log.error("Ingest failed [0s]: Unable to compress payload.");
            return;
        };

        state.in_flight += 1;
        let this = Arc::clone(self);
        tokio::spawn(async move {
            this.send(compressed).await;
            lock(&this.state).in_flight -= 1;
            this.idle.notify_waiters();
        });
    }

    /// Posts one compressed payload and handles the answer.
    async fn send(self: &Arc<Self>, body: Vec<u8>) {
        let details = self.auth.get().await;
        let started = Instant::now();
        let posted = match details {
            None => Err(PostError::Transport("No authentication details".to_owned())),
            Some(details) if Instant::now() >= details.expires_at => {
                Err(PostError::Transport("Authentication token expired".to_owned()))
            }
            Some(details) => {
                let mut headers = self.headers.clone();
                headers.push(("authorization", format!("Bearer {}", details.token)));
                post(&self.client, &details.ingest_url, &headers, body).await
            }
        };
        let duration = started.elapsed();

        match posted {
            Ok((status, answer)) => {
                let answer = parse_answer(status, &answer);
                if answer.stop {
                    self.stop(&answer, duration, "Ingest attempted");
                    return;
                }
                self.log.info(&format!("Ingest successful [{}]", seconds(duration)));
            }
            Err(PostError::Status(status, body)) => {
                let answer = parse_answer(status, &body);
                if answer.stop {
                    self.stop(&answer, duration, "Ingest failed");
                    return;
                }
                self.log
                    .error(&format!("Ingest failed [{}]: {}", seconds(duration), answer.message));
            }
            Err(PostError::Transport(error)) => {
                self.log
                    .error(&format!("Ingest failed [{}]: {error}", seconds(duration)));
            }
        }
    }

    /// Pauses ingestion until the account is back under its quota.
    fn stop(&self, answer: &Answer, duration: Duration, label: &str) {
        self.pause();
        self.auth.mark_over_quota(answer.refresh_in);
        self.log
            .error(&format!("{label} [{}]: {}", seconds(duration), answer.message));
    }
}
