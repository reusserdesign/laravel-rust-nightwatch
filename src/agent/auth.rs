//! Authenticating with Nightwatch: `POST /api/agent-auth` with the environment's token for a
//! short-lived ingest token, kept fresh as the agent's `IngestDetailsRepository` does.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::Value;

use super::log::{Logger, seconds};
use crate::core::lock;

/// What `POST /api/agent-auth` returns for the agent's token: a short-lived token for the ingest
/// URL.
#[derive(Debug, Clone)]
pub(crate) struct IngestDetails {
    pub(crate) token: String,
    pub(crate) ingest_url: String,
    pub(crate) refresh_in: u64,
    pub(crate) expires_at: Instant,
}

/// An HTTP request's failure: an answer with a status of 400 or more, or no answer.
#[derive(Debug)]
pub(crate) enum PostError {
    Status(u16, String),
    Transport(String),
}

/// Posts `body` to `url`, and returns the status and body of a successful answer.
pub(crate) async fn post(
    client: &reqwest::Client,
    url: &str,
    headers: &[(&str, String)],
    body: Vec<u8>,
) -> Result<(u16, String), PostError> {
    let mut request = client.post(url).body(body);
    for (name, value) in headers {
        request = request.header(*name, value);
    }
    let response = request
        .send()
        .await
        .map_err(|error| PostError::Transport(error.to_string()))?;
    let status = response.status().as_u16();
    let text = response
        .text()
        .await
        .map_err(|error| PostError::Transport(error.to_string()))?;
    if status >= 400 {
        return Err(PostError::Status(status, text));
    }

    Ok((status, text))
}

/// The message, stop flag, and `refresh_in` of a JSON answer, as the agent's `parseResponse`
/// methods read them.
#[derive(Debug, Clone)]
pub(crate) struct Answer {
    pub(crate) message: String,
    pub(crate) stop: bool,
    pub(crate) refresh_in: Option<f64>,
}

pub(crate) fn parse_answer(status: u16, body: &str) -> Answer {
    let mut answer = Answer {
        message: body.to_owned(),
        stop: false,
        refresh_in: None,
    };
    if let Ok(Value::Object(json)) = serde_json::from_str::<Value>(body) {
        if let Some(Value::String(message)) = json.get("message") {
            answer.message.clone_from(message);
        }
        if let Some(Value::Bool(stop)) = json.get("stop") {
            answer.stop = *stop;
        }
        answer.refresh_in = json.get("refresh_in").and_then(Value::as_f64);
    }
    if answer.message.len() > 1005 {
        let mut cut = 1000;
        while !answer.message.is_char_boundary(cut) {
            cut -= 1;
        }
        answer.message = format!("{}[...]", &answer.message[..cut]);
    }
    answer.message = format!("{status} [{}]", answer.message);

    answer
}

#[derive(Default)]
struct State {
    details: Option<IngestDetails>,
    attempted: bool,
    over_quota: bool,
    has_authenticated: bool,
    failures: usize,
    timer: Option<tokio::task::JoinHandle<()>>,
}

/// Keeps the agent's ingest details fresh: it authenticates on start, refreshes before the
/// details expire, retries failures quickly until the first success and slowly after, and backs
/// off while the account is over its quota.
pub(crate) struct Authenticator {
    pub(crate) client: reqwest::Client,
    pub(crate) url: String,
    pub(crate) headers: Vec<(&'static str, String)>,
    pub(crate) log: Logger,
    state: Mutex<State>,
    /// Lets one authentication run at a time, which the others wait for.
    refreshing: tokio::sync::Mutex<()>,
    /// Resumes ingestion once an authentication succeeds after the account went over its quota.
    pub(crate) on_under_quota: Mutex<Option<Box<dyn Fn() + Send + Sync>>>,
}

impl Authenticator {
    pub(crate) fn new(client: reqwest::Client, url: String, headers: Vec<(&'static str, String)>, log: Logger) -> Self {
        Self {
            client,
            url,
            headers,
            log,
            state: Mutex::new(State::default()),
            refreshing: tokio::sync::Mutex::new(()),
            on_under_quota: Mutex::new(None),
        }
    }

    /// The current details, authenticating first when there are none yet or they expired. It
    /// returns `None` when authentication failed.
    pub(crate) async fn get(self: &Arc<Self>) -> Option<IngestDetails> {
        if let Some(details) = self.valid() {
            return Some(details);
        }
        let _refreshing = self.refreshing.lock().await;
        if let Some(details) = self.valid() {
            return Some(details);
        }
        // A failed authentication waits for its scheduled retry, as the PHP agent's promise does.
        let (attempted, expired) = {
            let state = lock(&self.state);
            (state.attempted, state.details.is_some())
        };
        if !attempted || expired {
            self.refresh().await;
        }

        self.valid()
    }

    fn valid(&self) -> Option<IngestDetails> {
        lock(&self.state)
            .details
            .clone()
            .filter(|details| Instant::now() < details.expires_at)
    }

    /// Authenticates once, schedules the next refresh, and keeps the details, or drops them when
    /// the answer asks the agent to stop.
    pub(crate) async fn refresh(self: &Arc<Self>) {
        lock(&self.state).attempted = true;
        let started = Instant::now();
        let posted = post(&self.client, &self.url, &self.headers, b"{}".to_vec()).await;
        let duration = started.elapsed();
        let failure = match posted {
            Ok((_, body)) => match parse_details(&body) {
                Ok(details) => {
                    self.schedule(Duration::from_secs(details.refresh_in));
                    self.log
                        .info(&format!("Authentication successful [{}]", seconds(duration)));
                    let was_over_quota = {
                        let mut state = lock(&self.state);
                        let was_over_quota = state.over_quota;
                        state.over_quota = false;
                        state.has_authenticated = true;
                        state.failures = 0;
                        state.details = Some(details);
                        was_over_quota
                    };
                    if was_over_quota && let Some(resume) = &*lock(&self.on_under_quota) {
                        resume();
                    }
                    return;
                }
                Err(error) => Answer {
                    message: error,
                    stop: false,
                    refresh_in: None,
                },
            },
            Err(PostError::Status(status, body)) => parse_answer(status, &body),
            Err(PostError::Transport(error)) => Answer {
                message: error,
                stop: false,
                refresh_in: None,
            },
        };

        lock(&self.state).failures += 1;
        let retry = failure.refresh_in.unwrap_or_else(|| self.retry_in());
        self.schedule(Duration::try_from_secs_f64(retry).unwrap_or(Duration::from_secs(300)));
        self.log.error(&format!(
            "Authentication failed [{}]: {}",
            seconds(duration),
            failure.message
        ));
        if failure.stop {
            lock(&self.state).details = None;
        }
    }

    /// Backs off for `refresh_in` seconds, or 15 minutes, while the account is over its quota.
    pub(crate) fn mark_over_quota(self: &Arc<Self>, refresh_in: Option<f64>) {
        lock(&self.state).over_quota = true;
        let retry = refresh_in.unwrap_or(15.0 * 60.0);
        self.schedule(Duration::try_from_secs_f64(retry).unwrap_or(Duration::from_secs(900)));
    }

    /// Replaces the scheduled refresh with one after `delay`.
    fn schedule(self: &Arc<Self>, delay: Duration) {
        let this = Arc::downgrade(self);
        let timer = tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            if let Some(this) = this.upgrade() {
                let _refreshing = this.refreshing.lock().await;
                this.refresh().await;
            }
        });
        if let Some(previous) = lock(&self.state).timer.replace(timer) {
            previous.abort();
        }
    }

    /// How long to wait after a failure: quickly at first until the agent has authenticated once,
    /// then every five minutes, and hourly in the end.
    fn retry_in(&self) -> f64 {
        let state = lock(&self.state);
        if state.has_authenticated {
            return if state.failures < 13 { 300.0 } else { 3600.0 };
        }
        const QUICK: [f64; 8] = [2.5, 5.0, 10.0, 15.0, 30.0, 60.0, 120.0, 240.0];
        let attempt = state.failures.saturating_sub(1);
        match QUICK.get(attempt) {
            Some(delay) => *delay,
            None if attempt < QUICK.len() + 12 => 300.0,
            None => 3600.0,
        }
    }

    /// Cancels the scheduled refresh.
    pub(crate) fn stop(&self) {
        if let Some(timer) = lock(&self.state).timer.take() {
            timer.abort();
        }
    }
}

/// Reads an authentication answer, whose numbers must be integers, as PHP's `is_int` checks.
fn parse_details(body: &str) -> Result<IngestDetails, String> {
    let invalid = || format!("Invalid authentication response [{body}]");
    let Ok(Value::Object(json)) = serde_json::from_str::<Value>(body) else {
        return Err(invalid());
    };
    let (Some(Value::String(token)), Some(Value::String(ingest_url)), Some(expires_in), Some(refresh_in)) = (
        json.get("token"),
        json.get("ingest_url"),
        json.get("expires_in").and_then(Value::as_u64),
        json.get("refresh_in").and_then(Value::as_u64),
    ) else {
        return Err(invalid());
    };

    Ok(IngestDetails {
        token: token.clone(),
        ingest_url: ingest_url.clone(),
        refresh_in,
        expires_at: Instant::now() + Duration::from_secs(expires_in),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn answers_are_read_for_their_message_stop_and_refresh() {
        let answer = parse_answer(429, r#"{"message":"Over quota","stop":true,"refresh_in":60}"#);
        assert_eq!(answer.message, "429 [Over quota]");
        assert!(answer.stop);
        assert_eq!(answer.refresh_in, Some(60.0));

        let answer = parse_answer(500, "oops");
        assert_eq!(answer.message, "500 [oops]");
        assert!(!answer.stop);

        let long = "x".repeat(2000);
        assert!(parse_answer(500, &long).message.ends_with("[...]]"));
    }

    #[test]
    fn details_need_integers() {
        assert!(parse_details(r#"{"token":"t","expires_in":3600,"refresh_in":3000,"ingest_url":"u"}"#).is_ok());
        assert!(parse_details(r#"{"token":"t","expires_in":"3600","refresh_in":3000,"ingest_url":"u"}"#).is_err());
        assert!(parse_details(r#"{"token":"t","expires_in":3600.5,"refresh_in":3000,"ingest_url":"u"}"#).is_err());
        assert!(parse_details("[]").is_err());
    }
}
