//! Fakes of both ends of Nightwatch for tests: [`FakeAgent`] stands in for the local agent an
//! application sends its records to, and [`FakeIngest`] stands in for Nightwatch's API that the
//! agent authenticates with and posts records to. Neither talks to the network beyond the loopback
//! interface, and each runs on a thread of its own, so a test's runtime never waits on itself.
//!
//! Point an application at the fake agent with its environment:
//!
//! ```no_run
//! use laravel::Application;
//! use laravel::testing::prelude::*;
//! use laravel_nightwatch::Nightwatch;
//! use laravel_nightwatch::testing::{self, FakeAgent};
//!
//! # async fn example() {
//! testing::install();
//! let agent = FakeAgent::start();
//! let app = Application::configure()
//!     .for_testing(env!("CARGO_MANIFEST_DIR"))
//!     .with_envs(agent.env())
//!     .with_providers(|providers| {
//!         providers.add(Nightwatch::new());
//!     })
//!     .create();
//!
//! app.get("/").await.assert_ok();
//! let request = agent.assert_recorded("request").await;
//! # }
//! ```

use std::io::{Read as _, Write as _};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, Once};
use std::time::{Duration, Instant};

use serde_json::Value;
use tracing_subscriber::Registry;
use tracing_subscriber::layer::SubscriberExt as _;

use crate::NightwatchLayer;
use crate::address::Address;
use crate::core::lock;
use crate::wire::{self, Payload};

/// The `NIGHTWATCH_TOKEN` that [`FakeAgent::env`] sets.
pub const TOKEN: &str = "nightwatch-test-token";

/// The token the fake Nightwatch API's authentication hands out.
pub const INGEST_TOKEN: &str = "ingest-token";

/// How long the `wait` methods wait.
const WAIT: Duration = Duration::from_secs(5);

/// Installs a `tracing` subscriber with the [`NightwatchLayer`] as the process's default, once.
///
/// An application records its work through the layer that `Application::run` installs with the
/// application's logger. Tests don't run the logger, so install the layer before the first test
/// application handles anything. It does nothing when the process already has a default
/// subscriber.
pub fn install() {
    static INSTALL: Once = Once::new();
    INSTALL.call_once(|| {
        let _ = tracing::subscriber::set_global_default(Registry::default().with(NightwatchLayer::new()));
    });
}

/// The type of a record, its `t` field, such as `request` or `query`.
#[must_use]
pub fn record_type(record: &Value) -> &str {
    record.get("t").and_then(Value::as_str).unwrap_or_default()
}

fn of_types(records: &[Value], types: &[&str]) -> Vec<Value> {
    records
        .iter()
        .filter(|record| types.is_empty() || types.contains(&record_type(record)))
        .cloned()
        .collect()
}

/// One framed payload the fake agent received.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReceivedPayload {
    /// The payload's version, `v1`.
    pub version: String,
    /// The token hash the application sent.
    pub token_hash: String,
    /// The payload's body: a JSON array of records, or `PING`.
    pub body: String,
}

#[derive(Default)]
struct AgentState {
    payloads: Vec<ReceivedPayload>,
    records: Vec<Value>,
}

/// A fake local Nightwatch agent. It acknowledges every complete payload, as the real agent does,
/// and keeps the records.
pub struct FakeAgent {
    address: Address,
    state: Arc<Mutex<AgentState>>,
    dir: Option<PathBuf>,
}

impl std::fmt::Debug for FakeAgent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FakeAgent")
            .field("address", &self.address)
            .finish_non_exhaustive()
    }
}

impl FakeAgent {
    /// Starts a fake agent on a free loopback port.
    ///
    /// # Panics
    ///
    /// Panics when it can't listen.
    #[must_use]
    pub fn start() -> Self {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("the fake agent listens on a free port");
        let address = Address::Tcp(listener.local_addr().expect("a bound address").to_string());
        let state = Arc::new(Mutex::new(AgentState::default()));
        let accepting = Arc::clone(&state);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                let state = Arc::clone(&accepting);
                std::thread::spawn(move || serve(stream, &state));
            }
        });

        Self {
            address,
            state,
            dir: None,
        }
    }

    /// Starts a fake agent on a Unix domain socket in a new temporary directory, for testing an
    /// application configured with a `unix:` `NIGHTWATCH_INGEST_URI`.
    ///
    /// # Panics
    ///
    /// Panics when it can't listen.
    #[cfg(unix)]
    #[must_use]
    pub fn start_on_socket() -> Self {
        let dir = short_temp_dir();
        let path = dir.join("nightwatch.sock");
        let listener = std::os::unix::net::UnixListener::bind(&path).expect("the fake agent listens on a socket");
        let state = Arc::new(Mutex::new(AgentState::default()));
        let accepting = Arc::clone(&state);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                let state = Arc::clone(&accepting);
                std::thread::spawn(move || serve(stream, &state));
            }
        });

        Self {
            address: Address::Unix(path),
            state,
            dir: Some(dir),
        }
    }

    /// The value to set as `NIGHTWATCH_INGEST_URI`: the host and port, or `unix://` and the
    /// socket's path.
    #[must_use]
    pub fn uri(&self) -> String {
        self.address.to_string()
    }

    /// `NIGHTWATCH_TOKEN` and `NIGHTWATCH_INGEST_URI` for the fake agent, for `with_envs`.
    #[must_use]
    pub fn env(&self) -> [(&'static str, String); 2] {
        [
            ("NIGHTWATCH_TOKEN", TOKEN.to_owned()),
            ("NIGHTWATCH_INGEST_URI", self.uri()),
        ]
    }

    /// Every payload received, `PING`s included.
    #[must_use]
    pub fn payloads(&self) -> Vec<ReceivedPayload> {
        lock(&self.state).payloads.clone()
    }

    /// Every record received of the given types, or of any type when `types` is empty.
    #[must_use]
    pub fn records(&self, types: &[&str]) -> Vec<Value> {
        of_types(&lock(&self.state).records, types)
    }

    /// Waits up to five seconds for `count` records of the given types, or of any, and returns
    /// them.
    ///
    /// # Panics
    ///
    /// Panics when they don't arrive.
    pub async fn wait_for(&self, count: usize, types: &[&str]) -> Vec<Value> {
        let deadline = Instant::now() + WAIT;
        loop {
            let records = self.records(types);
            if records.len() >= count {
                return records;
            }
            assert!(
                Instant::now() < deadline,
                "the fake agent got {} records of types {types:?}, not {count}: {:?}",
                records.len(),
                self.records(&[])
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Waits for a record of type `kind`, and returns the first.
    ///
    /// # Panics
    ///
    /// Panics when none arrives.
    pub async fn assert_recorded(&self, kind: &str) -> Value {
        self.wait_for(1, &[kind]).await.swap_remove(0)
    }

    /// Fails unless no record of the given types, or of any type, arrived.
    ///
    /// # Panics
    ///
    /// Panics when one did.
    pub fn assert_nothing_recorded(&self, types: &[&str]) {
        let records = self.records(types);
        assert!(records.is_empty(), "the fake agent got records: {records:?}");
    }
}

impl Drop for FakeAgent {
    fn drop(&mut self) {
        if let Some(dir) = &self.dir {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

/// A short temporary directory, since socket paths are limited to about 100 bytes.
#[cfg(unix)]
fn short_temp_dir() -> PathBuf {
    let id = crate::hashing::uuid();
    let dir = PathBuf::from("/tmp").join(format!("nw-{}", &id[..8]));
    std::fs::create_dir_all(&dir).expect("a temporary directory");
    dir
}

fn serve(mut stream: impl std::io::Read + std::io::Write, state: &Mutex<AgentState>) {
    let mut payload = Payload::default();
    let mut buffer = [0_u8; 32 * 1024];
    while !payload.complete {
        match stream.read(&mut buffer) {
            Ok(0) | Err(_) => return,
            Ok(n) => payload.append(&buffer[..n]),
        }
    }
    let _ = stream.write_all(wire::ACK.as_bytes());

    let body = payload.body();
    let mut state = lock(state);
    if body != wire::PING
        && let Ok(Value::Array(records)) = serde_json::from_str(&body)
    {
        state.records.extend(records);
    }
    state.payloads.push(ReceivedPayload {
        version: payload.version,
        token_hash: payload.token_hash,
        body,
    });
}

/// One request the fake Nightwatch API received, with its body decompressed.
#[derive(Debug, Clone)]
pub struct IngestRequest {
    /// The request's path, such as `/api/ingest`.
    pub path: String,
    /// The request's headers.
    pub headers: http::HeaderMap,
    /// The request's body, gunzipped.
    pub body: Vec<u8>,
}

#[derive(Default)]
struct IngestState {
    auth: Vec<IngestRequest>,
    ingests: Vec<IngestRequest>,
    deployments: Vec<IngestRequest>,
    records: Vec<Value>,
    auth_answer: Option<(u16, String)>,
    ingest_answer: Option<(u16, String)>,
}

/// A fake Nightwatch API: `POST /api/agent-auth`, `POST /api/ingest`, and
/// `POST /api/deployments`. Its authentication answers a token that lasts an hour unless told
/// otherwise.
pub struct FakeIngest {
    url: String,
    state: Arc<Mutex<IngestState>>,
}

impl std::fmt::Debug for FakeIngest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FakeIngest")
            .field("url", &self.url)
            .finish_non_exhaustive()
    }
}

impl FakeIngest {
    /// Starts a fake Nightwatch API on a free loopback port.
    ///
    /// # Panics
    ///
    /// Panics when it can't listen.
    #[must_use]
    pub fn start() -> Self {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("the fake API listens on a free port");
        let url = format!("http://{}", listener.local_addr().expect("a bound address"));
        let state = Arc::new(Mutex::new(IngestState::default()));
        let serving = Arc::clone(&state);
        let ingest_url = format!("{url}/api/ingest");
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { return };
                let state = Arc::clone(&serving);
                let ingest_url = ingest_url.clone();
                std::thread::spawn(move || serve_http(stream, &state, &ingest_url));
            }
        });

        Self { url, state }
    }

    /// The API's base URL, for `NIGHTWATCH_BASE_URL`.
    #[must_use]
    pub fn url(&self) -> &str {
        &self.url
    }

    /// Makes authentication answer with `status` and `body`.
    pub fn answer_auth(&self, status: u16, body: impl Into<String>) {
        lock(&self.state).auth_answer = Some((status, body.into()));
    }

    /// Makes ingestion answer with `status` and `body`, such as
    /// `{"message":"Over quota","stop":true,"refresh_in":60}`.
    pub fn answer_ingest(&self, status: u16, body: impl Into<String>) {
        lock(&self.state).ingest_answer = Some((status, body.into()));
    }

    /// The agent's authentication requests.
    #[must_use]
    pub fn auth_requests(&self) -> Vec<IngestRequest> {
        lock(&self.state).auth.clone()
    }

    /// The agent's ingest requests.
    #[must_use]
    pub fn ingest_requests(&self) -> Vec<IngestRequest> {
        lock(&self.state).ingests.clone()
    }

    /// The requests `nightwatch:deploy` sent.
    #[must_use]
    pub fn deployments(&self) -> Vec<IngestRequest> {
        lock(&self.state).deployments.clone()
    }

    /// The records ingested, of the given types, or of any type when `types` is empty.
    #[must_use]
    pub fn records(&self, types: &[&str]) -> Vec<Value> {
        of_types(&lock(&self.state).records, types)
    }

    /// Waits up to five seconds until `done` returns `true`.
    ///
    /// # Panics
    ///
    /// Panics when it doesn't.
    pub async fn wait_until(&self, mut done: impl FnMut(&Self) -> bool) {
        let deadline = Instant::now() + WAIT;
        while !done(self) {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for the fake Nightwatch API"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }
}

/// Serves one HTTP/1.1 request, which is all the agent's client and `nightwatch:deploy` send on a
/// connection the fake closes.
fn serve_http(mut stream: std::net::TcpStream, state: &Mutex<IngestState>, ingest_url: &str) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
    let mut data = Vec::new();
    let mut buffer = [0_u8; 32 * 1024];
    let (head_end, content_length) = loop {
        match stream.read(&mut buffer) {
            Ok(0) | Err(_) => return,
            Ok(n) => data.extend_from_slice(&buffer[..n]),
        }
        if let Some(end) = data.windows(4).position(|window| window == b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&data[..end]).to_ascii_lowercase();
            let length = head
                .lines()
                .find_map(|line| line.strip_prefix("content-length:"))
                .and_then(|length| length.trim().parse::<usize>().ok())
                .unwrap_or(0);
            break (end + 4, length);
        }
    };
    while data.len() < head_end + content_length {
        match stream.read(&mut buffer) {
            Ok(0) | Err(_) => return,
            Ok(n) => data.extend_from_slice(&buffer[..n]),
        }
    }

    let head = String::from_utf8_lossy(&data[..head_end]).into_owned();
    let mut lines = head.split("\r\n");
    let request_line = lines.next().unwrap_or_default();
    let mut parts = request_line.split(' ');
    let (method, path) = (parts.next().unwrap_or_default(), parts.next().unwrap_or_default());
    let mut headers = http::HeaderMap::new();
    for line in lines {
        if let Some((name, value)) = line.split_once(':')
            && let (Ok(name), Ok(value)) = (
                http::HeaderName::from_bytes(name.trim().as_bytes()),
                http::HeaderValue::from_str(value.trim()),
            )
        {
            headers.append(name, value);
        }
    }
    let mut body = data[head_end..head_end + content_length].to_vec();
    if headers
        .get("content-encoding")
        .is_some_and(|encoding| encoding == "gzip")
    {
        let mut decoded = Vec::new();
        if flate2::read::GzDecoder::new(body.as_slice())
            .read_to_end(&mut decoded)
            .is_err()
            || decoded.is_empty()
        {
            respond(&mut stream, 400, r#"{"message":"Bad gzip."}"#);
            return;
        }
        body = decoded;
    }

    let request = IngestRequest {
        path: path.to_owned(),
        headers: headers.clone(),
        body: body.clone(),
    };
    let (status, answer) = {
        let mut state = lock(state);
        match (method, path) {
            ("POST", "/api/agent-auth") => {
                state.auth.push(request);
                state.auth_answer.clone().unwrap_or_else(|| {
                    (
                        200,
                        serde_json::json!({
                            "token": INGEST_TOKEN,
                            "expires_in": 3600,
                            "refresh_in": 3000,
                            "ingest_url": ingest_url,
                        })
                        .to_string(),
                    )
                })
            }
            ("POST", "/api/ingest") => {
                state.ingests.push(request);
                let authorized = headers
                    .get("authorization")
                    .is_some_and(|value| value.to_str().ok() == Some(&format!("Bearer {INGEST_TOKEN}")));
                if authorized {
                    let answer = state
                        .ingest_answer
                        .clone()
                        .unwrap_or_else(|| (200, r#"{"message":"OK"}"#.to_owned()));
                    if answer.0 < 300
                        && let Ok(Value::Object(batch)) = serde_json::from_slice::<Value>(&body)
                        && let Some(Value::Array(records)) = batch.get("records")
                    {
                        state.records.extend(records.iter().cloned());
                    }
                    answer
                } else {
                    (401, r#"{"message":"Unauthenticated."}"#.to_owned())
                }
            }
            ("POST", "/api/deployments") => {
                state.deployments.push(request);
                (200, "{}".to_owned())
            }
            _ => (404, r#"{"message":"Not found."}"#.to_owned()),
        }
    };
    respond(&mut stream, status, &answer);
}

fn respond(stream: &mut std::net::TcpStream, status: u16, body: &str) {
    let response = format!(
        "HTTP/1.1 {status} Fake\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.write_all(response.as_bytes());
    let _ = stream.flush();
}
