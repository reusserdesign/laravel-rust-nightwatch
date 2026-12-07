use std::io::{Read as _, Write as _};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use laravel_nightwatch::address::{Address, Listener};
use laravel_nightwatch::agent::{self, AgentConfig, AgentError, LogLevel, Output};
use laravel_nightwatch::hashing::token_hash;
use laravel_nightwatch::testing::{FakeIngest, INGEST_TOKEN, TOKEN};
use laravel_nightwatch::wire;

/// A running agent, on a thread of its own, and the lines it wrote.
struct Running {
    address: Address,
    lines: Arc<Mutex<Vec<(Output, String)>>>,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    done: std::sync::mpsc::Receiver<Result<(), AgentError>>,
}

impl Running {
    fn start(ingest: &FakeIngest, configure: impl FnOnce(&mut AgentConfig) + Send + 'static) -> Self {
        let lines = Arc::new(Mutex::new(Vec::new()));
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let (listening, address) = std::sync::mpsc::channel();
        let (finished, done) = std::sync::mpsc::channel();
        let base_url = ingest.url().to_owned();
        let written = Arc::clone(&lines);
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Runtime::new().unwrap();
            runtime.block_on(async move {
                let mut config = AgentConfig::new(TOKEN);
                config.base_url = base_url;
                config.listener = Some(Listener::bind(&Address::Tcp("127.0.0.1:0".into()), None).await.unwrap());
                config.max_buffer_duration = Duration::from_millis(20);
                config.server = "web-1".into();
                config.log_level = LogLevel::Verbose;
                config.writer = Arc::new(move |output, line| written.lock().unwrap().push((output, line.to_owned())));
                config.on_listening = Some(Box::new(move |address| listening.send(address.clone()).unwrap()));
                configure(&mut config);
                let result = agent::run(config, async {
                    let _ = stopped.await;
                })
                .await;
                let _ = finished.send(result);
            });
        });
        let address = address.recv_timeout(Duration::from_secs(5)).expect("the agent listens");

        Self {
            address,
            lines,
            stop: Some(stop),
            done,
        }
    }

    fn send(&self, token_hash: &str, body: &str) -> String {
        let Address::Tcp(address) = &self.address else {
            panic!("not TCP");
        };
        let mut stream = std::net::TcpStream::connect(address).unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        stream.write_all(&wire::frame(token_hash, body)).unwrap();
        let mut answer = String::new();
        let _ = stream.read_to_string(&mut answer);
        answer
    }

    fn send_raw(&self, bytes: &[u8]) {
        let Address::Tcp(address) = &self.address else {
            panic!("not TCP");
        };
        let mut stream = std::net::TcpStream::connect(address).unwrap();
        stream.write_all(bytes).unwrap();
    }

    fn lines(&self) -> Vec<String> {
        self.lines
            .lock()
            .unwrap()
            .iter()
            .map(|(_, line)| line.clone())
            .collect()
    }

    async fn wait_for_line(&self, needle: &str) {
        for _ in 0..500 {
            if self.lines().iter().any(|line| line.contains(needle)) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("the agent didn't write `{needle}`: {:?}", self.lines());
    }

    fn stop(mut self) -> Result<(), AgentError> {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        self.done
            .recv_timeout(Duration::from_secs(10))
            .expect("the agent stops")
    }
}

fn record(kind: &str) -> String {
    format!(r#"[{{"v":1,"t":"{kind}","timestamp":1.5}}]"#)
}

#[tokio::test]
async fn the_agent_authenticates_and_ships_records_gzipped() {
    let ingest = FakeIngest::start();
    let agent = Running::start(&ingest, |_| {});

    assert_eq!(agent.send(&token_hash(TOKEN), &record("request")), "2:OK");
    assert_eq!(agent.send(&token_hash(TOKEN), &record("query")), "2:OK");
    ingest.wait_until(|ingest| ingest.records(&[]).len() == 2).await;

    let auth = &ingest.auth_requests()[0];
    assert_eq!(auth.headers["authorization"], format!("Bearer {TOKEN}"));
    assert_eq!(auth.headers["nightwatch-server"], "web-1");
    assert_eq!(
        auth.headers["user-agent"],
        format!("NightwatchAgent/{}", laravel_nightwatch::VERSION)
    );
    let ingested = &ingest.ingest_requests()[0];
    assert_eq!(ingested.headers["content-encoding"], "gzip");
    assert_eq!(ingested.headers["authorization"], format!("Bearer {INGEST_TOKEN}"));
    assert_eq!(
        String::from_utf8(ingested.body.clone()).unwrap(),
        r#"{"records":[{"v":1,"t":"request","timestamp":1.5},{"v":1,"t":"query","timestamp":1.5}]}"#
    );
    agent.wait_for_line("[INFO] Ingest successful").await;
    assert!(agent.lines()[0].contains("[INFO] Nightwatch agent initiated: Listening on [127.0.0.1:"));
    assert!(
        agent
            .lines()
            .iter()
            .any(|line| line.contains("Authentication successful"))
    );
    agent.stop().unwrap();
}

#[tokio::test]
async fn a_full_buffer_is_sent_at_once() {
    let ingest = FakeIngest::start();
    let agent = Running::start(&ingest, |config| {
        config.max_buffer_bytes = 50;
        config.max_buffer_duration = Duration::from_secs(60);
    });

    agent.send(&token_hash(TOKEN), &record("request"));
    agent.send(&token_hash(TOKEN), &record("query"));
    ingest.wait_until(|ingest| !ingest.records(&[]).is_empty()).await;
    assert_eq!(ingest.ingest_requests().len(), 1);
    agent.stop().unwrap();
    assert_eq!(ingest.records(&[]).len(), 2);
}

#[tokio::test]
async fn pings_and_foreign_tokens_are_not_shipped() {
    let ingest = FakeIngest::start();
    let agent = Running::start(&ingest, |_| {});

    assert_eq!(agent.send(&token_hash(TOKEN), wire::PING), "2:OK");
    assert_eq!(agent.send("1234567", &record("request")), "2:OK");
    agent.wait_for_line("Incoming token hash mismatch!").await;
    agent.wait_for_line("[DEBUG] Ping received").await;
    agent.stop().unwrap();
    assert!(ingest.records(&[]).is_empty());
}

#[tokio::test]
async fn an_incomplete_payload_is_reported() {
    let ingest = FakeIngest::start();
    let agent = Running::start(&ingest, |_| {});

    agent.send_raw(b"99:v1:abc1234:[]");
    agent
        .wait_for_line("Connection error: Incomplete payload received. Length: [99] Value: [[]]")
        .await;
    agent.stop().unwrap();
}

#[tokio::test]
async fn a_new_payload_version_stops_the_agent_after_sending_the_buffer() {
    let ingest = FakeIngest::start();
    let agent = Running::start(&ingest, |config| config.max_buffer_duration = Duration::from_secs(60));

    agent.send(&token_hash(TOKEN), &record("request"));
    agent.send_raw(format!("13:v2:{}:[]", token_hash(TOKEN)).as_bytes());
    let result = agent.done.recv_timeout(Duration::from_secs(10)).unwrap();
    assert!(matches!(result, Err(AgentError::PayloadVersionChanged)), "{result:?}");
    assert_eq!(ingest.records(&[]).len(), 1);
}

#[tokio::test]
async fn stopping_sends_the_buffer() {
    let ingest = FakeIngest::start();
    let agent = Running::start(&ingest, |config| config.max_buffer_duration = Duration::from_secs(60));

    agent.send(&token_hash(TOKEN), &record("request"));
    let lines = Arc::clone(&agent.lines);
    agent.stop().unwrap();
    assert_eq!(ingest.records(&[]).len(), 1);
    assert!(
        lines
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .1
            .ends_with("[INFO] Shutting down")
    );
}

#[tokio::test]
async fn over_quota_pauses_until_authentication_succeeds_again() {
    let ingest = FakeIngest::start();
    ingest.answer_ingest(429, r#"{"message":"Over quota","stop":true,"refresh_in":0.2}"#);
    let agent = Running::start(&ingest, |_| {});

    agent.send(&token_hash(TOKEN), &record("request"));
    agent.wait_for_line("Ingest failed").await;
    assert!(agent.lines().iter().any(|line| line.contains("429 [Over quota]")));

    // Paused: nothing is sent until authentication succeeds again.
    ingest.answer_ingest(200, r#"{"message":"OK"}"#);
    agent.send(&token_hash(TOKEN), &record("dropped"));
    ingest.wait_until(|ingest| ingest.auth_requests().len() >= 2).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    agent.send(&token_hash(TOKEN), &record("query"));
    ingest.wait_until(|ingest| !ingest.records(&["query"]).is_empty()).await;
    assert!(ingest.records(&["dropped"]).is_empty());
    agent.stop().unwrap();
}

#[tokio::test]
async fn a_failed_authentication_is_reported_and_retried() {
    let ingest = FakeIngest::start();
    ingest.answer_auth(500, r#"{"message":"Down for maintenance","refresh_in":0.1}"#);
    let agent = Running::start(&ingest, |_| {});

    agent.wait_for_line("Authentication failed").await;
    assert!(
        agent
            .lines()
            .iter()
            .any(|line| line.contains("500 [Down for maintenance]"))
    );
    ingest.answer_auth(
        200,
        format!(
            r#"{{"token":"{INGEST_TOKEN}","expires_in":3600,"refresh_in":3000,"ingest_url":"{}/api/ingest"}}"#,
            ingest.url()
        ),
    );
    agent.wait_for_line("Authentication successful").await;
    agent.send(&token_hash(TOKEN), &record("request"));
    ingest.wait_until(|ingest| ingest.records(&[]).len() == 1).await;
    agent.stop().unwrap();
}

#[tokio::test]
async fn an_invalid_authentication_answer_is_a_failure() {
    let ingest = FakeIngest::start();
    ingest.answer_auth(200, r#"{"token":"t"}"#);
    let agent = Running::start(&ingest, |_| {});

    agent.wait_for_line(r#"Authentication failed"#).await;
    assert!(
        agent
            .lines()
            .iter()
            .any(|line| line.contains(r#"Invalid authentication response [{"token":"t"}]"#))
    );
    agent.send(&token_hash(TOKEN), &record("request"));
    agent.wait_for_line("Ingest failed").await;
    assert!(
        agent
            .lines()
            .iter()
            .any(|line| line.contains("No authentication details"))
    );
    agent.stop().unwrap();
}

#[tokio::test]
async fn silent_writes_nothing() {
    let ingest = FakeIngest::start();
    let agent = Running::start(&ingest, |config| config.log_level = LogLevel::Silent);

    agent.send("1234567", &record("request"));
    tokio::time::sleep(Duration::from_millis(100)).await;
    let lines = Arc::clone(&agent.lines);
    agent.stop().unwrap();
    assert!(lines.lock().unwrap().is_empty());
}

#[cfg(unix)]
#[tokio::test]
async fn the_agent_listens_on_a_relative_socket_and_removes_it() {
    let ingest = FakeIngest::start();
    let dir = std::path::PathBuf::from(format!("/tmp/nw-agent-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let base = dir.clone();
    let lines = Arc::new(Mutex::new(Vec::<String>::new()));
    let written = Arc::clone(&lines);
    let base_url = ingest.url().to_owned();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let (listening, address) = std::sync::mpsc::channel();
    let handle = std::thread::spawn(move || {
        tokio::runtime::Runtime::new().unwrap().block_on(async move {
            let mut config = AgentConfig::new(TOKEN);
            config.base_url = base_url;
            config.listen_on = "unix:agent.sock".into();
            config.base_path = base;
            config.socket_mode = Some(0o600);
            config.writer = Arc::new(move |_, line| written.lock().unwrap().push(line.to_owned()));
            config.on_listening = Some(Box::new(move |address| listening.send(address.clone()).unwrap()));
            agent::run(config, async {
                let _ = stopped.await;
            })
            .await
        })
    });
    let address = address.recv_timeout(Duration::from_secs(5)).unwrap();
    let path = dir.join("agent.sock");
    assert_eq!(address, Address::Unix(path.clone()));
    {
        use std::os::unix::fs::PermissionsExt as _;
        assert_eq!(std::fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o600);
    }
    let mut stream = std::os::unix::net::UnixStream::connect(&path).unwrap();
    stream.write_all(&wire::frame(&token_hash(TOKEN), wire::PING)).unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).unwrap();
    assert_eq!(answer, "2:OK");

    stop.send(()).unwrap();
    handle.join().unwrap().unwrap();
    assert!(!path.exists());
    assert!(lines.lock().unwrap()[0].contains(&format!("Listening on [unix://{}]", path.display())));
    std::fs::remove_dir_all(dir).unwrap();
}
