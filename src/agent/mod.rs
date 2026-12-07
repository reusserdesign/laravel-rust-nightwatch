//! The Nightwatch agent: the long-running process that `nightwatch:agent` starts. It listens on
//! `NIGHTWATCH_INGEST_URI` for the records an application sends, authenticates with
//! `NIGHTWATCH_TOKEN`, and posts the records to Nightwatch's ingest, gzipped, as laravel/nightwatch's
//! agent does.
//!
//! The application and the agent share a token hash, so an agent ignores the records of an
//! application configured with another token. An application sending another payload version
//! stops the agent, so it restarts with the new version after a deploy.
//!
//! The agent also runs on its own, outside an application:
//!
//! ```no_run
//! use laravel_nightwatch::agent::{self, AgentConfig};
//!
//! # async fn example() -> Result<(), agent::AgentError> {
//! let config = AgentConfig::new("the-environment-token");
//! agent::run(config, async { tokio::signal::ctrl_c().await.unwrap() }).await
//! # }
//! ```

mod auth;
mod buffer;
mod ingest;
mod log;

use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

use self::auth::Authenticator;
use self::ingest::Ingester;
use self::log::Logger;
pub use self::log::{LogLevel, Output, Writer, standard};
use crate::address::{Address, Connection, Listener};
use crate::hashing::token_hash;
use crate::wire::{self, Payload};

/// Called with the agent's address once it listens.
pub type OnListening = Box<dyn FnOnce(&Address) + Send>;

/// The agent's settings.
#[non_exhaustive]
pub struct AgentConfig {
    /// `NIGHTWATCH_TOKEN`, the environment's token.
    pub token: String,
    /// `NIGHTWATCH_BASE_URL`, `https://nightwatch.laravel.com` unless set.
    pub base_url: String,
    /// Where to listen, `NIGHTWATCH_INGEST_URI` or `127.0.0.1:2407`: a host and port, or a Unix
    /// domain socket written as `unix:///path/to/nightwatch.sock` or `unix:relative/path.sock`.
    pub listen_on: String,
    /// Where a relative socket path is found, the working directory unless set.
    pub base_path: PathBuf,
    /// The permissions of the socket file, such as `0o660` to let only the owner and its group
    /// send records.
    pub socket_mode: Option<u32>,
    /// A listener to use instead of listening on `listen_on`.
    pub listener: Option<Listener>,
    /// Limits connecting when authenticating: 5 seconds unless set.
    pub auth_connection_timeout: Duration,
    /// Limits authenticating: 10 seconds unless set.
    pub auth_timeout: Duration,
    /// Limits connecting when posting records: 5 seconds unless set.
    pub ingest_connection_timeout: Duration,
    /// Limits posting records: 10 seconds unless set.
    pub ingest_timeout: Duration,
    /// Names this machine in Nightwatch, the hostname unless set.
    pub server: String,
    /// Goes in the `User-Agent` header, `NightwatchAgent/<version>`.
    pub version: String,
    /// How large the buffer grows before it is sent: 6,000,000 bytes unless set.
    pub max_buffer_bytes: usize,
    /// How long a record waits before the buffer is sent: 10 seconds unless set.
    pub max_buffer_duration: Duration,
    /// How many ingest requests may be in flight: 5 unless set.
    pub concurrent_request_limit: usize,
    /// How much the agent writes.
    pub log_level: LogLevel,
    /// Where the agent writes its lines: standard output and standard error unless set.
    pub writer: Writer,
    /// Called with the address once the agent is listening.
    pub on_listening: Option<OnListening>,
}

impl AgentConfig {
    /// The default settings for the token.
    #[must_use]
    pub fn new(token: impl Into<String>) -> Self {
        Self {
            token: token.into(),
            base_url: "https://nightwatch.laravel.com".to_owned(),
            listen_on: "127.0.0.1:2407".to_owned(),
            base_path: PathBuf::new(),
            socket_mode: None,
            listener: None,
            auth_connection_timeout: Duration::from_secs(5),
            auth_timeout: Duration::from_secs(10),
            ingest_connection_timeout: Duration::from_secs(5),
            ingest_timeout: Duration::from_secs(10),
            server: String::new(),
            version: crate::VERSION.to_owned(),
            max_buffer_bytes: 6_000_000,
            max_buffer_duration: Duration::from_secs(10),
            concurrent_request_limit: 5,
            log_level: LogLevel::Info,
            writer: standard(),
            on_listening: None,
        }
    }
}

impl std::fmt::Debug for AgentConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AgentConfig")
            .field("base_url", &self.base_url)
            .field("listen_on", &self.listen_on)
            .field("server", &self.server)
            .field("log_level", &self.log_level)
            .finish_non_exhaustive()
    }
}

/// Why the agent stopped.
#[derive(Debug)]
#[non_exhaustive]
pub enum AgentError {
    /// An application sent another payload version: the process manager should start the new
    /// agent.
    PayloadVersionChanged,
    /// The agent couldn't listen.
    Io(std::io::Error),
}

impl std::fmt::Display for AgentError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::PayloadVersionChanged => f.write_str("the incoming payload version has changed"),
            Self::Io(error) => write!(f, "{error}"),
        }
    }
}

impl std::error::Error for AgentError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::PayloadVersionChanged => None,
            Self::Io(error) => Some(error),
        }
    }
}

/// Installs the crypto provider that HTTPS requests to Nightwatch use, unless the application
/// installed one.
pub(crate) fn install_crypto() {
    #[expect(deprecated, reason = "the framework's own provider, which its HTTP client uses too")]
    let provider = rustls::crypto::ring::default_provider();
    let _ = provider.install_default();
}

/// Runs the agent until `shutdown` resolves, sending what is buffered before it returns. It
/// returns [`AgentError::PayloadVersionChanged`] when an application sends a payload version the
/// agent doesn't read.
///
/// # Errors
///
/// Fails when the agent can't listen, or an application sends another payload version.
pub async fn run(mut config: AgentConfig, shutdown: impl Future<Output = ()>) -> Result<(), AgentError> {
    install_crypto();
    let log = Logger {
        level: config.log_level,
        writer: Arc::clone(&config.writer),
    };
    if config.server.is_empty() {
        config.server = crate::config::hostname();
    }
    let user_agent = format!("NightwatchAgent/{}", config.version);
    let client = |connect, timeout| {
        reqwest::Client::builder()
            .connect_timeout(connect)
            .timeout(timeout)
            .build()
            .unwrap_or_default()
    };

    let auth = Arc::new(Authenticator::new(
        client(config.auth_connection_timeout, config.auth_timeout),
        format!("{}/api/agent-auth", config.base_url.trim_end_matches('/')),
        vec![
            ("accept", "application/json".to_owned()),
            ("authorization", format!("Bearer {}", config.token)),
            ("content-type", "application/json".to_owned()),
            ("nightwatch-server", config.server.clone()),
            ("user-agent", user_agent.clone()),
        ],
        log.clone(),
    ));
    let ingester = Arc::new(Ingester::new(
        client(config.ingest_connection_timeout, config.ingest_timeout),
        vec![
            ("accept", "application/json".to_owned()),
            ("content-encoding", "gzip".to_owned()),
            ("content-type", "application/json".to_owned()),
            ("nightwatch-server", config.server.clone()),
            ("user-agent", user_agent),
        ],
        Arc::clone(&auth),
        log.clone(),
        config.max_buffer_bytes,
        config.max_buffer_duration,
        config.concurrent_request_limit.max(1),
    ));
    {
        let ingester = Arc::downgrade(&ingester);
        *crate::core::lock(&auth.on_under_quota) = Some(Box::new(move || {
            if let Some(ingester) = ingester.upgrade() {
                ingester.resume();
            }
        }));
    }

    let listener = match config.listener.take() {
        Some(listener) => listener,
        None => {
            let bound = match Address::parse(&config.listen_on, &config.base_path) {
                Ok(address) => Listener::bind(&address, config.socket_mode).await,
                Err(error) => Err(error),
            };
            match bound {
                Ok(listener) => listener,
                Err(error) => {
                    log.error(&format!("Server error: {error}"));
                    return Err(AgentError::Io(error));
                }
            }
        }
    };
    let address = listener.address();
    log.info(&format!(
        "Nightwatch agent initiated: Listening on [{address}]; Version [{}]",
        config.version
    ));
    if let Some(on_listening) = config.on_listening.take() {
        on_listening(&address);
    }

    {
        let auth = Arc::clone(&auth);
        tokio::spawn(async move {
            auth.get().await;
        });
    }

    let token_hash = token_hash(&config.token);
    let (changed, mut version_changed) = tokio::sync::mpsc::channel::<()>(1);
    let mut connections = tokio::task::JoinSet::new();
    let mut stopped_by_version = false;
    let mut failure = None;
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            () = &mut shutdown => break,
            Some(()) = version_changed.recv() => {
                stopped_by_version = true;
                break;
            }
            accepted = listener.accept() => match accepted {
                Ok(connection) => {
                    let (log, ingester, token_hash, changed) =
                        (log.clone(), Arc::clone(&ingester), token_hash.clone(), changed.clone());
                    connections.spawn(async move {
                        serve(connection, &token_hash, &log, &ingester, &changed).await;
                    });
                }
                Err(error) => {
                    log.error(&format!("Server error: {error}"));
                    failure = Some(error);
                    break;
                }
            },
        }
        while connections.try_join_next().is_some() {}
    }

    drop(listener);
    while connections.join_next().await.is_some() {}
    ingester.force_digest().await;
    auth.stop();
    log.info("Shutting down");

    if stopped_by_version {
        return Err(AgentError::PayloadVersionChanged);
    }
    match failure {
        Some(error) => Err(AgentError::Io(error)),
        None => Ok(()),
    }
}

/// Reads one payload from the connection, acknowledges it once complete, and hands it on, as
/// the agent's `Server` does.
async fn serve(
    mut connection: Connection,
    token_hash: &str,
    log: &Logger,
    ingester: &Arc<Ingester>,
    version_changed: &tokio::sync::mpsc::Sender<()>,
) {
    let mut payload = Payload::default();
    let mut buffer = vec![0_u8; 64 * 1024];
    let read = tokio::time::timeout(Duration::from_secs(30), async {
        while !payload.complete {
            match connection.read(&mut buffer).await {
                Ok(0) => break,
                Ok(n) => {
                    payload.append(&buffer[..n]);
                    if payload.complete {
                        let _ = connection.write_all(wire::ACK.as_bytes()).await;
                    }
                }
                Err(error) => {
                    log.error(&format!("Connection error: {error}"));
                    break;
                }
            }
        }
    })
    .await;
    if read.is_err() {
        log.error("Connection error: timed out");
    }
    let _ = connection.shutdown().await;
    drop(connection);

    if !payload.complete {
        log.error(&format!(
            "Connection error: Incomplete payload received. Length: [{}] Value: [{}]",
            payload.length.unwrap_or(0),
            payload.body()
        ));
    } else if payload.token_hash != token_hash {
        log.error("Incoming token hash mismatch! Check your application/agent configuration.");
    } else if !payload.version_is_valid() {
        log.info("Incoming payload version has changed");
        let _ = version_changed.try_send(());
    } else if payload.value == wire::PING.as_bytes() {
        log.debug("Ping received");
    } else {
        ingester.write(&payload.body());
    }
}
