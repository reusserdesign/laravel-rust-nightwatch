//! The `nightwatch:agent`, `nightwatch:status`, and `nightwatch:deploy` commands, and command
//! records.

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use laravel::console::{Console, clap};

use crate::agent::{self, AgentConfig, AgentError, LogLevel};
use crate::core::{Core, milliseconds};
use crate::execution::{Execution, Stage};
use crate::hashing::xxh128;
use crate::hooks::Command;
use crate::layer::{Fields, Value, serialized_context};
use crate::records::{CommandRecord, Record, Timestamp, micros};

/// Records a command from the console's `Command finished` line and sends its records, as
/// `CommandSensor` does.
pub(crate) fn finish_command(execution: &Arc<Execution>, fields: &Fields) {
    let core = Arc::clone(&execution.core);
    let duration = milliseconds(fields.get("duration_ms").map_or(0.0, Value::number));
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "clamped to an exit code"
    )]
    let exit_code = fields.get("exit_code").map_or(0.0, Value::number).clamp(0.0, 255.0) as u8;
    if exit_code != 0 {
        execution.fail_with(None);
    }
    let name = execution.state().name.clone();
    let arguments: Vec<String> = std::env::args().skip(1).collect();
    let line = if arguments.contains(&name) {
        arguments.join(" ")
    } else {
        name.clone()
    };
    let mut command = Command {
        class: name.clone(),
        name,
        command: line,
        exit_code,
        duration,
    };
    for redact in &core.config.hooks.redact_commands {
        Core::ignoring(execution, || redact(&mut command));
    }

    let started = SystemTime::now().checked_sub(duration).unwrap_or_else(SystemTime::now);
    execution.enter(Stage::End);
    let mut counters = execution.counters();
    counters.context = serialized_context();
    execution.write(Box::new(move |execution| {
        Some(Record::Command(Box::new(CommandRecord {
            v: 1,
            t: "command",
            timestamp: Timestamp::of(started),
            deploy: execution.core.deploy.clone(),
            server: execution.core.server.clone(),
            _group: xxh128(&command.name),
            trace_id: execution.trace.clone(),
            class: command.class,
            name: command.name,
            command: command.command,
            exit_code: command.exit_code,
            duration: micros(command.duration),
            bootstrap: 0,
            action: micros(command.duration),
            terminating: 0,
            counters,
        })))
    }));
    execution.finish();
}

/// Run the Nightwatch agent.
#[derive(clap::Parser)]
#[command(name = "nightwatch:agent")]
pub struct AgentCommand {
    /// The address to listen on [default: NIGHTWATCH_INGEST_URI].
    #[arg(long)]
    listen_on: Option<String>,
    /// Seconds to wait to connect when authenticating [default: 5].
    #[arg(long)]
    auth_connection_timeout: Option<f64>,
    /// Seconds to wait for authentication [default: 10].
    #[arg(long)]
    auth_timeout: Option<f64>,
    /// Seconds to wait to connect when sending records [default: 5].
    #[arg(long)]
    ingest_connection_timeout: Option<f64>,
    /// Seconds to wait when sending records [default: 10].
    #[arg(long)]
    ingest_timeout: Option<f64>,
    /// The name of this server [default: NIGHTWATCH_SERVER].
    #[arg(long)]
    server: Option<String>,
    /// Do not output any message.
    #[arg(long)]
    silent: bool,
}

fn seconds(value: Option<f64>, default: Duration) -> Duration {
    value
        .and_then(|seconds| Duration::try_from_secs_f64(seconds).ok())
        .filter(|duration| !duration.is_zero())
        .unwrap_or(default)
}

#[laravel::console::command(long_running)]
impl AgentCommand {
    async fn handle(self, console: &mut Console) -> laravel::Result<u8> {
        let Some(core) = Core::current() else {
            console.error("Nightwatch isn't installed: add its service provider.");
            return Ok(1);
        };
        let config = &core.config;
        let mut agent = AgentConfig::new(config.token.clone());
        agent.base_url.clone_from(&config.base_url);
        agent.listen_on = self.listen_on.unwrap_or_else(|| config.ingest.uri.clone());
        agent.base_path.clone_from(&config.base_path);
        agent.socket_mode = config.ingest.socket_mode;
        agent.auth_connection_timeout = seconds(self.auth_connection_timeout, Duration::from_secs(5));
        agent.auth_timeout = seconds(self.auth_timeout, Duration::from_secs(10));
        agent.ingest_connection_timeout = seconds(self.ingest_connection_timeout, Duration::from_secs(5));
        agent.ingest_timeout = seconds(self.ingest_timeout, Duration::from_secs(10));
        agent.server = self.server.unwrap_or_else(|| config.server.clone());
        agent.log_level = if self.silent {
            LogLevel::Silent
        } else if console.is_quiet() {
            LogLevel::Error
        } else if console.is_verbose() {
            LogLevel::Verbose
        } else {
            LogLevel::parse(&config.agent_log_level)
        };

        let shutdown = console.trap_shutdown()?;
        match agent::run(agent, async move { shutdown.wait().await }).await {
            Ok(()) | Err(AgentError::PayloadVersionChanged) => Ok(0),
            Err(AgentError::Io(error)) => Err(laravel::Error::msg(error.to_string())),
        }
    }
}

/// Get the current status of the Nightwatch agent.
#[derive(clap::Parser)]
#[command(name = "nightwatch:status")]
pub struct StatusCommand {}

#[laravel::console::command]
impl StatusCommand {
    async fn handle(self, console: &mut Console) -> laravel::Result<u8> {
        let Some(core) = Core::current() else {
            console.error("Nightwatch isn't installed: add its service provider.");
            return Ok(1);
        };
        if !core.config.enabled {
            console.error("Nightwatch is disabled");
            return Ok(1);
        }
        let pinged = tokio::task::spawn_blocking(move || core.ping())
            .await
            .map_err(|error| laravel::Error::msg(error.to_string()))?;
        if let Err(error) = pinged {
            console.error(error.to_string());
            return Ok(1);
        }
        console.info("The Nightwatch agent is running and accepting connections");

        Ok(0)
    }
}

/// Send deployment metadata to Nightwatch.
#[derive(clap::Parser)]
#[command(name = "nightwatch:deploy")]
pub struct DeployCommand {
    /// A unique value for the deploy [default: NIGHTWATCH_DEPLOY].
    deploy: Option<String>,
    /// The git ref (tag or hash) of the deploy.
    #[arg(long = "ref")]
    reference: Option<String>,
    /// The human-readable name of the deploy.
    #[arg(long)]
    name: Option<String>,
    /// A URL with information related to the deploy.
    #[arg(long)]
    url: Option<String>,
    /// The timestamp of the deploy [default: now].
    #[arg(long)]
    timestamp: Option<String>,
}

#[laravel::console::command]
impl DeployCommand {
    async fn handle(self, console: &mut Console) -> laravel::Result<u8> {
        let Some(core) = Core::current() else {
            console.error("Nightwatch isn't installed: add its service provider.");
            return Ok(1);
        };
        let config = &core.config;
        let deploy = self.deploy.unwrap_or_else(|| config.deployment.clone());
        if deploy.is_empty() {
            console.error("Please configure the [NIGHTWATCH_DEPLOY] environment variable.");
            return Ok(0);
        }
        if config.token.is_empty() {
            console.error("Please configure the [NIGHTWATCH_TOKEN] environment variable.");
            return Ok(0);
        }
        let at = match self.timestamp.as_deref().map(parse_timestamp).transpose() {
            Ok(at) => at.unwrap_or_else(jiff::Timestamp::now),
            Err(error) => {
                console.error(format!("Deployment could not be sent to Nightwatch: {error}"));
                return Ok(0);
            }
        };
        let body = serde_json::json!({
            "timestamp": at.strftime("%Y-%m-%d %H:%M:%S%.6f").to_string(),
            "deploy": deploy,
            "ref": self.reference.filter(|value| !value.is_empty()),
            "name": self.name.filter(|value| !value.is_empty()),
            "url": self.url.filter(|value| !value.is_empty()),
        });
        let url = format!("{}/api/deployments", config.base_url.trim_end_matches('/'));
        match post_deployment(&url, &config.token, body.to_string()).await {
            Ok(()) => console.info("Deployment sent to Nightwatch successfully."),
            Err(error) => console.error(format!("Deployment could not be sent to Nightwatch: {error}")),
        }

        Ok(0)
    }
}

/// Reads a timestamp in the common forms that Carbon's `parse` reads.
fn parse_timestamp(value: &str) -> Result<jiff::Timestamp, String> {
    let value = value.trim();
    if let Ok(timestamp) = value.parse::<jiff::Timestamp>() {
        return Ok(timestamp);
    }
    if let Ok(datetime) = value.parse::<jiff::civil::DateTime>() {
        return datetime
            .to_zoned_datetime(jiff::tz::TimeZone::UTC)
            .map(|zoned| zoned.timestamp())
            .map_err(|error| error.to_string());
    }
    if let Ok(seconds) = value.parse::<i64>() {
        return jiff::Timestamp::from_second(seconds).map_err(|error| error.to_string());
    }

    Err(format!("the timestamp `{value}` isn't a date"))
}

async fn post_deployment(url: &str, token: &str, body: String) -> Result<(), String> {
    crate::agent::install_crypto();
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .map_err(|error| error.to_string())?;
    let response = client
        .post(url)
        .header("accept", "application/json")
        .header("content-type", "application/json")
        .header("authorization", format!("Bearer {token}"))
        .body(body)
        .send()
        .await
        .map_err(|error| error.to_string())?;
    let status = response.status().as_u16();
    if status < 400 {
        return Ok(());
    }
    let answer = response.text().await.unwrap_or_default();
    let mut message = serde_json::from_str::<serde_json::Value>(&answer)
        .ok()
        .and_then(|json| json.get("message").and_then(|m| m.as_str().map(str::to_owned)))
        .filter(|message| !message.is_empty())
        .unwrap_or_else(|| format!("[{status}] {answer}"));
    if message.len() > 1000 {
        let mut cut = 1000;
        while !message.is_char_boundary(cut) {
            cut -= 1;
        }
        message = format!("{}[...]", &message[..cut]);
    }

    Err(message)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamps_are_read_in_common_forms() {
        let expected = "2026-12-04T10:00:00Z".parse::<jiff::Timestamp>().unwrap();
        assert_eq!(parse_timestamp("2026-12-04T10:00:00Z").unwrap(), expected);
        assert_eq!(parse_timestamp("2026-12-04 10:00:00").unwrap(), expected);
        assert_eq!(parse_timestamp("1796378400").unwrap(), expected);
        assert!(parse_timestamp("yesterday-ish").is_err());
    }
}
