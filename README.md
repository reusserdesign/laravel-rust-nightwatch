# Nightwatch for Laravel for Rust

The [Laravel Nightwatch](https://nightwatch.laravel.com) agent client for [Laravel for Rust](https://github.com/laravel/rust-framework), after [laravel/nightwatch](https://github.com/laravel/nightwatch): it records requests, queries, cache events, commands, scheduled tasks, job attempts, queued jobs, exceptions, logs, mail, notifications, outgoing requests, and users with the record types and fields laravel/nightwatch sends, and ships them through the same local agent and ingest protocol.

## Install

```toml
[dependencies]
laravel-rust-nightwatch = "0.1"
```

The crate imports as `laravel_nightwatch`. It needs `laravel-rust` 0.2 and Rust 1.99. Its default `database` feature records queries; an application without a database turns it off with `default-features = false`.

Register the service provider in `src/app.rs`:

```rust
use laravel_nightwatch::{Nightwatch, UserDetails};

use crate::models::User;

Application::configure()
    .with_providers(|providers| {
        providers.add(Nightwatch::new().users(|user: &User| UserDetails {
            name: user.name.clone(),
            username: user.email.clone(),
        }));
    })
```

Set `NIGHTWATCH_TOKEN` and run the agent beside the application. The application sends its records to the agent over a local TCP connection or Unix domain socket after each request, command, job attempt, and scheduled task; the agent buffers them and posts them to Nightwatch.

```shell
laravel nightwatch:agent
```

To use a Unix domain socket instead of a port, such as when several applications share a machine, point `NIGHTWATCH_INGEST_URI` at a socket. The application and the agent both read it, so the agent listens where the application sends:

```ini
NIGHTWATCH_INGEST_URI=unix:storage/nightwatch.sock
NIGHTWATCH_INGEST_SOCKET_MODE=660
```

A relative path is found from the application's base path; write an absolute one as `unix:///run/nightwatch/app.sock`. The agent removes a socket left behind by an agent that stopped without cleaning up, refuses to replace anything that isn't a socket or a socket another agent is listening on, and removes its socket when it stops. Socket paths are limited to about 100 bytes.

`users` names the user type and how user records name a user, as `Nightwatch::user()` does. Without it, requests carry no user.

## Configuration

| Variable | Default | |
| --- | --- | --- |
| `NIGHTWATCH_ENABLED` | `true` | |
| `NIGHTWATCH_TOKEN` | none | The environment's token |
| `NIGHTWATCH_DEPLOY` | `LARAVEL_CLOUD_DEPLOY_UUID`, `FORGE_DEPLOY_COMMIT`, `VAPOR_COMMIT_HASH` | |
| `NIGHTWATCH_SERVER` | the hostname | |
| `NIGHTWATCH_CAPTURE_EXCEPTION_SOURCE_CODE` | `true` | Source lines around frames in the application |
| `NIGHTWATCH_CAPTURE_REQUEST_PAYLOAD` | `false` | Input of requests that fail with a 500 (form and JSON bodies) |
| `NIGHTWATCH_REDACT_PAYLOAD_FIELDS` | `_token,password,password_confirmation` | |
| `NIGHTWATCH_REDACT_HEADERS` | `Authorization,Cookie,Proxy-Authorization,X-XSRF-TOKEN` | |
| `NIGHTWATCH_REQUEST_SAMPLE_RATE` | `1.0` | |
| `NIGHTWATCH_COMMAND_SAMPLE_RATE` | `1.0` | |
| `NIGHTWATCH_EXCEPTION_SAMPLE_RATE` | `1.0` | Re-samples an unsampled execution that reports an exception |
| `NIGHTWATCH_SCHEDULED_TASK_SAMPLE_RATE` | `1.0` | |
| `NIGHTWATCH_IGNORE_CACHE_EVENTS`, `_MAIL`, `_NOTIFICATIONS`, `_OUTGOING_REQUESTS`, `_QUERIES` | `false` | |
| `NIGHTWATCH_LOG_LEVEL` | `LOG_LEVEL`'s level | Lowest level of log records sent |
| `NIGHTWATCH_INGEST_URI` | `127.0.0.1:2407` | Where the agent listens: a host and port, or a socket as `unix:path` |
| `NIGHTWATCH_INGEST_SOCKET_MODE` | the process's default | The socket file's permissions in octal, such as `660` |
| `NIGHTWATCH_INGEST_TIMEOUT`, `NIGHTWATCH_INGEST_CONNECTION_TIMEOUT` | `0.5` | Seconds |
| `NIGHTWATCH_INGEST_EVENT_BUFFER` | `500` | Records an execution buffers before sending early |
| `NIGHTWATCH_BASE_URL` | `https://nightwatch.laravel.com` | For the agent and `nightwatch:deploy` |
| `NIGHTWATCH_AGENT_LOG_LEVEL` | info | `verbose`, `error`, or `critical` (silent) |

The settings are the `laravel_nightwatch::Config` section, so `with_config` may change them. Add hooks with `configure`, as laravel/nightwatch's `Nightwatch::rejectQueries()`, `redactRequests()`, and the rest do:

```rust
Nightwatch::new().configure(|config| {
    config
        .hooks
        .reject_queries(|query| query.sql.contains("telescope_entries"))
        .redact_requests(|request| request.ip.clear())
        .reject_cache_keys(["^sessions:"])
        .ingesting(|event| event.event_count() < 10_000)
        .handle_unrecoverable_errors(|error| tracing::warn!(%error, "Nightwatch"));
})
```

`DEFAULT_VENDOR_CACHE_KEYS` and `DEFAULT_VENDOR_COMMANDS` are dropped unless `capture_default_vendor_cache_keys()` or `capture_default_vendor_commands()` is called. An `ingesting` hook that returns `false` drops the records about to be sent, as a listener of `IngestingEvents` that returns `false` does.

### Sampling and context

| PHP | Rust |
| --- | --- |
| `Nightwatch::sample($rate)`, `dontSample()`, `sampling()` | `laravel_nightwatch::sample(rate)`, `dont_sample()`, `sampling()` |
| `Nightwatch::ignore(fn)`, `pause()`, `resume()`, `paused()` | `ignore(future).await`, `pause()`, `resume()`, `paused()` |
| `Nightwatch::report($e)` | `laravel_nightwatch::report(error)` |
| `Sample::rate()`, `always()`, `never()` route middleware | `Sample::rate(rate)`, `Sample::always()`, `Sample::never()` |
| `->before(Sample::rate(0.5))` on a scheduled task | `.before(\|\| async { laravel_nightwatch::sample(0.5); })` |

Laravel's hidden context is Laravel for Rust's hidden context: a request's or command's trace ID (`nightwatch_trace_id`), sampling decision (`nightwatch_should_sample`), and user (`nightwatch_user_id`) travel into the jobs it dispatches, so a job continues the trace and is sampled when the work that dispatched it was. The `context` field of each execution record is `laravel::context::all()`, and a log record's `extra` is the context when it was written.

## Commands

| Command | |
| --- | --- |
| `nightwatch:agent` | Runs the agent: `--listen-on`, `--auth-connection-timeout`, `--auth-timeout`, `--ingest-connection-timeout`, `--ingest-timeout`, `--server`, `--silent`, and `-q`/`-v` |
| `nightwatch:status` | Pings the agent; exits 1 when it doesn't answer or Nightwatch is disabled |
| `nightwatch:deploy [deploy]` | Sends a deploy to Nightwatch: `--ref`, `--name`, `--url`, `--timestamp` |

The agent speaks laravel/nightwatch's protocol, over TCP or a Unix domain socket: payloads framed as `<length>:v1:<token hash>:<json>` and answered with `2:OK`, the token hash being the first seven characters of the token's xxh128; `POST /api/agent-auth` with the token for a short-lived ingest token, refreshed before it expires and retried quickly until it first succeeds; records posted gzipped as `{"records":[...]}` when the buffer reaches 6 MB or ten seconds after the first record, at most five requests at once; over-quota answers pause ingestion until the next successful authentication. An application sending another payload version stops the agent after it sends its buffer. The agent also runs on its own, outside an application, with `laravel_nightwatch::agent::run`.

## How records are captured

Each request, command, job attempt, and scheduled task runs in a span of its own, and the package's `tracing` layer gives each one an execution; work inside the span belongs to it. Records come from the framework's own events wherever it has one:

| Record | Source |
| --- | --- |
| `request`, `user` | Global middleware, plus `web` and `api` group middleware for the route, the action stage, and the user; the bootstrap stage starts when the request's span does |
| `query` | The database's query listener (`DatabaseManager::listen`), with the query's connection, read or write access, duration, and the application's file and line that built it |
| `exception` | The error reporter (`Errors::report_all`), which receives request, job, command, and task failures and `laravel::report` |
| `job-attempt` | `queue::events::JobProcessed`, and `JobFailed` for the failure |
| `scheduled-task` | `schedule::events::ScheduledTaskFinished`, `ScheduledTaskFailed`, and `ScheduledTaskSkipped` |
| `command` | The console's `Command finished` line, inside the command's span |
| `cache-event` | The cache's `Cache hit`, `Cache missed`, `Cache key written`, and `Cache key forgotten` lines; `write-failure` and `delete-failure` from failed cache spans |
| `outgoing-request` | The HTTP client's `http_client` span |
| `mail` | The mailer's `mail.render` and `mail.send` spans |
| `log` | Every other line at or above the log level inside an execution |
| `queued-job` | Only through `RecordQueuedJobs`, which wraps a custom queue driver, or `record_queued_job` |
| `notification` | Only through `notify` or `record_notification` |

The service provider adds the layer to the application's log layers, which `Application::run` installs. Tests don't run the application's logger, so call `laravel_nightwatch::testing::install()` before a test application handles anything.

## Differences from laravel/nightwatch

- No `queued-job` or `notification` record without the opt-in helpers above: Laravel for Rust dispatches no event when a job is queued or a notification sent, and its built-in queue drivers can't be wrapped.
- Values Rust can't provide are sent empty or zero: mail subject, attachment count, and the cc and bcc counts (the recipient count is `to`), outgoing request and response sizes, `lazy_loads`, `hydrated_models`, `files_read`, `files_written`, the `render` stage, a command's `bootstrap` and `terminating` stages, and a scheduled task's `repeat_seconds`, `without_overlapping`, `on_one_server`, `run_in_background`, and `even_in_maintenance_mode`. A scheduled task's timezone is `UTC`, which Laravel for Rust schedules in.
- A query's SQL is the SQL the application sent, with placeholders. Its file and line are where the application built the query.
- Routes are identified by their handlers: `route_name` is empty, `route_action` is the handler's path, such as `app::http::handlers::users::show`, and `route_methods` is `GET` and `HEAD` for a `GET` route, and the request's method otherwise.
- A command's `class` is its name, and its `command` is the process's command line when it names the command, else the name.
- `peak_memory_usage` is the process's peak resident memory, since Rust has no per-request peak; `php_version` holds the Rust version and `laravel_version` the Laravel for Rust version.
- An exception's `class` is the error's type name, its `code` is `0`, and its trace is the error's location, then its backtrace's frames when `RUST_BACKTRACE` captured one. An exception is handled unless the request, job, command, or task fails with it, and is sent with the execution's other records rather than at once.
- The request's user is loaded by the group middleware before the handler runs, with Nightwatch paused, so it is known to the jobs the handler dispatches.
- Request payloads are captured from form and JSON bodies only, by reading the body in the route's group middleware.
- `IngestingEvents` is a hook, `Hooks::ingesting`, rather than an event, since records are sent synchronously.
- `ignore` takes a future, since Rust's work is async.
- The agent doesn't watch a `signature.txt` to restart after deploys, since it's compiled into the binary; a deploy restarts it, and an application sending a new payload version still stops it.
- Livewire, Octane, and Vapor hooks have no counterpart.
- The agent can also listen on a Unix domain socket (`unix:` in `NIGHTWATCH_INGEST_URI`), which laravel/nightwatch's agent can't.

## Testing

Enable the `testing` feature in `dev-dependencies`. `FakeAgent` fakes the local agent and keeps the records it receives (`start_on_socket` listens on a Unix domain socket instead); `FakeIngest` fakes Nightwatch's API for the agent and `nightwatch:deploy`:

```rust
use laravel_nightwatch::testing::{self, FakeAgent};

#[laravel::test]
async fn orders_are_recorded() {
    testing::install();
    let agent = FakeAgent::start();
    let app = app::testing::configure().with_envs(agent.env()).create();

    app.get("/orders").await.assert_ok();
    let request = agent.assert_recorded("request").await;
}
```

Run the package's own tests with:

```shell
cargo test --all-features
```

## License

MIT. Ported from [laravel/nightwatch](https://github.com/laravel/nightwatch), MIT, Copyright (c) Taylor Otwell.
