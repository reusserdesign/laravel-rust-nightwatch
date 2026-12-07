mod common;

use common::{configure, number, text};
use laravel::http::client;
use laravel::testing::prelude::*;
use laravel_nightwatch::Nightwatch;
use laravel_nightwatch::testing::FakeAgent;

async fn hello() -> &'static str {
    "Hello"
}

async fn working() -> laravel::Result<&'static str> {
    laravel::db::query!("select 1").scalar::<i64>().await?;
    laravel::cache::put("greeting", "hi", std::time::Duration::from_secs(60)).await?;
    let _: Option<String> = laravel::cache::get("greeting").await?;
    let _: Option<String> = laravel::cache::get("missing").await?;
    laravel::cache::forget("greeting").await?;
    tracing::warn!(order = 42, "Running low on stock");
    tracing::debug!("Below the log level");
    client::get("https://api.example.com/rates?currency=eur").await?;
    Ok("done")
}

struct Welcome;

impl laravel::mail::Mailable for Welcome {
    fn build(&self) -> laravel::Result<laravel::mail::Message> {
        Ok(laravel::mail::Message::new().subject("Welcome").text("Hello"))
    }
}

async fn mailing() -> laravel::Result<&'static str> {
    laravel::mail::to("taylor@example.com").send(Welcome).await?;
    Ok("sent")
}

async fn failing() -> laravel::Result<&'static str> {
    Err(laravel::Error::msg("the payment gateway timed out"))
}

async fn reporting() -> &'static str {
    laravel::report(laravel::Error::msg("the cache is cold"));
    "ok"
}

fn routes(builder: laravel::foundation::ApplicationBuilder) -> laravel::foundation::ApplicationBuilder {
    builder.with_routing(|routing, _| {
        routing.web(|route| {
            route.get("/", hello);
            route.get("/work", working);
            route.post("/fail", failing);
            route.get("/report", reporting);
            route.get("/mail", mailing);
        });
    })
}

#[laravel::test]
async fn a_request_is_recorded_with_its_route() {
    let agent = FakeAgent::start();
    let app = routes(configure(&agent, Nightwatch::new())).create();

    app.get("/").await.assert_ok();

    let request = agent.assert_recorded("request").await;
    assert_eq!(text(&request, "method"), "GET");
    assert_eq!(text(&request, "url"), "http://localhost/");
    assert_eq!(text(&request, "route_path"), "/");
    assert_eq!(request["route_methods"], serde_json::json!(["GET", "HEAD"]));
    assert!(text(&request, "route_action").ends_with("hello"), "{request}");
    assert_eq!(number(&request, "status_code"), 200.0);
    assert_eq!(number(&request, "response_size"), 5.0);
    assert_eq!(text(&request, "server"), "web-1");
    assert_eq!(text(&request, "deploy"), "v1.2.3");
    assert_eq!(text(&request, "v"), "1");
    assert_eq!(text(&request, "_group").len(), 32);
    assert_eq!(text(&request, "trace_id").len(), 36);
    assert!(number(&request, "duration") > 0.0);
    assert!(number(&request, "action") > 0.0);
    assert!(number(&request, "peak_memory_usage") > 0.0);
    let payloads = agent.payloads();
    assert_eq!(payloads[0].version, "v1");
    assert_eq!(
        payloads[0].token_hash,
        laravel_nightwatch::hashing::token_hash("nightwatch-test-token")
    );
}

#[laravel::test]
async fn the_work_of_a_request_is_recorded_with_it() {
    let agent = FakeAgent::start();
    let app = routes(configure(&agent, Nightwatch::new())).create();
    let http = app.scope(async || client::fake().with("api.example.com/*", 201)).await;

    app.get("/work").await.assert_ok();
    app.scope(async || http.assert_sent_count(1)).await;

    let request = agent.assert_recorded("request").await;
    let trace = text(&request, "trace_id");
    let records = agent.records(&[]);
    for record in records.iter().filter(|r| r["t"] != "request") {
        assert_eq!(text(record, "trace_id"), trace, "{record}");
        assert_eq!(text(record, "execution_source"), "request", "{record}");
        assert_eq!(text(record, "execution_preview"), "GET /work", "{record}");
        assert_eq!(text(record, "execution_stage"), "action", "{record}");
    }

    let query = agent.assert_recorded("query").await;
    assert_eq!(text(&query, "sql"), "select 1");
    assert!(text(&query, "file").ends_with("tests/requests.rs"), "{query}");
    assert!(number(&query, "line") > 0.0);
    assert_eq!(text(&query, "connection_type"), "read");
    assert_eq!(number(&request, "queries"), 1.0);

    let cache: Vec<String> = agent
        .records(&["cache-event"])
        .iter()
        .map(|event| format!("{} {}", text(event, "type"), text(event, "key")))
        .collect();
    assert_eq!(
        cache,
        ["write greeting", "hit greeting", "miss missing", "delete greeting"]
    );
    assert_eq!(number(&request, "cache_events"), 4.0);
    let write = &agent.records(&["cache-event"])[0];
    assert_eq!(number(write, "ttl"), 60.0);
    assert_eq!(text(write, "store"), "memory");

    let logs = agent.records(&["log"]);
    assert_eq!(logs.len(), 1, "{logs:?}");
    assert_eq!(text(&logs[0], "level"), "warning");
    assert_eq!(text(&logs[0], "message"), "Running low on stock");
    assert_eq!(text(&logs[0], "context"), r#"{"order":42}"#);
    assert!(logs[0].get("_group").is_none());

    let outgoing = agent.assert_recorded("outgoing-request").await;
    assert_eq!(text(&outgoing, "host"), "api.example.com");
    assert_eq!(text(&outgoing, "method"), "GET");
    assert_eq!(number(&outgoing, "status_code"), 201.0);
    assert!(text(&outgoing, "url").starts_with("https://api.example.com/rates"));
    assert_eq!(number(&request, "outgoing_requests"), 1.0);
}

#[laravel::test]
async fn a_failing_request_records_its_exception_unhandled() {
    let agent = FakeAgent::start();
    let app = routes(configure(&agent, Nightwatch::new())).create();

    app.post("/fail").await.assert_internal_server_error();

    let request = agent.assert_recorded("request").await;
    assert_eq!(number(&request, "status_code"), 500.0);
    assert_eq!(number(&request, "exceptions"), 1.0);
    assert_eq!(text(&request, "exception_preview"), "the payment gateway timed out");
    assert_eq!(text(&request, "payload"), r#"{"_nightwatch_error":"NOT_ENABLED"}"#);

    let exception = agent.assert_recorded("exception").await;
    assert_eq!(text(&exception, "v"), "3");
    assert_eq!(text(&exception, "message"), "the payment gateway timed out");
    assert_eq!(exception["handled"], false);
    assert_eq!(text(&exception, "code"), "0");
    assert_eq!(text(&exception, "laravel_version"), laravel::VERSION);
    assert!(!text(&exception, "php_version").is_empty());
    assert!(text(&exception, "file").ends_with("tests/requests.rs"), "{exception}");
    let trace: serde_json::Value = serde_json::from_str(&text(&exception, "trace")).unwrap();
    assert!(
        trace[0]["file"].as_str().unwrap().contains("tests/requests.rs:"),
        "{trace}"
    );
    assert!(trace[0]["code"].is_object(), "{trace}");
}

#[laravel::test]
async fn a_reported_error_is_recorded_handled() {
    let agent = FakeAgent::start();
    let app = routes(configure(&agent, Nightwatch::new())).create();

    app.get("/report").await.assert_ok();

    let exception = agent.assert_recorded("exception").await;
    assert_eq!(exception["handled"], true);
    assert_eq!(text(&exception, "message"), "the cache is cold");
    let request = agent.assert_recorded("request").await;
    assert_eq!(text(&request, "exception_preview"), "");
    assert_eq!(number(&request, "exceptions"), 1.0);
}

#[laravel::test]
async fn headers_are_redacted() {
    let agent = FakeAgent::start();
    let app = routes(configure(&agent, Nightwatch::new())).create();

    app.get("/")
        .header("authorization", "Bearer secret-token")
        .header("x-custom", "kept")
        .await
        .assert_ok();

    let request = agent.assert_recorded("request").await;
    let headers: serde_json::Value = serde_json::from_str(&text(&request, "headers")).unwrap();
    assert_eq!(
        headers["authorization"],
        serde_json::json!(["Bearer [12 bytes redacted]"])
    );
    assert_eq!(headers["x-custom"], serde_json::json!(["kept"]));
}

#[laravel::test]
async fn the_input_of_a_failed_request_is_captured_when_enabled() {
    let agent = FakeAgent::start();
    let app = routes(configure(&agent, Nightwatch::new()))
        .with_env("NIGHTWATCH_CAPTURE_REQUEST_PAYLOAD", "true")
        .create();

    app.post("/fail")
        .json(serde_json::json!({"email": "taylor@example.com", "password": "secret"}))
        .await
        .assert_internal_server_error();

    let request = agent.assert_recorded("request").await;
    assert_eq!(
        text(&request, "payload"),
        r#"{"email":"taylor@example.com","password":"[6 bytes redacted]","_nightwatch_files":[]}"#
    );
}

#[laravel::test]
async fn nothing_is_recorded_when_disabled() {
    let agent = FakeAgent::start();
    let app = routes(configure(&agent, Nightwatch::new()))
        .with_env("NIGHTWATCH_ENABLED", "false")
        .create();

    app.get("/").await.assert_ok();

    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    agent.assert_nothing_recorded(&[]);
}

#[laravel::test]
async fn mail_is_recorded() {
    let agent = FakeAgent::start();
    let app = routes(configure(&agent, Nightwatch::new())).create();

    app.get("/mail").await.assert_ok();

    let mail = agent.assert_recorded("mail").await;
    assert_eq!(text(&mail, "mailer"), "log");
    assert!(text(&mail, "class").ends_with("Welcome"), "{mail}");
    assert_eq!(number(&mail, "to"), 1.0);
    assert_eq!(mail["failed"], false);
    let request = agent.assert_recorded("request").await;
    assert_eq!(number(&request, "mail"), 1.0);
}
