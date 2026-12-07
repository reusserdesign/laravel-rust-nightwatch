mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{configure, number, text};
use laravel::foundation::ApplicationBuilder;
use laravel::testing::prelude::*;
use laravel_nightwatch::testing::FakeAgent;
use laravel_nightwatch::{Nightwatch, Sample};

async fn querying() -> laravel::Result<&'static str> {
    laravel::db::query!("select 1").scalar::<i64>().await?;
    Ok("ok")
}

async fn failing() -> laravel::Result<&'static str> {
    Err(laravel::Error::msg("boom"))
}

async fn ignoring() -> laravel::Result<&'static str> {
    laravel_nightwatch::ignore(async {
        laravel::db::query!("select 'ignored'").scalar::<String>().await?;
        tracing::error!("not recorded");
        Ok::<_, laravel::Error>(())
    })
    .await?;
    laravel_nightwatch::pause();
    assert!(laravel_nightwatch::paused());
    laravel::db::query!("select 'paused'").scalar::<String>().await?;
    laravel_nightwatch::resume();
    laravel::db::query!("select 'resumed'").scalar::<String>().await?;
    Ok("ok")
}

async fn sampling() -> String {
    let before = laravel_nightwatch::sampling();
    laravel_nightwatch::dont_sample();
    format!("{before} {}", laravel_nightwatch::sampling())
}

async fn reporting() -> &'static str {
    laravel_nightwatch::report(laravel::Error::msg("noted"));
    "ok"
}

async fn notifying() -> laravel::Result<&'static str> {
    struct InvoicePaid;
    laravel_nightwatch::notify::<InvoicePaid, _>("mail", async { Ok(()) }).await?;
    laravel_nightwatch::record_notification::<InvoicePaid>("sms", Duration::from_millis(3), true);
    Ok("ok")
}

fn routes(builder: ApplicationBuilder) -> ApplicationBuilder {
    builder.with_routing(|routing, _| {
        routing.web(|route| {
            route.get("/", querying);
            route.get("/fail", failing);
            route.get("/ignore", ignoring);
            route.get("/sampling", sampling);
            route.get("/report", reporting);
            route.get("/notify", notifying);
            route.get("/always", querying).middleware(Sample::always());
            route.get("/never", querying).middleware(Sample::never());
        });
    })
}

#[laravel::test]
async fn an_unsampled_request_sends_nothing() {
    let agent = FakeAgent::start();
    let app = routes(configure(&agent, Nightwatch::new()))
        .with_env("NIGHTWATCH_REQUEST_SAMPLE_RATE", "0")
        .create();

    app.get("/").await.assert_ok();
    app.get("/never").await.assert_ok();

    tokio::time::sleep(Duration::from_millis(100)).await;
    agent.assert_nothing_recorded(&[]);
}

#[laravel::test]
async fn route_middleware_sets_the_sample_rate() {
    let agent = FakeAgent::start();
    let app = routes(configure(&agent, Nightwatch::new()))
        .with_env("NIGHTWATCH_REQUEST_SAMPLE_RATE", "0")
        .create();

    app.get("/always").await.assert_ok();
    let request = agent.assert_recorded("request").await;
    assert_eq!(text(&request, "route_path"), "/always");
}

#[laravel::test]
async fn an_exception_samples_an_unsampled_request_at_the_exception_rate() {
    let agent = FakeAgent::start();
    let app = routes(configure(&agent, Nightwatch::new()))
        .with_env("NIGHTWATCH_REQUEST_SAMPLE_RATE", "0")
        .create();

    app.get("/fail").await.assert_internal_server_error();
    agent.assert_recorded("exception").await;
    agent.assert_recorded("request").await;

    let agent = FakeAgent::start();
    let app = routes(configure(&agent, Nightwatch::new()))
        .with_envs([
            ("NIGHTWATCH_REQUEST_SAMPLE_RATE", "0"),
            ("NIGHTWATCH_EXCEPTION_SAMPLE_RATE", "0"),
        ])
        .create();
    app.get("/fail").await.assert_internal_server_error();
    tokio::time::sleep(Duration::from_millis(100)).await;
    agent.assert_nothing_recorded(&[]);
}

#[laravel::test]
async fn ignore_and_pause_keep_work_out() {
    let agent = FakeAgent::start();
    let app = routes(configure(&agent, Nightwatch::new())).create();

    app.get("/ignore").await.assert_ok();

    let request = agent.assert_recorded("request").await;
    let queries: Vec<String> = agent.records(&["query"]).iter().map(|q| text(q, "sql")).collect();
    assert_eq!(queries, ["select 'resumed'"]);
    assert!(agent.records(&["log"]).is_empty());
    assert_eq!(number(&request, "queries"), 1.0);
}

#[laravel::test]
async fn sampling_is_readable_and_changeable() {
    let agent = FakeAgent::start();
    let app = routes(configure(&agent, Nightwatch::new())).create();

    app.get("/sampling").await.assert_ok().assert_see("true false");
    tokio::time::sleep(Duration::from_millis(100)).await;
    agent.assert_nothing_recorded(&[]);
}

#[laravel::test]
async fn report_records_a_handled_exception() {
    let agent = FakeAgent::start();
    let app = routes(configure(&agent, Nightwatch::new())).create();

    app.get("/report").await.assert_ok();
    let exception = agent.assert_recorded("exception").await;
    assert_eq!(exception["handled"], true);
    assert_eq!(text(&exception, "message"), "noted");
    // Reported without being logged.
    assert!(agent.records(&["log"]).is_empty());
}

#[laravel::test]
async fn notifications_are_recorded_where_they_are_sent() {
    let agent = FakeAgent::start();
    let app = routes(configure(&agent, Nightwatch::new())).create();

    app.get("/notify").await.assert_ok();
    let notifications = agent.wait_for(2, &["notification"]).await;
    assert_eq!(text(&notifications[0], "channel"), "mail");
    assert!(text(&notifications[0], "class").ends_with("InvoicePaid"));
    assert_eq!(notifications[0]["failed"], false);
    assert_eq!(text(&notifications[1], "channel"), "sms");
    assert_eq!(number(&notifications[1], "duration"), 3000.0);
    assert_eq!(notifications[1]["failed"], true);
    let request = agent.assert_recorded("request").await;
    assert_eq!(number(&request, "notifications"), 2.0);
}

#[laravel::test]
async fn hooks_reject_and_redact() {
    let agent = FakeAgent::start();
    let ingesting = Arc::new(Mutex::new(0));
    let counted = Arc::clone(&ingesting);
    let nightwatch = Nightwatch::new().configure(move |config| {
        let counted = Arc::clone(&counted);
        config
            .hooks
            .reject_queries(|query| query.sql.contains("ignored"))
            .redact_queries(|query| query.sql = "[redacted]".into())
            .redact_requests(|request| request.ip.clear())
            .redact_exceptions(|exception| exception.message = "hidden".into())
            .ingesting(move |event| {
                *counted.lock().unwrap() += event.event_count();
                true
            });
    });
    let app = routes(configure(&agent, nightwatch)).create();

    app.get("/").await.assert_ok();
    app.get("/fail").await.assert_internal_server_error();

    let query = agent.assert_recorded("query").await;
    assert_eq!(text(&query, "sql"), "[redacted]");
    let request = agent.assert_recorded("request").await;
    assert_eq!(text(&request, "ip"), "");
    let exception = agent.assert_recorded("exception").await;
    assert_eq!(text(&exception, "message"), "hidden");
    assert!(*ingesting.lock().unwrap() >= 4);
}

#[laravel::test]
async fn an_ingesting_hook_may_drop_records() {
    let agent = FakeAgent::start();
    let nightwatch = Nightwatch::new().configure(|config| {
        config.hooks.ingesting(|_| false);
    });
    let app = routes(configure(&agent, nightwatch)).create();

    app.get("/").await.assert_ok();
    tokio::time::sleep(Duration::from_millis(100)).await;
    agent.assert_nothing_recorded(&[]);
}

#[laravel::test]
async fn unrecoverable_errors_reach_their_handler() {
    let errors = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&errors);
    let nightwatch = Nightwatch::new().configure(move |config| {
        let seen = Arc::clone(&seen);
        config
            .hooks
            .handle_unrecoverable_errors(move |error| seen.lock().unwrap().push(error.to_string()));
    });
    let agent = FakeAgent::start();
    let app = routes(configure(&agent, nightwatch))
        .with_env("NIGHTWATCH_INGEST_URI", "127.0.0.1:1")
        .create();

    app.get("/").await.assert_ok();
    let errors = errors.lock().unwrap();
    assert_eq!(errors.len(), 1, "{errors:?}");
    assert!(errors[0].starts_with("Failed connecting to the agent"), "{errors:?}");
}

#[laravel::test]
async fn a_full_buffer_is_sent_early() {
    let agent = FakeAgent::start();
    let app = routes(configure(&agent, Nightwatch::new()))
        .with_env("NIGHTWATCH_INGEST_EVENT_BUFFER", "1")
        .create();

    app.get("/").await.assert_ok();
    agent.assert_recorded("request").await;
    assert_eq!(agent.payloads().len(), 2);
}
