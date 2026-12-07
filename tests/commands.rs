mod common;

use common::configure;
use laravel::testing::prelude::*;
use laravel_nightwatch::Nightwatch;
use laravel_nightwatch::hashing::token_hash;
use laravel_nightwatch::testing::{FakeAgent, FakeIngest, TOKEN};

#[laravel::test]
async fn status_pings_the_agent() {
    let agent = FakeAgent::start();
    let app = configure(&agent, Nightwatch::new()).create();

    app.command("nightwatch:status")
        .await
        .assert_successful()
        .assert_error_output_contains("The Nightwatch agent is running and accepting connections");

    let payloads = agent.payloads();
    assert_eq!(payloads.len(), 1);
    assert_eq!(payloads[0].body, "PING");
    assert_eq!(payloads[0].token_hash, token_hash(TOKEN));
    // The status command isn't sampled itself.
    agent.assert_nothing_recorded(&[]);
}

#[cfg(unix)]
#[laravel::test]
async fn status_pings_an_agent_on_a_socket() {
    let agent = FakeAgent::start_on_socket();
    assert!(agent.uri().starts_with("unix:///"));
    let app = configure(&agent, Nightwatch::new()).create();

    app.command("nightwatch:status").await.assert_successful();
    assert_eq!(agent.payloads()[0].body, "PING");
}

#[laravel::test]
async fn status_fails_without_an_agent() {
    let agent = FakeAgent::start();
    let app = configure(&agent, Nightwatch::new())
        .with_env("NIGHTWATCH_INGEST_URI", "127.0.0.1:1")
        .create();

    app.command("nightwatch:status")
        .await
        .assert_exit_code(1)
        .assert_error_output_contains("Failed connecting to the agent");
}

#[laravel::test]
async fn status_when_disabled() {
    let agent = FakeAgent::start();
    let app = configure(&agent, Nightwatch::new())
        .with_env("NIGHTWATCH_ENABLED", "false")
        .create();

    app.command("nightwatch:status")
        .await
        .assert_exit_code(1)
        .assert_error_output_contains("Nightwatch is disabled");
}

#[laravel::test]
async fn deploy_sends_the_deploy_to_nightwatch() {
    let agent = FakeAgent::start();
    let ingest = FakeIngest::start();
    let app = configure(&agent, Nightwatch::new())
        .with_env("NIGHTWATCH_BASE_URL", ingest.url())
        .create();

    app.command("nightwatch:deploy v2.0.0 --ref abc123 --name Launch --timestamp 2026-12-04T10:00:00Z")
        .await
        .assert_successful()
        .assert_error_output_contains("Deployment sent to Nightwatch successfully.");

    let deployments = ingest.deployments();
    assert_eq!(deployments.len(), 1);
    assert_eq!(deployments[0].headers["authorization"], format!("Bearer {TOKEN}"));
    let body: serde_json::Value = serde_json::from_slice(&deployments[0].body).unwrap();
    assert_eq!(
        body,
        serde_json::json!({
            "timestamp": "2026-12-04 10:00:00.000000",
            "deploy": "v2.0.0",
            "ref": "abc123",
            "name": "Launch",
            "url": null,
        })
    );
}

#[laravel::test]
async fn deploy_needs_a_deploy() {
    let agent = FakeAgent::start();
    let app = configure(&agent, Nightwatch::new())
        .with_env("NIGHTWATCH_DEPLOY", "")
        .create();

    app.command("nightwatch:deploy")
        .await
        .assert_error_output_contains("Please configure the [NIGHTWATCH_DEPLOY] environment variable.");
}
