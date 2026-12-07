//! The application sends its records to a real agent, which ships them to a fake Nightwatch.

mod common;

use std::time::Duration;

use common::text;
use laravel::Application;
use laravel::testing::prelude::*;
use laravel_nightwatch::Nightwatch;
use laravel_nightwatch::address::Address;
use laravel_nightwatch::agent::{self, AgentConfig, LogLevel};
use laravel_nightwatch::testing::{self, FakeIngest, TOKEN};

async fn querying() -> laravel::Result<&'static str> {
    laravel::db::query!("select 1").scalar::<i64>().await?;
    Ok("ok")
}

/// Runs a real agent on a thread of its own until the returned sender is dropped.
fn run_agent(
    ingest: &FakeIngest,
    listen_on: String,
    socket_mode: Option<u32>,
) -> (Address, tokio::sync::oneshot::Sender<()>, std::thread::JoinHandle<()>) {
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let (listening, address) = std::sync::mpsc::channel();
    let base_url = ingest.url().to_owned();
    let handle = std::thread::spawn(move || {
        tokio::runtime::Runtime::new().unwrap().block_on(async move {
            let mut config = AgentConfig::new(TOKEN);
            config.base_url = base_url;
            config.listen_on = listen_on;
            config.socket_mode = socket_mode;
            config.max_buffer_duration = Duration::from_millis(20);
            config.log_level = LogLevel::Silent;
            config.on_listening = Some(Box::new(move |address| listening.send(address.clone()).unwrap()));
            agent::run(config, async {
                let _ = stopped.await;
            })
            .await
            .unwrap();
        });
    });

    (address.recv_timeout(Duration::from_secs(5)).unwrap(), stop, handle)
}

fn app(uri: String) -> Application {
    testing::install();
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_envs([
            ("NIGHTWATCH_TOKEN", TOKEN.to_owned()),
            ("NIGHTWATCH_INGEST_URI", uri),
            ("NIGHTWATCH_SERVER", "web-1".to_owned()),
            ("DATABASE_URL", "sqlite::memory:".to_owned()),
            ("DB_CONNECTION", "sqlite".to_owned()),
        ])
        .with_providers(|providers| {
            providers.add(Nightwatch::new());
        })
        .with_routing(|routing, _| {
            routing.web(|route| {
                route.get("/", querying);
            });
        })
        .create()
}

#[laravel::test]
async fn records_travel_through_the_agent_to_nightwatch() {
    let ingest = FakeIngest::start();
    let (address, stop, handle) = run_agent(&ingest, "127.0.0.1:0".into(), None);

    app(address.to_string()).get("/").await.assert_ok();

    ingest
        .wait_until(|ingest| ingest.records(&["request"]).len() == 1 && ingest.records(&["query"]).len() == 1)
        .await;
    assert_eq!(text(&ingest.records(&["request"])[0], "server"), "web-1");
    drop(stop);
    handle.join().unwrap();
}

#[cfg(unix)]
#[laravel::test]
async fn records_travel_through_the_agent_over_a_socket() {
    let dir = std::path::PathBuf::from(format!("/tmp/nw-e2e-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let socket = format!("unix://{}", dir.join("nightwatch.sock").display());
    let ingest = FakeIngest::start();
    let (address, stop, handle) = run_agent(&ingest, socket.clone(), Some(0o600));
    assert!(matches!(address, Address::Unix(_)), "{address:?}");

    app(socket).get("/").await.assert_ok();

    ingest
        .wait_until(|ingest| ingest.records(&["request"]).len() == 1 && ingest.records(&["query"]).len() == 1)
        .await;
    drop(stop);
    handle.join().unwrap();
    assert!(!dir.join("nightwatch.sock").exists());
    std::fs::remove_dir_all(dir).unwrap();
}
