#![allow(dead_code, reason = "each test file uses part of the helpers")]

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use laravel::Application;
use laravel::config::queue::ConnectionConfig;
use laravel::foundation::ApplicationBuilder;
use laravel::queue::{Driver, Reservation, ReservedJob};
use laravel_nightwatch::testing::{self, FakeAgent};
use laravel_nightwatch::{Nightwatch, RecordQueuedJobs};
use serde_json::Value;

/// A test application with Nightwatch installed, sending its records to `agent`.
pub fn configure(agent: &FakeAgent, nightwatch: Nightwatch) -> ApplicationBuilder {
    testing::install();
    let queue = MemoryQueue::default();
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_envs(agent.env())
        .with_envs([
            ("NIGHTWATCH_SERVER", "web-1"),
            ("NIGHTWATCH_DEPLOY", "v1.2.3"),
            ("DATABASE_URL", "sqlite::memory:"),
            ("DB_CONNECTION", "sqlite"),
            ("LOG_LEVEL", "info"),
        ])
        .with_config(|config, _| {
            config
                .queue
                .add_connection("memory", ConnectionConfig::custom("memory"));
        })
        .with_services(move |app| {
            let queue = queue.clone();
            app.queue().extend("memory", move |_app, _definition| {
                let queue = queue.clone();
                async move { Ok(RecordQueuedJobs::new("memory", queue)) }
            });
        })
        .with_providers(move |providers| {
            providers.add(nightwatch);
        })
}

/// A field of a record, as text.
pub fn text(record: &Value, key: &str) -> String {
    match record.get(key) {
        Some(Value::String(text)) => text.clone(),
        Some(Value::Null) | None => String::new(),
        Some(other) => other.to_string(),
    }
}

/// A field of a record, as a number.
pub fn number(record: &Value, key: &str) -> f64 {
    record.get(key).and_then(Value::as_f64).unwrap_or_default()
}

/// A queue that keeps its jobs in memory, shared by every connection that uses it.
#[derive(Clone, Default)]
pub struct MemoryQueue {
    jobs: Arc<Mutex<VecDeque<(String, String, u32)>>>,
}

pub struct MemoryJob {
    queue: String,
    payload: String,
    attempts: u32,
    jobs: Arc<Mutex<VecDeque<(String, String, u32)>>>,
}

impl ReservedJob for MemoryJob {
    fn queue(&self) -> &str {
        &self.queue
    }

    fn payload(&self) -> &str {
        &self.payload
    }

    fn attempts(&self) -> u32 {
        self.attempts
    }

    async fn renew(&self) -> laravel::Result<Reservation> {
        Ok(Reservation::Held)
    }

    async fn delete(&self) -> laravel::Result<Reservation> {
        Ok(Reservation::Held)
    }

    async fn release(&self, _delay: Duration) -> laravel::Result<Reservation> {
        self.jobs
            .lock()
            .unwrap()
            .push_back((self.queue.clone(), self.payload.clone(), self.attempts));
        Ok(Reservation::Held)
    }
}

impl Driver for MemoryQueue {
    type Job = MemoryJob;

    async fn push(&self, queue: &str, payload: String, _delay: Duration) -> laravel::Result<()> {
        self.jobs.lock().unwrap().push_back((queue.to_owned(), payload, 0));
        Ok(())
    }

    async fn reserve(&self, queues: &[String]) -> laravel::Result<Option<MemoryJob>> {
        let mut jobs = self.jobs.lock().unwrap();
        let Some(index) = jobs.iter().position(|(queue, _, _)| queues.contains(queue)) else {
            return Ok(None);
        };
        let (queue, payload, attempts) = jobs.remove(index).unwrap();
        Ok(Some(MemoryJob {
            queue,
            payload,
            attempts: attempts + 1,
            jobs: Arc::clone(&self.jobs),
        }))
    }

    async fn clear(&self, _queue: &str) -> laravel::Result<u64> {
        let mut jobs = self.jobs.lock().unwrap();
        let count = jobs.len() as u64;
        jobs.clear();
        Ok(count)
    }
}
