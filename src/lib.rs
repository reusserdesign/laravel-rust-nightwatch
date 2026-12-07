//! The [Laravel Nightwatch](https://nightwatch.laravel.com) agent client for Laravel for Rust,
//! after [laravel/nightwatch](https://github.com/laravel/nightwatch).

pub mod address;
pub mod agent;
mod api;
mod commands;
mod config;
mod core;
mod exceptions;
mod execution;
pub mod hashing;
mod hooks;
mod layer;
mod listeners;
mod queue;
mod records;
mod request;
mod users;
pub mod wire;

pub use self::api::{
    Sample, dont_sample, ignore, notify, pause, paused, record_notification, record_queued_job, report, resume, sample,
    sampling,
};
pub use self::commands::{AgentCommand, DeployCommand, StatusCommand};
pub use self::config::{Config, Filtering, Ingest, Level, SampleRates};
pub use self::hooks::{
    CacheEvent, Command, DEFAULT_VENDOR_CACHE_KEYS, DEFAULT_VENDOR_COMMANDS, Exception, Hooks, IngestingEvents, Mail,
    Notification, OutgoingRequest, Query, QueuedJob, Request, UserDetails,
};
pub use self::layer::NightwatchLayer;
pub use self::queue::RecordQueuedJobs;

/// The laravel/nightwatch release this package follows. The agent sends it in its `User-Agent`,
/// as `NightwatchAgent/<version>`.
pub const VERSION: &str = "1.30.7";
