//! The [Laravel Nightwatch](https://nightwatch.laravel.com) agent client for Laravel for Rust,
//! after [laravel/nightwatch](https://github.com/laravel/nightwatch).

pub mod address;
pub mod agent;
mod commands;
mod config;
mod core;
mod exceptions;
mod execution;
pub mod hashing;
mod hooks;
mod layer;
mod listeners;
mod records;
mod request;
mod users;
pub mod wire;

pub use self::config::{Config, Filtering, Ingest, Level, SampleRates};
pub use self::hooks::{
    CacheEvent, Command, DEFAULT_VENDOR_CACHE_KEYS, DEFAULT_VENDOR_COMMANDS, Exception, Hooks, IngestingEvents, Mail,
    Notification, OutgoingRequest, Query, QueuedJob, Request, UserDetails,
};
pub use self::layer::NightwatchLayer;

/// The laravel/nightwatch release this package follows. The agent sends it in its `User-Agent`,
/// as `NightwatchAgent/<version>`.
pub const VERSION: &str = "1.30.7";
