//! The [Laravel Nightwatch](https://nightwatch.laravel.com) agent client for Laravel for Rust,
//! after [laravel/nightwatch](https://github.com/laravel/nightwatch). It records an application's
//! requests, queries, cache events, commands, scheduled tasks, job attempts, queued jobs,
//! exceptions, logs, mail, notifications, outgoing requests, and users, and sends them to the
//! local Nightwatch agent that `nightwatch:agent` runs, which ships them to Nightwatch.
//!
//! Register the service provider in `src/app.rs`:
//!
//! ```no_run
//! use laravel::Application;
//! use laravel_nightwatch::Nightwatch;
//!
//! Application::configure().with_providers(|providers| {
//!     providers.add(Nightwatch::new());
//! });
//! ```
//!
//! then run the agent beside the application with `NIGHTWATCH_TOKEN` set:
//!
//! ```shell
//! laravel nightwatch:agent
//! ```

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
#[cfg(feature = "testing")]
pub mod testing;
mod users;
pub mod wire;

use std::sync::Arc;

use laravel::config::Env;
use laravel::container::{Container, Registrar};
use laravel::foundation::ServiceProvider;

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
use crate::core::{Core, Handle};
use crate::users::{Users, UsersOf};

/// The laravel/nightwatch release this package follows. The agent sends it in its `User-Agent`,
/// as `NightwatchAgent/<version>`.
pub const VERSION: &str = "1.30.7";

type Configure = Arc<dyn Fn(&mut Config) + Send + Sync>;

/// The service provider. It reads the settings from the environment, registers the
/// `nightwatch:agent`, `nightwatch:status`, and `nightwatch:deploy` commands, and, unless
/// `NIGHTWATCH_ENABLED` is false, the log layer, middleware, listeners, and reporter that record
/// the application's work.
///
/// ```no_run
/// use laravel_nightwatch::{Nightwatch, UserDetails};
/// # #[derive(Clone)] struct User { id: i64, name: String, email: String }
/// # impl laravel::auth::Authenticatable for User {
/// #     type Id = i64;
/// #     fn auth_id(&self) -> i64 { self.id }
/// #     fn auth_password(&self) -> Option<&laravel::hash::PasswordHash> { None }
/// #     fn remember_token(&self) -> Option<&str> { None }
/// # }
///
/// let nightwatch = Nightwatch::new()
///     .users(|user: &User| UserDetails {
///         name: user.name.clone(),
///         username: user.email.clone(),
///     })
///     .configure(|config| {
///         config.hooks.reject_queries(|query| query.sql.contains("telescope_entries"));
///     });
/// ```
#[derive(Clone, Default)]
pub struct Nightwatch {
    configure: Vec<Configure>,
    users: Option<Arc<dyn Users>>,
}

impl std::fmt::Debug for Nightwatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Nightwatch")
            .field("configure", &self.configure.len())
            .field("users", &self.users.is_some())
            .finish()
    }
}

impl Nightwatch {
    /// The service provider, with the settings the environment gives.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Changes the settings read from the environment, such as to add hooks.
    #[must_use]
    pub fn configure(mut self, configure: impl Fn(&mut Config) + Send + Sync + 'static) -> Self {
        self.configure.push(Arc::new(configure));
        self
    }

    /// Records the authenticated user of type `U` with each request, named in user records by
    /// `details`, as `Nightwatch::user` does. The user is the one the session or a request guard
    /// authenticates for the request's route.
    #[must_use]
    pub fn users<U, F>(mut self, details: F) -> Self
    where
        U: laravel::auth::Authenticatable,
        F: Fn(&U) -> UserDetails + Send + Sync + 'static,
    {
        self.users = Some(Arc::new(UsersOf::<U, F>::new(details)));
        self
    }
}

impl ServiceProvider for Nightwatch {
    fn config(&self, config: &mut laravel::config::Config, env: &Env) {
        let mut settings = Config::from_env(env, config.logging.level.as_str(), config.app.base_path.clone());
        for configure in &self.configure {
            configure(&mut settings);
        }
        config.set(settings);
        config.set(Handle::default());
    }

    fn register(&self, app: &mut Registrar) {
        let settings = app.config().section::<Config>().clone();
        let enabled = settings.enabled;
        let core = Arc::new(Core::new(settings, self.users.clone()));
        let _ = app.config().section::<Handle>().0.set(Arc::clone(&core));

        app.commands()
            .add::<AgentCommand>()
            .add::<StatusCommand>()
            .add::<DeployCommand>();
        if !enabled {
            return;
        }

        app.logging().layer(NightwatchLayer::new());
        let middleware = app.middleware();
        middleware.prepend(request::Requests {
            core: Arc::clone(&core),
        });
        middleware.web(|web| {
            web.append(request::Stages {
                core: Arc::clone(&core),
            });
        });
        middleware.api(|api| {
            api.append(request::Stages {
                core: Arc::clone(&core),
            });
        });
        app.events()
            .listen(listeners::job_processed)
            .listen(listeners::job_failed)
            .listen(listeners::task_finished)
            .listen(listeners::task_failed)
            .listen(listeners::task_skipped);
        app.errors().report_all(listeners::report);
    }

    async fn boot(&self, app: &Container) -> laravel::Result<()> {
        #[cfg(feature = "database")]
        if app.config().get::<Config>().is_some_and(|config| config.enabled)
            && let Ok(manager) = app.resolve::<laravel::db::DatabaseManager>().await
        {
            manager.listen(listeners::query);
        }
        #[cfg(not(feature = "database"))]
        let _ = app;

        Ok(())
    }
}
