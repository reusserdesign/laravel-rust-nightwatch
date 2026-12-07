//! Queued job records, through a queue driver that records each job it pushes.

use std::time::{Duration, Instant};

use laravel::queue::{Driver, QueueSizes};

/// A queue driver that records each job pushed through it as a queued job, as Nightwatch records
/// Laravel's `JobQueued` events. Laravel for Rust dispatches no event when a job is queued, so
/// wrap the driver of the connections whose jobs you want to see:
///
/// ```no_run
/// # struct BeanstalkdDriver;
/// # impl BeanstalkdDriver { async fn connect(_: &str) -> laravel::Result<Self> { Ok(Self) } }
/// # struct BeanstalkdJob;
/// # impl laravel::queue::ReservedJob for BeanstalkdJob {
/// #     fn queue(&self) -> &str { "default" }
/// #     fn payload(&self) -> &str { "{}" }
/// #     fn attempts(&self) -> u32 { 1 }
/// #     async fn renew(&self) -> laravel::Result<laravel::queue::Reservation> { Ok(laravel::queue::Reservation::Held) }
/// #     async fn delete(&self) -> laravel::Result<laravel::queue::Reservation> { Ok(laravel::queue::Reservation::Held) }
/// #     async fn release(&self, _: std::time::Duration) -> laravel::Result<laravel::queue::Reservation> { Ok(laravel::queue::Reservation::Held) }
/// # }
/// # impl laravel::queue::Driver for BeanstalkdDriver {
/// #     type Job = BeanstalkdJob;
/// #     async fn push(&self, _: &str, _: String, _: std::time::Duration) -> laravel::Result<()> { Ok(()) }
/// #     async fn reserve(&self, _: &[String]) -> laravel::Result<Option<BeanstalkdJob>> { Ok(None) }
/// #     async fn clear(&self, _: &str) -> laravel::Result<u64> { Ok(0) }
/// # }
/// use laravel_nightwatch::RecordQueuedJobs;
///
/// laravel::Application::configure().with_services(|app| {
///     app.queue().extend("beanstalkd", |_app, definition| async move {
///         let driver = BeanstalkdDriver::connect("127.0.0.1:11300").await?;
///         Ok(RecordQueuedJobs::new(definition.name(), driver))
///     });
/// });
/// ```
///
/// The wrapper keeps the driver's bulk pushes and queue sizes.
#[derive(Debug)]
pub struct RecordQueuedJobs<D> {
    connection: String,
    driver: D,
}

impl<D> RecordQueuedJobs<D> {
    /// Wraps the driver of the connection named `connection`.
    pub fn new(connection: impl Into<String>, driver: D) -> Self {
        Self {
            connection: connection.into(),
            driver,
        }
    }

    /// The wrapped driver.
    pub const fn driver(&self) -> &D {
        &self.driver
    }
}

impl<D: Driver> Driver for RecordQueuedJobs<D> {
    type Job = D::Job;

    async fn push(&self, queue: &str, payload: String, delay: Duration) -> laravel::Result<()> {
        let started = Instant::now();
        let recorded = payload.clone();
        self.driver.push(queue, payload, delay).await?;
        crate::record_queued_job(&self.connection, queue, &recorded, started.elapsed());

        Ok(())
    }

    async fn reserve(&self, queues: &[String]) -> laravel::Result<Option<Self::Job>> {
        self.driver.reserve(queues).await
    }

    async fn clear(&self, queue: &str) -> laravel::Result<u64> {
        self.driver.clear(queue).await
    }

    async fn bulk(&self, queue: &str, payloads: Vec<String>) -> laravel::Result<()> {
        let started = Instant::now();
        let recorded = payloads.clone();
        self.driver.bulk(queue, payloads).await?;
        let duration = started.elapsed();
        for payload in &recorded {
            crate::record_queued_job(&self.connection, queue, payload, duration);
        }

        Ok(())
    }

    async fn sizes(&self, queue: &str) -> laravel::Result<Option<QueueSizes>> {
        self.driver.sizes(queue).await
    }
}
