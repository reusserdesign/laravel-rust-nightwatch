mod common;

use common::{configure, number, text};
use laravel::console::{Console, clap};
use laravel::foundation::ApplicationBuilder;
use laravel::queue::{Queueable, job};
use laravel::testing::prelude::*;
use laravel_nightwatch::Nightwatch;
use laravel_nightwatch::testing::FakeAgent;

#[derive(Queueable)]
pub struct SendInvoice {
    pub invoice: i64,
}

#[job]
impl SendInvoice {
    async fn handle(self) -> laravel::Result<()> {
        laravel::db::query!("select 1").scalar::<i64>().await?;
        tracing::warn!(invoice = self.invoice, "Sending the invoice");
        Ok(())
    }
}

/// Queue an invoice.
#[derive(clap::Parser)]
#[command(name = "invoices:queue")]
pub struct QueueInvoice {}

#[laravel::console::command]
impl QueueInvoice {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        laravel::db::query!("select 2").scalar::<i64>().await?;
        SendInvoice { invoice: 7 }.dispatch().on_connection("memory").await?;
        console.info("Queued.");
        Ok(())
    }
}

/// Fail.
#[derive(clap::Parser)]
#[command(name = "invoices:fail")]
pub struct FailingCommand {}

#[laravel::console::command]
impl FailingCommand {
    async fn handle(self) -> laravel::Result<()> {
        Err(laravel::Error::msg("the ledger is locked"))
    }
}

fn app(agent: &FakeAgent, nightwatch: Nightwatch) -> ApplicationBuilder {
    configure(agent, nightwatch)
        .with_env("QUEUE_CONNECTION", "memory")
        .with_commands(|commands, _| {
            commands.add::<QueueInvoice>().add::<FailingCommand>();
        })
}

#[laravel::test]
async fn a_command_is_recorded_with_its_work() {
    let agent = FakeAgent::start();
    let app = app(&agent, Nightwatch::new()).create();

    app.command("invoices:queue").await.assert_successful();

    let command = agent.assert_recorded("command").await;
    assert_eq!(text(&command, "name"), "invoices:queue");
    assert_eq!(text(&command, "class"), "invoices:queue");
    assert_eq!(number(&command, "exit_code"), 0.0);
    assert_eq!(number(&command, "queries"), 1.0);
    assert_eq!(number(&command, "jobs_queued"), 1.0);
    assert_eq!(
        text(&command, "_group"),
        laravel_nightwatch::hashing::xxh128("invoices:queue")
    );

    let query = agent.assert_recorded("query").await;
    assert_eq!(text(&query, "execution_source"), "command");
    assert_eq!(text(&query, "trace_id"), text(&command, "trace_id"));

    let queued = agent.assert_recorded("queued-job").await;
    assert_eq!(text(&queued, "connection"), "memory");
    assert_eq!(text(&queued, "queue"), "default");
    assert!(text(&queued, "name").ends_with("SendInvoice"), "{queued}");
    assert_eq!(text(&queued, "job_id").len(), 36);
}

#[laravel::test]
async fn a_failing_command_records_its_exception_unhandled() {
    let agent = FakeAgent::start();
    let app = app(&agent, Nightwatch::new()).create();

    app.command("invoices:fail").await.assert_failed();

    let command = agent.assert_recorded("command").await;
    assert_eq!(number(&command, "exit_code"), 1.0);
    assert_eq!(text(&command, "exception_preview"), "the ledger is locked");
    let exception = agent.assert_recorded("exception").await;
    assert_eq!(exception["handled"], false);
    assert_eq!(text(&exception, "execution_source"), "command");
}

#[laravel::test]
async fn a_job_attempt_continues_the_trace_that_dispatched_it() {
    let agent = FakeAgent::start();
    let app = app(&agent, Nightwatch::new()).create();

    app.command("invoices:queue").await.assert_successful();
    app.command("queue:work memory --stop-when-empty")
        .await
        .assert_successful();

    let command = agent.assert_recorded("command").await;
    let attempt = agent.assert_recorded("job-attempt").await;
    assert_eq!(text(&attempt, "trace_id"), text(&command, "trace_id"));
    assert_eq!(text(&attempt, "status"), "processed");
    assert_eq!(text(&attempt, "connection"), "memory");
    assert_eq!(number(&attempt, "attempt"), 1.0);
    assert_eq!(number(&attempt, "queries"), 1.0);
    assert_eq!(number(&attempt, "logs"), 1.0);
    assert!(text(&attempt, "name").ends_with("SendInvoice"), "{attempt}");
    let queued = agent.assert_recorded("queued-job").await;
    assert_eq!(text(&attempt, "job_id"), text(&queued, "job_id"));

    let log = agent.assert_recorded("log").await;
    assert_eq!(text(&log, "execution_source"), "job");
    assert_eq!(text(&log, "execution_id"), text(&attempt, "attempt_id"));
    assert_ne!(text(&attempt, "attempt_id"), text(&attempt, "trace_id"));
    // The worker itself isn't a command of its own.
    assert_eq!(agent.records(&["command"]).len(), 1);
}

#[laravel::test]
async fn an_unsampled_command_dispatches_unsampled_jobs() {
    let agent = FakeAgent::start();
    let app = app(&agent, Nightwatch::new())
        .with_env("NIGHTWATCH_COMMAND_SAMPLE_RATE", "0")
        .create();

    app.command("invoices:queue").await.assert_successful();
    app.command("queue:work memory --stop-when-empty")
        .await
        .assert_successful();

    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    agent.assert_nothing_recorded(&[]);
}

#[laravel::test]
async fn scheduled_tasks_are_recorded() {
    let agent = FakeAgent::start();
    let app = app(&agent, Nightwatch::new())
        .with_schedule(|schedule, _| {
            schedule
                .call(|| async {
                    tracing::warn!("Pruning");
                })
                .name("prune")
                .every_minute();
            schedule
                .call(|| async { Err::<(), _>(laravel::Error::msg("the backup disk is full")) })
                .name("backup")
                .every_minute();
            schedule
                .call(|| async {})
                .name("never")
                .every_minute()
                .when(|| async { false });
        })
        .create();

    app.command("schedule:run").await;

    let tasks = agent.wait_for(3, &["scheduled-task"]).await;
    let status = |name: &str| {
        tasks
            .iter()
            .find(|task| text(task, "name") == name)
            .map(|task| text(task, "status"))
            .unwrap_or_default()
    };
    assert_eq!(status("prune"), "processed");
    assert_eq!(status("backup"), "failed");
    assert_eq!(status("never"), "skipped");
    let prune = tasks.iter().find(|task| text(task, "name") == "prune").unwrap();
    assert_eq!(text(prune, "cron"), "* * * * *");
    assert_eq!(text(prune, "timezone"), "UTC");
    assert_eq!(number(prune, "logs"), 1.0);
    let exception = agent.assert_recorded("exception").await;
    assert_eq!(text(&exception, "execution_source"), "schedule");
    assert_eq!(exception["handled"], false);
    // `schedule:run` itself isn't a command record.
    assert!(agent.records(&["command"]).is_empty());
}
