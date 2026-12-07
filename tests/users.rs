mod common;

use common::{configure, number, text};
use laravel::auth::Authenticatable;
use laravel::foundation::ApplicationBuilder;
use laravel::testing::prelude::*;
use laravel_nightwatch::testing::FakeAgent;
use laravel_nightwatch::{Nightwatch, UserDetails};

#[derive(Clone)]
struct User {
    id: i64,
    name: String,
    email: String,
}

impl Authenticatable for User {
    type Id = i64;

    fn auth_id(&self) -> i64 {
        self.id
    }

    fn auth_password(&self) -> Option<&laravel::hash::PasswordHash> {
        None
    }

    fn remember_token(&self) -> Option<&str> {
        None
    }
}

fn taylor() -> User {
    User {
        id: 42,
        name: "Taylor Otwell".into(),
        email: "taylor@example.com".into(),
    }
}

#[derive(laravel::queue::Queueable)]
pub struct Audit {}

#[laravel::queue::job]
impl Audit {
    async fn handle(self) {}
}

async fn dashboard() -> laravel::Result<&'static str> {
    tracing::warn!("Viewing the dashboard");
    Audit {}.dispatch().await?;
    Ok("dashboard")
}

fn app(agent: &FakeAgent) -> ApplicationBuilder {
    let nightwatch = Nightwatch::new().users(|user: &User| UserDetails {
        name: user.name.clone(),
        username: user.email.clone(),
    });
    configure(agent, nightwatch)
        .with_env("QUEUE_CONNECTION", "memory")
        .with_routing(|routing, _| {
            routing.web(|route| {
                route.get("/dashboard", dashboard);
            });
        })
}

#[laravel::test]
async fn the_authenticated_user_is_recorded() {
    let agent = FakeAgent::start();
    let app = app(&agent).create();

    app.get("/dashboard").acting_as(&taylor()).await.assert_ok();

    let request = agent.assert_recorded("request").await;
    assert_eq!(text(&request, "user"), "42");
    let user = agent.assert_recorded("user").await;
    assert_eq!(text(&user, "id"), "42");
    assert_eq!(text(&user, "name"), "Taylor Otwell");
    assert_eq!(text(&user, "username"), "taylor@example.com");
    assert!(number(&user, "timestamp") > 0.0);
    let log = agent.assert_recorded("log").await;
    assert_eq!(text(&log, "user"), "42");

    // The job the request dispatched carries its user and trace.
    app.command("queue:work memory --stop-when-empty")
        .await
        .assert_successful();
    let attempt = agent.assert_recorded("job-attempt").await;
    assert_eq!(text(&attempt, "user"), "42");
    assert_eq!(text(&attempt, "trace_id"), text(&request, "trace_id"));
}

#[laravel::test]
async fn a_guest_has_no_user_record() {
    let agent = FakeAgent::start();
    let app = app(&agent).create();

    app.get("/dashboard").await.assert_ok();

    let request = agent.assert_recorded("request").await;
    assert_eq!(text(&request, "user"), "");
    assert!(agent.records(&["user"]).is_empty());
}
