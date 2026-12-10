//! Finding a request's authenticated user for user records, whatever the application's user type.

use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::Arc;

use http::request::Parts;
use laravel::auth::{Auth, Authenticatable};
use laravel::axum::extract::FromRequestParts as _;

use crate::hooks::UserDetails;

pub(crate) type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The application's users, without their type.
pub(crate) trait Users: Send + Sync {
    /// The request's authentication, which loads the user when asked.
    fn auth<'a>(&'a self, parts: &'a mut Parts) -> BoxFuture<'a, Option<Box<dyn LoadUser>>>;
}

/// A request's authentication, without the user's type.
pub(crate) trait LoadUser: Send {
    /// The user's ID and details, or `None` for a guest.
    fn load(self: Box<Self>) -> BoxFuture<'static, Option<(String, UserDetails)>>;
}

pub(crate) struct UsersOf<U, F> {
    details: Arc<F>,
    user: PhantomData<fn() -> U>,
}

impl<U, F> UsersOf<U, F> {
    pub(crate) fn new(details: F) -> Self {
        Self {
            details: Arc::new(details),
            user: PhantomData,
        }
    }
}

impl<U, F> Users for UsersOf<U, F>
where
    U: Authenticatable,
    F: Fn(&U) -> UserDetails + Send + Sync + 'static,
{
    fn auth<'a>(&'a self, parts: &'a mut Parts) -> BoxFuture<'a, Option<Box<dyn LoadUser>>> {
        Box::pin(async move {
            let auth = Auth::<U>::from_request_parts(parts, &()).await.ok()?;
            Some(Box::new(Loading {
                auth,
                details: Arc::clone(&self.details),
            }) as Box<dyn LoadUser>)
        })
    }
}

struct Loading<U: Authenticatable, F> {
    auth: Auth<U>,
    details: Arc<F>,
}

impl<U, F> LoadUser for Loading<U, F>
where
    U: Authenticatable,
    F: Fn(&U) -> UserDetails + Send + Sync + 'static,
{
    fn load(self: Box<Self>) -> BoxFuture<'static, Option<(String, UserDetails)>> {
        Box::pin(async move {
            let user = self.auth.user().await.ok()??;
            let id = match serde_json::to_value(user.auth_id()).ok()? {
                serde_json::Value::String(id) => id,
                id => id.to_string(),
            };
            Some((id, (self.details)(&user)))
        })
    }
}
