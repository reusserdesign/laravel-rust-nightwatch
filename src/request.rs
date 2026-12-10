//! Request records: the global middleware that starts each request's execution and records the
//! request once its response has been sent, and the `web` and `api` group middleware that marks
//! when the route's own work starts and ends.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll};
use std::time::Duration;

use bytes::Bytes;
use http::HeaderMap;
use http_body::{Body as HttpBody, Frame, SizeHint};
use laravel::axum::body::Body;
use laravel::http::{Middleware, Next, Request, Response};
use serde_json::{Map, Value};

use crate::core::{Core, HIDDEN_SAMPLING, HIDDEN_TRACE, HIDDEN_USER};
use crate::execution::{Execution, Source, Stage};
use crate::hashing::xxh128;
use crate::hooks;
use crate::layer::{current_execution, current_root, serialized_context};
use crate::records::{Record, RequestRecord, TEXT, TINY_TEXT, Timestamp, UserRecord, encode, micros, restrict};

/// The global middleware that begins each request's execution, and records the request once its
/// response has been sent.
pub(crate) struct Requests {
    pub(crate) core: Arc<Core>,
}

/// What the request record needs from the request, read before the request moves on.
struct Incoming {
    method: String,
    url: String,
    ip: String,
    headers: HeaderMap,
    request_size: u64,
}

impl Middleware for Requests {
    async fn handle(&self, request: Request, next: Next) -> laravel::Result<Response> {
        let Some(root) = current_root().filter(|root| root.source == Source::Request) else {
            return Ok(next.run(request).await);
        };
        let core = Arc::clone(&self.core);
        let execution = root.start_request(|| {
            let execution = core.execution(Source::Request, None, None);
            {
                let mut state = execution.state();
                state.started = root.created;
                state.started_at = root.created_at;
                state.preview = restrict(&format!("{} {}", request.method(), request.path()), TINY_TEXT);
            }
            execution.sample(core.config.sampling.requests);
            execution
        });
        execution.enter(Stage::BeforeMiddleware);
        laravel::context::add_hidden(HIDDEN_TRACE, &execution.trace);
        laravel::context::add_hidden(HIDDEN_SAMPLING, execution.is_sampling());

        let incoming = Incoming {
            method: request.method().as_str().to_owned(),
            url: request.full_url(),
            ip: request.ip().to_string(),
            headers: request.headers().clone(),
            request_size: request
                .header(http::header::CONTENT_LENGTH)
                .and_then(|length| length.parse().ok())
                .unwrap_or(0),
        };

        let response = next.run(request).await;
        execution.enter(Stage::Sending);
        let context = serialized_context();
        let status = response.status().as_u16();
        // The error handler already rendered a failure from later in the stack, so a response
        // that failed with the last reported exception failed with it.
        if response.status().is_server_error() {
            execution.fail_with(None);
        }
        let (parts, body) = response.into_http().into_parts();
        let finish = Box::new(move |size: u64| finish_request(&execution, incoming, status, size, &context));
        let body = Body::new(Finishing {
            body,
            size: 0,
            finish: Some(finish),
        });

        Ok(Response::from_http(http::Response::from_parts(parts, body)))
    }
}

/// The `web` and `api` group middleware that marks when the route's own work starts and ends, and
/// finds the request's user.
pub(crate) struct Stages {
    pub(crate) core: Arc<Core>,
}

impl Middleware for Stages {
    async fn handle(&self, mut request: Request, next: Next) -> laravel::Result<Response> {
        let Some(execution) = current_execution().filter(|execution| execution.source == Source::Request) else {
            return Ok(next.run(request).await);
        };
        if let Some(route) = request.current_route() {
            execution.state().route = Some((
                route.handler().to_owned(),
                route.uri().to_owned(),
                route.domain().unwrap_or_default().to_owned(),
            ));
        }
        if let Some(users) = &self.core.users {
            let (mut parts, body) = request.into_http().into_parts();
            let loading = users.auth(&mut parts).await;
            request = Request::from_http(http::Request::from_parts(parts, body));
            if let Some(loading) = loading {
                execution.state().paused += 1;
                let user = loading.load().await;
                execution.state().paused -= 1;
                if let Some((id, details)) = user {
                    execution.set_user(&id, Some(details));
                    laravel::context::add_hidden(HIDDEN_USER, &id);
                }
            }
        }
        if self.core.config.capture_request_payload && supported_content_type(request.headers()) {
            request.load_input().await?;
            let payload = payload_of(
                request.headers(),
                request.content().map(Bytes::as_ref).unwrap_or_default(),
            );
            execution.state().payload = Some(payload);
        }

        execution.enter(Stage::Action);
        let response = next.run(request).await;
        execution.enter(Stage::AfterMiddleware);

        Ok(response)
    }
}

/// A response's body that records the request once the body has been sent, or dropped when the
/// client goes away first.
struct Finishing {
    body: Body,
    size: u64,
    finish: Option<Box<dyn FnOnce(u64) + Send>>,
}

impl Finishing {
    fn finish(&mut self) {
        if let Some(finish) = self.finish.take() {
            finish(self.size);
        }
    }
}

impl HttpBody for Finishing {
    type Data = Bytes;
    type Error = laravel::axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let polled = Pin::new(&mut self.body).poll_frame(cx);
        match &polled {
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref() {
                    self.size += data.len() as u64;
                }
            }
            Poll::Ready(None | Some(Err(_))) => self.finish(),
            Poll::Pending => {}
        }
        polled
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

impl Drop for Finishing {
    fn drop(&mut self) {
        self.finish();
    }
}

/// Records the request and its user, and sends its records, as `RequestSensor` does.
fn finish_request(execution: &Arc<Execution>, incoming: Incoming, status: u16, size: u64, context: &str) {
    execution.enter(Stage::Terminating);
    let core = Arc::clone(&execution.core);
    let (route, payload, user_id, user, started) = {
        let state = execution.state();
        (
            state.route.clone(),
            state.payload.clone().unwrap_or_default(),
            state.user_id.clone(),
            state.user.clone(),
            state.started,
        )
    };
    let (action, path, domain) = route.unwrap_or_default();
    let path = if path.is_empty() || path.starts_with('/') {
        path
    } else {
        format!("/{path}")
    };
    let methods = if path.is_empty() {
        Vec::new()
    } else if incoming.method == "GET" || incoming.method == "HEAD" {
        vec!["GET".to_owned(), "HEAD".to_owned()]
    } else {
        vec![incoming.method.clone()]
    };

    let mut request = hooks::Request {
        method: incoming.method,
        url: incoming.url,
        route_name: String::new(),
        route_methods: methods,
        route_domain: domain,
        route_path: path,
        route_action: action,
        ip: incoming.ip,
        duration: Duration::ZERO,
        status_code: status,
        request_size: incoming.request_size,
        response_size: size,
        headers: incoming.headers,
        payload,
    };
    for redact in &core.config.hooks.redact_requests {
        Core::ignoring(execution, || redact(&mut request));
    }

    execution.enter(Stage::End);
    let stages = [
        Stage::Bootstrap,
        Stage::BeforeMiddleware,
        Stage::Action,
        Stage::Render,
        Stage::AfterMiddleware,
        Stage::Sending,
        Stage::Terminating,
    ]
    .map(|stage| execution.duration_of(stage));
    request.duration = stages.iter().sum();
    let mut counters = execution.counters();
    counters.context = context.to_owned();

    if !user_id.is_empty()
        && let Some(user) = user
    {
        let timestamp = Timestamp::now();
        execution.write(Box::new(move |_| {
            Some(Record::User(Box::new(UserRecord {
                v: 1,
                t: "user",
                timestamp,
                id: restrict(&user_id, TINY_TEXT),
                name: restrict(&user.name, TINY_TEXT),
                username: restrict(&user.username, TINY_TEXT),
            })))
        }));
    }

    let headers = headers_json(&core, &request.headers);
    let payload = serialize_payload(&core, &request);
    let group = xxh128(&format!(
        "{},{},{}",
        request.route_methods.join("|"),
        request.route_domain,
        request.route_path
    ));
    let timestamp = Timestamp::of(started);
    execution.write(Box::new(move |execution| {
        let state = execution.state();
        let user = state.user_id.clone();
        drop(state);
        Some(Record::Request(Box::new(RequestRecord {
            v: 1,
            t: "request",
            timestamp,
            deploy: execution.core.deploy.clone(),
            server: execution.core.server.clone(),
            _group: group,
            trace_id: execution.trace.clone(),
            user,
            method: request.method,
            url: request.url,
            route_name: request.route_name,
            route_methods: request.route_methods,
            route_domain: request.route_domain,
            route_path: request.route_path,
            route_action: request.route_action,
            ip: request.ip,
            duration: micros(request.duration),
            status_code: request.status_code,
            request_size: request.request_size,
            response_size: request.response_size,
            bootstrap: micros(stages[0]),
            before_middleware: micros(stages[1]),
            action: micros(stages[2]),
            render: micros(stages[3]),
            after_middleware: micros(stages[4]),
            sending: micros(stages[5]),
            terminating: micros(stages[6]),
            counters,
            headers,
            payload,
        })))
    }));
    execution.finish();
}

/// Encodes the headers with lowercase names, redacting those that `redact_headers` names, as
/// `RedactsHeaders` does.
pub(crate) fn headers_json(core: &Core, headers: &HeaderMap) -> String {
    let mut all: Map<String, Value> = Map::new();
    for (name, value) in headers {
        let name = name.as_str().to_ascii_lowercase();
        let value = String::from_utf8_lossy(value.as_bytes()).into_owned();
        let redacted = core
            .config
            .redact_headers
            .iter()
            .any(|redact| redact.eq_ignore_ascii_case(&name));
        let value = match (redacted, name.as_str()) {
            (false, _) => value,
            (true, "authorization" | "proxy-authorization") => redact_authorization(&value),
            (true, "cookie") => redact_cookie(&value),
            (true, _) => redacted_text(&value),
        };
        match all.entry(name).or_insert_with(|| Value::Array(Vec::new())) {
            Value::Array(values) => values.push(Value::String(value)),
            _ => unreachable!("every header holds a list"),
        }
    }

    match encode(&all) {
        Ok(encoded) => restrict(&encoded, TEXT),
        Err(_) => r#"{"_nightwatch_error":"Failed to serialize headers"}"#.to_owned(),
    }
}

fn redacted_text(value: &str) -> String {
    format!("[{} bytes redacted]", value.len())
}

/// The schemes whose name is kept when an `Authorization` header is redacted.
const AUTHORIZATION_SCHEMES: [&str; 14] = [
    "basic",
    "bearer",
    "concealed",
    "digest",
    "dpop",
    "gnap",
    "hoba",
    "mutual",
    "negotiate",
    "oauth",
    "privatetoken",
    "scram-sha-1",
    "scram-sha-256",
    "vapid",
];

fn redact_authorization(value: &str) -> String {
    match value.split_once(' ') {
        Some((scheme, rest)) if AUTHORIZATION_SCHEMES.contains(&scheme.to_ascii_lowercase().as_str()) => {
            format!("{scheme} {}", redacted_text(rest))
        }
        _ => redacted_text(value),
    }
}

fn redact_cookie(value: &str) -> String {
    let mut cookies = Vec::new();
    for cookie in value.split(';') {
        let Some((name, value)) = cookie.split_once('=') else {
            return redacted_text(value);
        };
        cookies.push(format!("{}={}", name.trim(), redacted_text(value)));
    }

    cookies.join("; ")
}

/// The media type of the request's body, without its parameters.
fn media_type(headers: &HeaderMap) -> String {
    headers
        .get(http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase()
}

/// Whether the request's input can be kept.
fn supported_content_type(headers: &HeaderMap) -> bool {
    let media_type = media_type(headers);

    media_type == "application/x-www-form-urlencoded"
        || media_type == "application/json"
        || media_type.ends_with("+json")
}

/// Reads the request's input from its body.
fn payload_of(headers: &HeaderMap, body: &[u8]) -> Map<String, Value> {
    if body.is_empty() {
        return Map::new();
    }
    let media_type = media_type(headers);
    if media_type == "application/x-www-form-urlencoded" {
        let mut payload = Map::new();
        for pair in String::from_utf8_lossy(body).split('&').filter(|pair| !pair.is_empty()) {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            let (key, value) = (percent_decode(key), percent_decode(value));
            match payload.get_mut(&key) {
                Some(Value::Array(values)) => values.push(Value::String(value)),
                Some(existing) => *existing = Value::Array(vec![existing.take(), Value::String(value)]),
                None => {
                    payload.insert(key, Value::String(value));
                }
            }
        }
        return payload;
    }

    match serde_json::from_slice(body) {
        Ok(Value::Object(payload)) => payload,
        _ => Map::new(),
    }
}

fn percent_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        match bytes[index] {
            b'+' => decoded.push(b' '),
            b'%' if index + 2 < bytes.len() => match u8::from_str_radix(&text[index + 1..index + 3], 16) {
                Ok(byte) => {
                    decoded.push(byte);
                    index += 2;
                }
                Err(_) => decoded.push(b'%'),
            },
            byte => decoded.push(byte),
        }
        index += 1;
    }

    String::from_utf8_lossy(&decoded).into_owned()
}

/// The input of a request that failed with a `500`, as `RequestSensor` serializes it.
fn serialize_payload(core: &Core, request: &hooks::Request) -> String {
    if request.status_code != 500 {
        return String::new();
    }
    if matches!(request.method.as_str(), "GET" | "HEAD" | "OPTIONS" | "TRACE") && request.payload.is_empty() {
        return String::new();
    }
    if !core.config.capture_request_payload {
        return r#"{"_nightwatch_error":"NOT_ENABLED"}"#.to_owned();
    }
    if !supported_content_type(&request.headers) && request.payload.is_empty() {
        return r#"{"_nightwatch_error":"UNSUPPORTED_CONTENT_TYPE"}"#.to_owned();
    }
    let mut payload = redact_payload(core, &request.payload);
    payload.insert("_nightwatch_files".to_owned(), Value::Array(Vec::new()));
    match encode(&payload) {
        Ok(encoded) => restrict(&encoded, TEXT),
        Err(_) => r#"{"_nightwatch_error":"SERIALIZATION_FAILED"}"#.to_owned(),
    }
}

/// Replaces the text values of `redact_payload_fields`, at any depth, with their length.
fn redact_payload(core: &Core, values: &Map<String, Value>) -> Map<String, Value> {
    values
        .iter()
        .map(|(key, value)| {
            let value = match value {
                Value::Object(nested) => Value::Object(redact_payload(core, nested)),
                Value::String(text) if core.config.redact_payload_fields.contains(key) => {
                    Value::String(redacted_text(text))
                }
                other => other.clone(),
            };
            (key.clone(), value)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn core() -> Core {
        let config = crate::Config::from_env(&laravel::config::Env::default(), "info", std::path::PathBuf::new());
        Core::new(config, None)
    }

    #[test]
    fn headers_are_redacted_by_name() {
        let mut headers = HeaderMap::new();
        headers.insert("Authorization", "Bearer abc123".parse().unwrap());
        headers.insert("Cookie", "session=abc; theme=dark".parse().unwrap());
        headers.insert("X-XSRF-TOKEN", "token".parse().unwrap());
        headers.insert("Proxy-Authorization", "Custom secret".parse().unwrap());
        headers.append("Accept", "text/html".parse().unwrap());
        headers.append("Accept", "application/json".parse().unwrap());
        assert_eq!(
            headers_json(&core(), &headers),
            concat!(
                r#"{"authorization":["Bearer [6 bytes redacted]"],"cookie":["session=[3 bytes redacted]; theme=[4 bytes redacted]"],"#,
                r#""x-xsrf-token":["[5 bytes redacted]"],"proxy-authorization":["[13 bytes redacted]"],"#,
                r#""accept":["text/html","application/json"]}"#
            )
        );
    }

    #[test]
    fn form_and_json_input_are_read() {
        let mut headers = HeaderMap::new();
        headers.insert("content-type", "application/x-www-form-urlencoded".parse().unwrap());
        let payload = payload_of(&headers, b"name=Taylor+Otwell&tags=a&tags=b&email=t%40example.com");
        assert_eq!(
            Value::Object(payload).to_string(),
            r#"{"name":"Taylor Otwell","tags":["a","b"],"email":"t@example.com"}"#
        );

        headers.insert(
            "content-type",
            "application/vnd.api+json; charset=utf-8".parse().unwrap(),
        );
        let payload = payload_of(&headers, br#"{"password":"secret","nested":{"password":"x"}}"#);
        let redacted = redact_payload(&core(), &payload);
        assert_eq!(
            Value::Object(redacted).to_string(),
            r#"{"password":"[6 bytes redacted]","nested":{"password":"[1 bytes redacted]"}}"#
        );
    }
}
