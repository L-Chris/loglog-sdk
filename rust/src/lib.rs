//! Async Rust SDK for the loglog user-log reporting service (protocol v1).
//!
//! The client buffers structured log events in memory and delivers them in
//! the background over `POST /v1/logs`. Business calls never wait on the
//! network. See `loglog-sdk/README.md` for the shared design.
//!
//! ```no_run
//! use loglog_sdk::Client;
//! use serde_json::json;
//!
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let client = Client::builder()
//!     .endpoint("https://logs.example.com/v1/logs")
//!     .write_key(std::env::var("LOGLOG_WRITE_KEY")?)
//!     .environment("production")
//!     .release("1.0.0")
//!     .build()?;
//!
//! let log = client.with_user("u_42").with_session("s_71");
//! log.info("开始保存草稿", json!({ "action": "draft.save" }));
//! log.error("保存草稿超时", json!({
//!     "action": "draft.save", "elapsed_ms": 3021, "retryable": true
//! }));
//! let report = client.flush().await;
//! println!("{report:?}");
//! # Ok(())
//! # }
//! ```
//!
//! Notes:
//! - `Client::builder().build()` must be called inside a Tokio runtime.
//! - Write keys are append-only credentials and must be treated as public;
//!   never put admin credentials into the SDK.
//! - Only pass non-sensitive business identifiers. Sanitize free text,
//!   error stacks and context values before handing them to the SDK.

mod event;
mod worker;

use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use serde_json::Value;
use tokio::sync::Notify;

use event::Event;

/// Source of event timestamps; replaceable for deterministic tests.
pub type TimeSource = Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>;
/// Source of event/session UUIDs; replaceable for deterministic tests.
pub type IdSource = Arc<dyn Fn() -> String + Send + Sync>;

const DEFAULT_FLUSH_TIMEOUT: Duration = Duration::from_secs(5);

/// Builder for [`Client`]. Created via [`Client::builder`].
#[derive(Default)]
pub struct ClientBuilder {
    endpoint: Option<String>,
    write_key: Option<String>,
    environment: Option<String>,
    release: Option<String>,
    session_id: Option<String>,
    time_source: Option<TimeSource>,
    id_source: Option<IdSource>,
}

impl ClientBuilder {
    /// Full URL of the ingest endpoint, e.g. `https://host/v1/logs`.
    pub fn endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.endpoint = Some(endpoint.into());
        self
    }

    /// Append-only write key for the project's Rust platform.
    pub fn write_key(mut self, write_key: impl Into<String>) -> Self {
        self.write_key = Some(write_key.into());
        self
    }

    /// Environment label, required, at most 32 UTF-8 bytes.
    pub fn environment(mut self, environment: impl Into<String>) -> Self {
        self.environment = Some(environment.into());
        self
    }

    /// Optional release label, at most 64 UTF-8 bytes.
    pub fn release(mut self, release: impl Into<String>) -> Self {
        self.release = Some(release.into());
        self
    }

    /// Default session ID for this client. When unset, a UUID v4 is generated
    /// at build time (one session per client/process start).
    pub fn session_id(mut self, session_id: impl Into<String>) -> Self {
        self.session_id = Some(session_id.into());
        self
    }

    /// Override the timestamp source (advanced; used by consistency tests).
    pub fn time_source(mut self, source: TimeSource) -> Self {
        self.time_source = Some(source);
        self
    }

    /// Override the UUID source (advanced; used by consistency tests).
    pub fn id_source(mut self, source: IdSource) -> Self {
        self.id_source = Some(source);
        self
    }

    /// Validate the configuration and start the background worker.
    /// Must be called inside a Tokio runtime.
    pub fn build(self) -> Result<Client, BuildError> {
        let endpoint = self.endpoint.ok_or(BuildError::MissingEndpoint)?;
        let url = reqwest::Url::parse(&endpoint)
            .map_err(|e| BuildError::InvalidEndpoint(e.to_string()))?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err(BuildError::InvalidEndpoint("scheme must be http(s)".into()));
        }
        let write_key = self.write_key.ok_or(BuildError::MissingWriteKey)?;
        if write_key.is_empty() {
            return Err(BuildError::InvalidWriteKey);
        }
        let environment = self.environment.ok_or(BuildError::MissingEnvironment)?;
        if environment.is_empty() || environment.len() > event::MAX_ENVIRONMENT_BYTES {
            return Err(BuildError::InvalidEnvironment);
        }
        if let Some(release) = &self.release {
            if release.len() > event::MAX_RELEASE_BYTES {
                return Err(BuildError::InvalidRelease);
            }
        }
        if tokio::runtime::Handle::try_current().is_err() {
            return Err(BuildError::NoRuntime);
        }

        let http = reqwest::Client::builder()
            .build()
            .map_err(BuildError::Http)?;
        let time_source: TimeSource = self.time_source.unwrap_or_else(|| Arc::new(Utc::now));
        let id_source: IdSource = self
            .id_source
            .unwrap_or_else(|| Arc::new(|| uuid::Uuid::new_v4().to_string()));
        let session_id = self.session_id.unwrap_or_else(|| id_source());

        let inner = Arc::new(Inner {
            config: Config {
                endpoint,
                write_key,
                environment,
                release: self.release,
                session_id,
            },
            http,
            state: Mutex::new(worker::State::default()),
            wake: Notify::new(),
            changed: Notify::new(),
            time_source,
            id_source,
        });
        worker::spawn(&inner);
        Ok(Client { inner })
    }
}

/// Configuration error returned by [`ClientBuilder::build`].
#[derive(Debug)]
pub enum BuildError {
    MissingEndpoint,
    InvalidEndpoint(String),
    MissingWriteKey,
    InvalidWriteKey,
    MissingEnvironment,
    InvalidEnvironment,
    InvalidRelease,
    NoRuntime,
    Http(reqwest::Error),
}

impl fmt::Display for BuildError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingEndpoint => write!(f, "endpoint is required"),
            Self::InvalidEndpoint(e) => write!(f, "invalid endpoint: {e}"),
            Self::MissingWriteKey => write!(f, "write_key is required"),
            Self::InvalidWriteKey => write!(f, "write_key must not be empty"),
            Self::MissingEnvironment => write!(f, "environment is required"),
            Self::InvalidEnvironment => {
                write!(f, "environment must be 1..=32 UTF-8 bytes")
            }
            Self::InvalidRelease => write!(f, "release must be at most 64 UTF-8 bytes"),
            Self::NoRuntime => write!(f, "build() must be called inside a Tokio runtime"),
            Self::Http(e) => write!(f, "failed to build HTTP client: {e}"),
        }
    }
}

impl std::error::Error for BuildError {}

pub(crate) struct Config {
    pub endpoint: String,
    pub write_key: String,
    pub environment: String,
    pub release: Option<String>,
    pub session_id: String,
}

pub(crate) struct Inner {
    pub config: Config,
    pub http: reqwest::Client,
    pub state: Mutex<worker::State>,
    pub wake: Notify,
    pub changed: Notify,
    pub time_source: TimeSource,
    pub id_source: IdSource,
}

/// Cloneable async logging client with a shared in-memory queue.
///
/// All clones of a client share one queue (cap 200 events including the batch
/// in flight), one background sender and the cumulative counters. Use
/// [`Client::with_user`] / [`Client::with_session`] to obtain read-only
/// [`Logger`] contexts for concurrent users without cross-request mix-ups.
#[derive(Clone)]
pub struct Client {
    inner: Arc<Inner>,
}

impl Client {
    /// Start configuring a client.
    pub fn builder() -> ClientBuilder {
        ClientBuilder::default()
    }

    /// A logger context with the given business user ID.
    pub fn with_user(&self, user_id: impl Into<String>) -> Logger {
        self.logger().with_user(user_id)
    }

    /// A logger context overriding the default session ID.
    pub fn with_session(&self, session_id: impl Into<String>) -> Logger {
        self.logger().with_session(session_id)
    }

    /// A logger context without a user, using the client's default session.
    pub fn logger(&self) -> Logger {
        Logger {
            client: self.clone(),
            user_id: None,
            session_id: None,
        }
    }

    /// Try to drain the queue, waiting up to 5 seconds.
    ///
    /// Returns cumulative counters for this client. On timeout the background
    /// worker keeps running; buffered events may still be delivered later.
    pub async fn flush(&self) -> FlushReport {
        self.flush_with_timeout(DEFAULT_FLUSH_TIMEOUT).await
    }

    /// Like [`Client::flush`] with an explicit maximum wait.
    pub async fn flush_with_timeout(&self, timeout: Duration) -> FlushReport {
        let deadline = tokio::time::Instant::now() + timeout;
        {
            let mut state = self.inner.state.lock().unwrap();
            if state.pending() > 0 {
                state.flush_requested = true;
            }
        }
        self.inner.wake.notify_one();
        loop {
            let notified = self.inner.changed.notified();
            if self.report().pending == 0 {
                break;
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            let _ = tokio::time::timeout(remaining, notified).await;
        }
        self.report()
    }

    /// Current cumulative counters without waiting.
    pub fn report(&self) -> FlushReport {
        let state = self.inner.state.lock().unwrap();
        FlushReport {
            delivered: state.delivered,
            dropped: state.dropped,
            pending: state.pending(),
        }
    }
}

/// Read-only logging context: a client plus fixed user/session identifiers.
/// Cheap to clone; deriving a new context never mutates the original.
#[derive(Clone)]
pub struct Logger {
    client: Client,
    user_id: Option<String>,
    session_id: Option<String>,
}

impl Logger {
    /// Derive a context with the given business user ID.
    pub fn with_user(&self, user_id: impl Into<String>) -> Logger {
        Logger {
            user_id: Some(user_id.into()),
            ..self.clone()
        }
    }

    /// Derive a context without a user (e.g. after sign-out).
    pub fn without_user(&self) -> Logger {
        Logger {
            user_id: None,
            ..self.clone()
        }
    }

    /// Derive a context with an explicit session ID.
    pub fn with_session(&self, session_id: impl Into<String>) -> Logger {
        Logger {
            session_id: Some(session_id.into()),
            ..self.clone()
        }
    }

    pub fn debug(&self, message: impl Into<String>, context: Value) {
        self.record("debug", message.into(), context);
    }

    pub fn info(&self, message: impl Into<String>, context: Value) {
        self.record("info", message.into(), context);
    }

    pub fn warn(&self, message: impl Into<String>, context: Value) {
        self.record("warn", message.into(), context);
    }

    pub fn error(&self, message: impl Into<String>, context: Value) {
        self.record("error", message.into(), context);
    }

    fn record(&self, level: &'static str, message: String, context: Value) {
        let inner = &self.client.inner;
        let timestamp = (inner.time_source)()
            .format("%Y-%m-%dT%H:%M:%S%.3fZ")
            .to_string();
        let event_id = (inner.id_source)();
        let session_id = self
            .session_id
            .clone()
            .unwrap_or_else(|| inner.config.session_id.clone());
        let event = Event::new(
            event_id,
            timestamp,
            level,
            message,
            self.user_id.clone(),
            Some(session_id),
            context,
        );

        {
            let mut state = inner.state.lock().unwrap();
            match event {
                None => state.dropped += 1,
                Some(event) => {
                    if state.pending() >= worker::QUEUE_CAP {
                        state.dropped += 1;
                    } else {
                        if state.queue.is_empty() {
                            state.first_queued = Some(std::time::Instant::now());
                        }
                        state.queue.push_back(event);
                    }
                }
            }
        }
        inner.wake.notify_one();
        inner.changed.notify_waiters();
    }
}

/// Cumulative delivery counters for one client instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FlushReport {
    /// Events the server confirmed, including duplicates (dedup counts as delivered).
    pub delivered: u64,
    /// Events dropped: invalid fields, queue overflow, 4xx rejection or retry exhaustion.
    pub dropped: u64,
    /// Events still buffered or in flight right now.
    pub pending: usize,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn builder() -> ClientBuilder {
        Client::builder()
            .endpoint("http://127.0.0.1:9/v1/logs")
            .write_key("k")
            .environment("test")
    }

    #[tokio::test]
    async fn builder_validates_config() {
        assert!(matches!(
            Client::builder().build(),
            Err(BuildError::MissingEndpoint)
        ));
        assert!(matches!(
            Client::builder()
                .endpoint("ftp://x/v1/logs")
                .write_key("k")
                .environment("t")
                .build(),
            Err(BuildError::InvalidEndpoint(_))
        ));
        assert!(matches!(
            Client::builder()
                .endpoint("http://x/v1/logs")
                .environment("t")
                .build(),
            Err(BuildError::MissingWriteKey)
        ));
        assert!(matches!(
            Client::builder()
                .endpoint("http://x/v1/logs")
                .write_key("k")
                .build(),
            Err(BuildError::MissingEnvironment)
        ));
        assert!(matches!(
            builder().environment("e".repeat(33)).build(),
            Err(BuildError::InvalidEnvironment)
        ));
        assert!(matches!(
            builder().release("r".repeat(65)).build(),
            Err(BuildError::InvalidRelease)
        ));
        assert!(builder().release("r".repeat(64)).build().is_ok());
    }

    #[tokio::test]
    async fn invalid_events_are_dropped_individually() {
        let client = builder().build().unwrap();
        let log = client.with_user("u");
        log.info("", json!({})); // empty message: invalid
        log.info("ok", json!({ "a": { "b": 1 } })); // nested context: invalid
        log.info("fine", json!({}));
        let report = client.report();
        assert_eq!(report.dropped, 2);
        assert_eq!(report.pending, 1);
    }

    #[tokio::test]
    async fn logger_contexts_are_read_only_copies() {
        let client = builder().session_id("s_default").build().unwrap();
        let a = client.with_user("u_1");
        let b = a.with_user("u_2").with_session("s_2");
        a.info("from a", json!({}));
        b.info("from b", json!({}));
        client.logger().info("anon", json!({}));

        let state = client.inner.state.lock().unwrap();
        let events: Vec<&Event> = state.queue.iter().collect();
        assert_eq!(events[0].user_id.as_deref(), Some("u_1"));
        assert_eq!(events[0].session_id.as_deref(), Some("s_default"));
        assert_eq!(events[1].user_id.as_deref(), Some("u_2"));
        assert_eq!(events[1].session_id.as_deref(), Some("s_2"));
        assert!(events[2].user_id.is_none());
        assert_eq!(events[2].session_id.as_deref(), Some("s_default"));
    }

    #[tokio::test]
    async fn queue_overflow_drops_new_events() {
        let client = builder().build().unwrap();
        let log = client.logger();
        for i in 0..(worker::QUEUE_CAP + 30) {
            log.info(format!("m{i}"), json!({}));
        }
        let report = client.report();
        assert_eq!(report.pending, worker::QUEUE_CAP);
        assert_eq!(report.dropped, 30);
        assert_eq!(report.delivered, 0);
    }

    #[tokio::test]
    async fn fixed_sources_produce_exact_timestamps_and_ids() {
        let times = Arc::new(Mutex::new(
            vec![DateTime::parse_from_rfc3339("2026-12-30T10:00:00.000Z")
                .unwrap()
                .with_timezone(&Utc)]
            .into_iter(),
        ));
        let client = builder()
            .time_source(Arc::new(move || times.lock().unwrap().next().unwrap()))
            .id_source(Arc::new(|| "fixed-id".into()))
            .session_id("s_71")
            .build()
            .unwrap();
        client.logger().info("m", json!({}));
        let state = client.inner.state.lock().unwrap();
        let ev = state.queue.front().unwrap();
        assert_eq!(ev.event_id, "fixed-id");
        assert_eq!(ev.timestamp, "2026-12-30T10:00:00.000Z");
    }
}
