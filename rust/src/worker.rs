//! Background delivery worker: batching, size splitting, retries and counters.

use std::collections::VecDeque;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use rand::Rng;
use serde::Deserialize;

use crate::event::Event;
use crate::Inner;

pub(crate) const QUEUE_CAP: usize = 200;
pub(crate) const MAX_BATCH_EVENTS: usize = 20;
pub(crate) const MAX_BODY_BYTES: usize = 64 * 1024;
pub(crate) const BATCH_INTERVAL: Duration = Duration::from_secs(2);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(3);
/// Base waits before retry 1 and retry 2 (3 attempts total); random jitter is
/// added on top, and 429 waits at least Retry-After.
const RETRY_BASE: [Duration; 2] = [Duration::from_secs(1), Duration::from_secs(2)];

#[derive(Debug, Default)]
pub(crate) struct State {
    pub queue: VecDeque<Event>,
    pub in_flight: usize,
    pub first_queued: Option<Instant>,
    pub flush_requested: bool,
    pub delivered: u64,
    pub dropped: u64,
}

impl State {
    pub(crate) fn pending(&self) -> usize {
        self.queue.len() + self.in_flight
    }
}

/// Spawn the background worker. It keeps only a weak reference to the client
/// and exits shortly after the last `Client`/`Logger` handle is dropped.
pub(crate) fn spawn(inner: &Arc<Inner>) {
    let weak: Weak<Inner> = Arc::downgrade(inner);
    tokio::spawn(async move {
        loop {
            let Some(inner) = weak.upgrade() else { return };

            let batch = {
                let mut state = inner.state.lock().unwrap();
                if state.flush_requested && state.pending() == 0 {
                    state.flush_requested = false;
                }
                let ready = !state.queue.is_empty()
                    && (state.flush_requested
                        || state.queue.len() >= MAX_BATCH_EVENTS
                        || state
                            .first_queued
                            .is_some_and(|t| t.elapsed() >= BATCH_INTERVAL));
                if ready {
                    Some(take_batch(&mut state, &inner.config))
                } else {
                    None
                }
            };

            if let Some((count, body)) = batch {
                let outcome = deliver(&inner, &body, count).await;
                {
                    let mut state = inner.state.lock().unwrap();
                    state.in_flight -= count;
                    match outcome {
                        Outcome::Delivered(n) => state.delivered += n,
                        Outcome::Dropped => state.dropped += count as u64,
                    }
                    if state.flush_requested && state.pending() == 0 {
                        state.flush_requested = false;
                    }
                }
                inner.changed.notify_waiters();
                continue;
            }

            // Nothing to send right now: wait for a wake-up or the batch timer.
            // When idle, poll at a bounded interval so the worker can notice
            // that the client was dropped and exit.
            let wait = {
                let state = inner.state.lock().unwrap();
                match state.first_queued {
                    None => BATCH_INTERVAL,
                    Some(t) => BATCH_INTERVAL.saturating_sub(t.elapsed()),
                }
            };
            let notified = inner.wake.notified();
            tokio::select! {
                _ = notified => {}
                _ = tokio::time::sleep(wait.max(Duration::from_millis(1))) => {}
            }
        }
    });
}

/// Pop up to 20 events whose combined JSON body stays within 64 KiB.
/// Events are moved to "in flight" so the queue cap includes them.
fn take_batch(state: &mut State, config: &crate::Config) -> (usize, String) {
    let mut prefix = format!(
        "{{\"environment\":{}",
        serde_json::to_string(&config.environment).unwrap()
    );
    if let Some(release) = &config.release {
        prefix.push_str(&format!(
            ",\"release\":{}",
            serde_json::to_string(release).unwrap()
        ));
    }
    prefix.push_str(",\"events\":[");
    let overhead = prefix.len() + 2; // closing "]}

    let mut parts: Vec<String> = Vec::new();
    let mut total = overhead;
    while parts.len() < MAX_BATCH_EVENTS {
        let Some(event) = state.queue.front() else {
            break;
        };
        let encoded = serde_json::to_string(event).unwrap();
        let added = encoded.len() + usize::from(!parts.is_empty()); // comma
        if !parts.is_empty() && total + added > MAX_BODY_BYTES {
            break;
        }
        parts.push(encoded);
        total += added;
        state.queue.pop_front();
    }
    let count = parts.len();
    state.in_flight += count;
    if state.queue.is_empty() {
        state.first_queued = None;
    }
    (count, format!("{prefix}{}]}}", parts.join(",")))
}

enum Outcome {
    Delivered(u64),
    Dropped,
}

#[derive(Deserialize)]
struct AcceptedBody {
    #[serde(default)]
    accepted: u64,
    #[serde(default)]
    duplicates: u64,
}

/// Send one batch. Network errors, timeouts, 429 and 5xx are retried up to
/// two more times with the same event IDs (3 attempts total); other 4xx
/// responses drop the batch.
async fn deliver(inner: &Inner, body: &str, count: usize) -> Outcome {
    // Each remaining base wait grants one more retry after a retriable failure.
    let mut retry_waits = RETRY_BASE.into_iter();
    let mut next_wait: Option<Duration> = None;
    loop {
        if let Some(wait) = next_wait.take() {
            tokio::time::sleep(wait).await;
        }
        let response = inner
            .http
            .post(&inner.config.endpoint)
            .bearer_auth(&inner.config.write_key)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body.to_owned())
            .timeout(REQUEST_TIMEOUT)
            .send()
            .await;

        let retry_after = match response {
            Ok(resp) => {
                let status = resp.status();
                if status == reqwest::StatusCode::OK {
                    let accepted = resp
                        .json::<AcceptedBody>()
                        .await
                        .map(|b| b.accepted + b.duplicates)
                        .unwrap_or(count as u64);
                    return Outcome::Delivered(accepted);
                }
                if status == reqwest::StatusCode::TOO_MANY_REQUESTS {
                    resp.headers()
                        .get(reqwest::header::RETRY_AFTER)
                        .and_then(|v| v.to_str().ok())
                        .and_then(|v| v.parse::<u64>().ok())
                        .map(Duration::from_secs)
                } else if status.is_server_error() {
                    None
                } else {
                    // Other 4xx: the batch is invalid or unauthorized; drop it.
                    return Outcome::Dropped;
                }
            }
            Err(_) => None, // network error or timeout
        };

        // Retriable failure: retry with the same body (event IDs unchanged)
        // if a retry budget remains, otherwise drop the batch.
        match retry_waits.next() {
            Some(base) => {
                let jitter = Duration::from_millis(rand::rng().random_range(0..=250));
                let mut wait = base + jitter;
                if let Some(retry_after) = retry_after {
                    wait = wait.max(retry_after);
                }
                next_wait = Some(wait);
            }
            None => return Outcome::Dropped,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::Event;
    use crate::Config;
    use serde_json::{json, Value};

    fn config() -> Config {
        Config {
            endpoint: "http://127.0.0.1:1/v1/logs".into(),
            write_key: "k".into(),
            environment: "production".into(),
            release: Some("1.0.0".into()),
            session_id: "s".into(),
        }
    }

    fn push(state: &mut State, n: usize, message: &str) {
        for i in 0..n {
            state.queue.push_back(
                Event::new(
                    format!("id{i}"),
                    "2026-12-30T10:00:00.000Z".into(),
                    "info",
                    message.into(),
                    None,
                    None,
                    Value::Null,
                )
                .unwrap(),
            );
        }
    }

    #[test]
    fn batch_caps_at_20_events() {
        let mut state = State::default();
        push(&mut state, 25, "m");
        let (count, body) = take_batch(&mut state, &config());
        assert_eq!(count, 20);
        assert_eq!(state.queue.len(), 5);
        assert_eq!(state.in_flight, 20);
        let v: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["events"].as_array().unwrap().len(), 20);
        assert_eq!(v["environment"], json!("production"));
        assert_eq!(v["release"], json!("1.0.0"));
    }

    #[test]
    fn batch_splits_on_byte_size_with_multibyte_messages() {
        let mut state = State::default();
        // ~4095 bytes per event (message limit is 4 KiB): only a handful fit into 64 KiB.
        push(&mut state, 20, &"错".repeat(1365));
        let (count, body) = take_batch(&mut state, &config());
        assert!(count < 20);
        assert!(count >= 1);
        assert!(body.len() <= MAX_BODY_BYTES);
        assert_eq!(state.queue.len() + count, 20);
        let v: Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["events"].as_array().unwrap().len(), count);
    }

    #[test]
    fn batch_without_release_omits_field() {
        let mut cfg = config();
        cfg.release = None;
        let mut state = State::default();
        push(&mut state, 1, "m");
        let (_, body) = take_batch(&mut state, &cfg);
        let v: Value = serde_json::from_str(&body).unwrap();
        assert!(v.as_object().unwrap().get("release").is_none());
    }

    #[test]
    fn pending_counts_queue_and_in_flight() {
        let mut state = State::default();
        push(&mut state, 25, "m");
        take_batch(&mut state, &config());
        assert_eq!(state.pending(), 25);
    }
}
