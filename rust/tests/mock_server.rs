//! Integration tests against a mock HTTP server (wiremock), covering the
//! shared SDK behaviors: payload consistency with the common sample, retries
//! with stable event IDs, dedup accounting, byte-size batch splitting,
//! queue overflow, sensitive-key filtering and flush timeout.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use loglog_sdk::{Client, ClientBuilder};
use serde_json::{json, Value};
use wiremock::matchers::{body_partial_json, header, method, path};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

/// Responds 200 with `accepted` equal to the number of events in the request.
struct AcceptAll;

impl Respond for AcceptAll {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let body: Value = serde_json::from_slice(&request.body).unwrap();
        let n = body["events"].as_array().unwrap().len();
        ResponseTemplate::new(200).set_body_json(json!({ "accepted": n, "duplicates": 0 }))
    }
}

fn builder(server: &MockServer) -> ClientBuilder {
    Client::builder()
        .endpoint(format!("{}/v1/logs", server.uri()))
        .write_key("test-write-key")
        .environment("production")
        .release("1.0.0")
}

async fn mount_accept(server: &MockServer) {
    Mock::given(method("POST"))
        .and(path("/v1/logs"))
        .and(header("authorization", "Bearer test-write-key"))
        .and(header("content-type", "application/json"))
        .respond_with(AcceptAll)
        .mount(server)
        .await;
}

fn bodies(requests: &[Request]) -> Vec<Value> {
    requests
        .iter()
        .map(|r| serde_json::from_slice(&r.body).unwrap())
        .collect()
}

fn event_ids(body: &Value) -> Vec<String> {
    body["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["event_id"].as_str().unwrap().to_string())
        .collect()
}

#[tokio::test]
async fn payload_matches_shared_sample_with_fixed_clock_and_ids() {
    let server = MockServer::start().await;
    mount_accept(&server).await;

    let timestamps = Arc::new(Mutex::new(
        ["2026-12-30T10:00:00.000Z", "2026-12-30T10:00:03.021Z"]
            .into_iter()
            .map(|s| DateTime::parse_from_rfc3339(s).unwrap().with_timezone(&Utc))
            .collect::<Vec<_>>()
            .into_iter(),
    ));
    let ids = Arc::new(Mutex::new(
        [
            "3477d89e-2877-4f23-ac52-d8b1dca62bc4",
            "9f2ad8aa-8584-47fd-97cd-a215db429e02",
        ]
        .into_iter()
        .collect::<Vec<_>>()
        .into_iter(),
    ));
    let client = builder(&server)
        .session_id("s_71")
        .time_source(Arc::new(move || timestamps.lock().unwrap().next().unwrap()))
        .id_source(Arc::new(move || {
            ids.lock().unwrap().next().unwrap().to_string()
        }))
        .build()
        .unwrap();

    let log = client.with_user("u_42").with_session("s_71");
    log.info("开始保存草稿", json!({ "action": "draft.save" }));
    log.error(
        "保存草稿超时",
        json!({ "action": "draft.save", "elapsed_ms": 3021, "retryable": true }),
    );
    let report = client.flush().await;

    assert_eq!(report.delivered, 2);
    assert_eq!(report.dropped, 0);
    assert_eq!(report.pending, 0);

    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    let sent: Value = serde_json::from_slice(&requests[0].body).unwrap();
    let sample: Value = serde_json::from_str(include_str!("../../examples/batch.json")).unwrap();
    assert_eq!(
        sent, sample,
        "JSON must equal the shared sample (key order ignored)"
    );
}

#[tokio::test]
async fn duplicates_count_as_delivered() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({ "accepted": 0, "duplicates": 2 })),
        )
        .mount(&server)
        .await;
    let client = builder(&server).build().unwrap();
    let log = client.logger();
    log.info("a", json!({}));
    log.info("b", json!({}));
    let report = client.flush().await;
    assert_eq!(report.delivered, 2);
    assert_eq!(report.dropped, 0);
}

#[tokio::test]
async fn retry_429_respects_retry_after_and_reuses_event_ids() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(429).insert_header("retry-after", "1"))
        .up_to_n_times(1)
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .respond_with(AcceptAll)
        .expect(1)
        .mount(&server)
        .await;

    let client = builder(&server).build().unwrap();
    client.logger().info("retry me", json!({}));
    let start = Instant::now();
    let report = client.flush_with_timeout(Duration::from_secs(10)).await;
    let elapsed = start.elapsed();

    assert_eq!(report.delivered, 1);
    assert_eq!(report.dropped, 0);
    assert!(
        elapsed >= Duration::from_secs(1),
        "must wait for Retry-After"
    );
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 2);
    let first: Value = serde_json::from_slice(&requests[0].body).unwrap();
    let second: Value = serde_json::from_slice(&requests[1].body).unwrap();
    assert_eq!(
        first, second,
        "retry must reuse the original event IDs and payload"
    );
}

#[tokio::test]
async fn retry_5xx_exhausts_after_two_retries_then_drops() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(500))
        .expect(3)
        .mount(&server)
        .await;

    let client = builder(&server).build().unwrap();
    let log = client.logger();
    log.info("a", json!({}));
    log.info("b", json!({}));
    let report = client.flush_with_timeout(Duration::from_secs(15)).await;

    assert_eq!(report.delivered, 0);
    assert_eq!(report.dropped, 2);
    assert_eq!(report.pending, 0);
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 3);
    let ids: Vec<Vec<String>> = bodies(&requests).iter().map(event_ids).collect();
    assert_eq!(ids[0], ids[1]);
    assert_eq!(ids[1], ids[2]);
}

#[tokio::test]
async fn other_4xx_drops_batch_without_retry() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(400).set_body_json(json!({ "error": "bad batch" })))
        .expect(1)
        .mount(&server)
        .await;

    let client = builder(&server).build().unwrap();
    client.logger().info("a", json!({}));
    let report = client.flush().await;
    assert_eq!(report.delivered, 0);
    assert_eq!(report.dropped, 1);
    assert_eq!(report.pending, 0);
}

#[tokio::test]
async fn unauthorized_401_drops_batch() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(401))
        .expect(1)
        .mount(&server)
        .await;
    let client = builder(&server).build().unwrap();
    client.logger().info("a", json!({}));
    let report = client.flush().await;
    assert_eq!(report.dropped, 1);
    assert_eq!(report.delivered, 0);
}

#[tokio::test]
async fn multibyte_events_split_into_batches_within_64kib() {
    let server = MockServer::start().await;
    mount_accept(&server).await;

    let client = builder(&server).build().unwrap();
    let log = client.logger();
    // 30 events of ~4 KB each (message limit is 4 KiB): must split by
    // serialized byte size, not count.
    for i in 0..30 {
        log.info(format!("{}{i}", "错".repeat(1364)), json!({}));
    }
    let report = client.flush_with_timeout(Duration::from_secs(10)).await;

    assert_eq!(report.delivered, 30);
    assert_eq!(report.dropped, 0);
    assert_eq!(report.pending, 0);

    let requests = server.received_requests().await.unwrap();
    assert!(requests.len() >= 2, "expected multiple size-split batches");
    let mut total = 0;
    for request in &requests {
        assert!(request.body.len() <= 64 * 1024, "body exceeds 64 KiB");
        let body: Value = serde_json::from_slice(&request.body).unwrap();
        let events = body["events"].as_array().unwrap();
        assert!(!events.is_empty() && events.len() <= 20);
        total += events.len();
    }
    assert_eq!(total, 30);
}

#[tokio::test]
async fn queue_overflow_counts_in_flight_and_drops_new_events() {
    let server = MockServer::start().await;
    // Hang long enough that the first batch stays in flight during the test.
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(200).set_delay(Duration::from_secs(60)))
        .mount(&server)
        .await;

    let client = builder(&server).build().unwrap();
    let log = client.logger();
    for i in 0..250 {
        log.info(format!("m{i}"), json!({}));
    }
    // Short flush: lets the worker pick up one in-flight batch, then times out.
    let report = client.flush_with_timeout(Duration::from_millis(100)).await;
    assert_eq!(
        report.dropped, 50,
        "250 recorded, cap 200 including in flight"
    );
    assert_eq!(report.pending, 200);
    assert_eq!(report.delivered, 0);
}

#[tokio::test]
async fn flush_timeout_returns_early_and_background_finishes() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_delay(Duration::from_secs(1))
                .set_body_json(json!({ "accepted": 1, "duplicates": 0 })),
        )
        .mount(&server)
        .await;

    let client = builder(&server).build().unwrap();
    client.logger().info("slow", json!({}));
    let early = client.flush_with_timeout(Duration::from_millis(50)).await;
    assert_eq!(early.pending, 1);
    assert_eq!(early.delivered, 0);

    let late = client.flush_with_timeout(Duration::from_secs(10)).await;
    assert_eq!(late.delivered, 1);
    assert_eq!(late.pending, 0);
}

#[tokio::test]
async fn user_and_session_are_copied_at_record_time() {
    let server = MockServer::start().await;
    mount_accept(&server).await;

    let client = builder(&server).session_id("s_default").build().unwrap();
    let alice = client.with_user("u_alice").with_session("s_a");
    let bob = client.with_user("u_bob").with_session("s_b");

    alice.info("alice act", json!({}));
    // Deriving a new context must not mutate the old one or queued events.
    let alice_signed_out = alice.without_user();
    bob.info("bob act", json!({}));
    alice.info("alice again", json!({}));
    alice_signed_out.info("anonymous", json!({}));

    let report = client.flush().await;
    assert_eq!(report.delivered, 4);

    let requests = server.received_requests().await.unwrap();
    let events: Vec<Value> = bodies(&requests)
        .into_iter()
        .flat_map(|b| b["events"].as_array().unwrap().clone())
        .collect();
    assert_eq!(events[0]["user_id"], json!("u_alice"));
    assert_eq!(events[0]["session_id"], json!("s_a"));
    assert_eq!(events[1]["user_id"], json!("u_bob"));
    assert_eq!(events[1]["session_id"], json!("s_b"));
    assert_eq!(events[2]["user_id"], json!("u_alice"));
    assert!(events[3].get("user_id").is_none());
    // without_user() clears only the user; the derived session is kept.
    assert_eq!(events[3]["session_id"], json!("s_a"));
}

#[tokio::test]
async fn sensitive_context_keys_are_filtered_before_send() {
    let server = MockServer::start().await;
    mount_accept(&server).await;

    let client = builder(&server).build().unwrap();
    client.logger().info(
        "login failed",
        json!({
            "password": "hunter2",
            "Authorization": "Bearer secret",
            "cookie": "sid=abc",
            "refresh_token": "xyz",
            "action": "auth.login",
            "retryable": true
        }),
    );
    let report = client.flush().await;
    assert_eq!(report.delivered, 1);

    let requests = server.received_requests().await.unwrap();
    let body: Value = serde_json::from_slice(&requests[0].body).unwrap();
    let context = &body["events"][0]["context"];
    assert_eq!(
        context,
        &json!({ "action": "auth.login", "retryable": true })
    );
}

#[tokio::test]
async fn invalid_events_do_not_fail_the_batch() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(body_partial_json(
            json!({ "events": [{ "message": "valid" }] }),
        ))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({ "accepted": 1, "duplicates": 0 })),
        )
        .expect(1)
        .mount(&server)
        .await;

    let client = builder(&server).build().unwrap();
    let log = client.logger();
    log.info("", json!({})); // invalid: empty message
    log.info("valid", json!({}));
    let report = client.flush().await;
    assert_eq!(report.delivered, 1);
    assert_eq!(report.dropped, 1);
    assert_eq!(report.pending, 0);
}

#[tokio::test]
async fn timer_flushes_small_batches_without_explicit_flush() {
    let server = MockServer::start().await;
    mount_accept(&server).await;

    let client = builder(&server).build().unwrap();
    client.logger().info("tick", json!({}));
    // No flush call: the 2-second timer must deliver the single event.
    tokio::time::sleep(Duration::from_millis(2600)).await;
    let report = client.report();
    assert_eq!(report.delivered, 1);
    assert_eq!(report.pending, 0);
}
