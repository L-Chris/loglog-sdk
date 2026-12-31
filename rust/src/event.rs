//! Event construction, sensitive-key filtering and field validation
//! for the loglog reporting protocol v1.

use serde::Serialize;
use serde_json::{Map, Value};

pub(crate) const MAX_MESSAGE_BYTES: usize = 4 * 1024;
pub(crate) const MAX_ID_BYTES: usize = 128;
pub(crate) const MAX_CONTEXT_KEYS: usize = 32;
pub(crate) const MAX_CONTEXT_BYTES: usize = 8 * 1024;
pub(crate) const MAX_ENVIRONMENT_BYTES: usize = 32;
pub(crate) const MAX_RELEASE_BYTES: usize = 64;

/// Key substrings that are always stripped from context objects.
const SENSITIVE_KEY_PARTS: [&str; 4] = ["password", "authorization", "cookie", "token"];

/// One validated log event, serialized exactly as protocol v1 expects.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct Event {
    pub event_id: String,
    pub timestamp: String,
    pub level: &'static str,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context: Option<Map<String, Value>>,
}

impl Event {
    /// Build an event, returning `None` when any field violates the protocol.
    /// Invalid events are dropped individually and never fail a whole batch.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        event_id: String,
        timestamp: String,
        level: &'static str,
        message: String,
        user_id: Option<String>,
        session_id: Option<String>,
        context: Value,
    ) -> Option<Self> {
        if message.is_empty() || message.len() > MAX_MESSAGE_BYTES {
            return None;
        }
        let user_id = normalize_id(user_id)?;
        let session_id = normalize_id(session_id)?;
        let context = sanitize_context(context)?;
        Some(Self {
            event_id,
            timestamp,
            level,
            message,
            user_id,
            session_id,
            context,
        })
    }
}

/// Optional business identifiers: empty strings are omitted, oversized ones
/// invalidate the event.
fn normalize_id(id: Option<String>) -> Option<Option<String>> {
    match id {
        None => Some(None),
        Some(s) if s.is_empty() => Some(None),
        Some(s) if s.len() <= MAX_ID_BYTES => Some(Some(s)),
        Some(_) => None,
    }
}

/// Returns `true` for keys that commonly carry secrets. Matching is
/// case-insensitive substring, so `api_token` or `Set-Cookie` are filtered too.
pub(crate) fn is_sensitive_key(key: &str) -> bool {
    let lower = key.to_lowercase();
    SENSITIVE_KEY_PARTS.iter().any(|part| lower.contains(part))
}

/// Filter sensitive keys, then validate the remaining context object.
/// `Value::Null` means "no context". Non-object values, nested values,
/// too many keys or an oversized serialization invalidate the event.
pub(crate) fn sanitize_context(value: Value) -> Option<Option<Map<String, Value>>> {
    let map = match value {
        Value::Null => return Some(None),
        Value::Object(map) => map,
        _ => return None,
    };
    let filtered: Map<String, Value> = map
        .into_iter()
        .filter(|(key, _)| !is_sensitive_key(key))
        .collect();
    if filtered.is_empty() {
        return Some(None);
    }
    if filtered.len() > MAX_CONTEXT_KEYS {
        return None;
    }
    if filtered
        .values()
        .any(|v| !matches!(v, Value::String(_) | Value::Number(_) | Value::Bool(_)))
    {
        return None;
    }
    let encoded = serde_json::to_vec(&filtered).ok()?;
    if encoded.len() > MAX_CONTEXT_BYTES {
        return None;
    }
    Some(Some(filtered))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn event(message: &str, context: Value) -> Option<Event> {
        Event::new(
            "id".into(),
            "2026-12-30T10:00:00.000Z".into(),
            "info",
            message.into(),
            Some("u_1".into()),
            Some("s_1".into()),
            context,
        )
    }

    #[test]
    fn empty_message_is_invalid() {
        assert!(event("", json!({})).is_none());
    }

    #[test]
    fn message_limit_counts_utf8_bytes() {
        // 1366 CJK chars = 4098 bytes > 4 KiB.
        let too_long = "错".repeat(1366);
        assert!(event(&too_long, json!({})).is_none());
        let fits = "错".repeat(1365); // 4095 bytes
        assert!(event(&fits, json!({})).is_some());
    }

    #[test]
    fn oversized_user_or_session_id_is_invalid() {
        let long_id = "u".repeat(129);
        assert!(Event::new(
            "id".into(),
            "t".into(),
            "info",
            "m".into(),
            Some(long_id.clone()),
            None,
            Value::Null
        )
        .is_none());
        assert!(Event::new(
            "id".into(),
            "t".into(),
            "info",
            "m".into(),
            None,
            Some(long_id),
            Value::Null
        )
        .is_none());
    }

    #[test]
    fn empty_ids_are_omitted() {
        let ev = Event::new(
            "id".into(),
            "t".into(),
            "info",
            "m".into(),
            Some(String::new()),
            Some(String::new()),
            Value::Null,
        )
        .unwrap();
        assert!(ev.user_id.is_none());
        assert!(ev.session_id.is_none());
    }

    #[test]
    fn sensitive_keys_are_filtered_case_insensitive() {
        let ev = event(
            "m",
            json!({
                "password": "x",
                "Authorization": "y",
                "set_cookie": "z",
                "api_token": "t",
                "action": "draft.save",
                "elapsed_ms": 3021,
                "retryable": true
            }),
        )
        .unwrap();
        let ctx = ev.context.unwrap();
        assert_eq!(ctx.len(), 3);
        assert_eq!(ctx["action"], json!("draft.save"));
        assert_eq!(ctx["elapsed_ms"], json!(3021));
        assert_eq!(ctx["retryable"], json!(true));
    }

    #[test]
    fn context_with_only_sensitive_keys_is_omitted() {
        let ev = event("m", json!({ "token": "x" })).unwrap();
        assert!(ev.context.is_none());
    }

    #[test]
    fn null_context_is_omitted() {
        let ev = event("m", Value::Null).unwrap();
        assert!(ev.context.is_none());
    }

    #[test]
    fn non_object_context_is_invalid() {
        assert!(event("m", json!("text")).is_none());
        assert!(event("m", json!([1, 2])).is_none());
        assert!(event("m", json!(42)).is_none());
    }

    #[test]
    fn nested_context_values_are_invalid() {
        assert!(event("m", json!({ "a": { "b": 1 } })).is_none());
        assert!(event("m", json!({ "a": [1] })).is_none());
        assert!(event("m", json!({ "a": null })).is_none());
    }

    #[test]
    fn too_many_context_keys_is_invalid() {
        let map: Map<String, Value> = (0..33).map(|i| (format!("k{i}"), json!(i))).collect();
        assert!(event("m", Value::Object(map)).is_none());
        let map: Map<String, Value> = (0..32).map(|i| (format!("k{i}"), json!(i))).collect();
        assert!(event("m", Value::Object(map)).is_some());
    }

    #[test]
    fn oversized_context_is_invalid() {
        // One string value of 8200 bytes pushes serialization past 8 KiB.
        let big = "x".repeat(8200);
        assert!(event("m", json!({ "a": big })).is_none());
    }

    #[test]
    fn serialization_omits_absent_optional_fields() {
        let ev = Event::new(
            "id".into(),
            "t".into(),
            "warn",
            "m".into(),
            None,
            Some("s".into()),
            Value::Null,
        )
        .unwrap();
        let v: Value = serde_json::to_value(&ev).unwrap();
        let obj = v.as_object().unwrap();
        assert!(!obj.contains_key("user_id"));
        assert!(!obj.contains_key("context"));
        assert_eq!(obj["session_id"], json!("s"));
        assert_eq!(obj["level"], json!("warn"));
    }
}
