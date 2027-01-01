//! A bounded receipt for the end of one HTTP stream. Retain only categories,
//! never provider text, tool names, arguments, response IDs or signatures.
use serde::Serialize;
use serde_json::Value;

use super::Decoder;

#[derive(Clone, Copy, Debug, Serialize)]
pub struct TerminalReceipt {
    event: &'static str,
    status: &'static str,
    error: &'static str,
    result: &'static str,
    calls: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    item_status: Option<&'static str>,
}

fn status(value: Option<&Value>) -> &'static str {
    const KNOWN: &[&str] = &[
        "completed",
        "incomplete",
        "in_progress",
        "failed",
        "cancelled",
        "canceled",
        "queued",
        "requires_action",
        "tool_use",
        "tool_calls",
        "function_call",
        "pending",
        "success",
        "error",
        "stopped",
        "done",
        "refused",
        "interrupted",
    ];
    match value {
        None => "absent",
        Some(Value::Null) => "null",
        Some(Value::String(s)) if s.is_empty() => "empty",
        Some(Value::String(s)) => KNOWN.iter().copied().find(|v| *v == s).unwrap_or("other"),
        Some(_) => "invalid",
    }
}

// Some encoders serialize optional fields as null. Only an explicit
// completion can make an empty placeholder harmless. Never drop an
// unrecognized field or a real error, even on response.completed.
pub(super) fn error_shape(error: Option<&Value>) -> &'static str {
    match error {
        None => "absent",
        Some(Value::Null) => "null",
        Some(Value::Object(map))
            if map.iter().all(|(k, v)| {
                matches!(k.as_str(), "code" | "message" | "type" | "param") && v.is_null()
            }) =>
        {
            "empty"
        },
        Some(Value::Object(map)) if map.get("message").is_some_and(Value::is_string) => "message",
        Some(Value::Object(map)) if map.get("code").is_some_and(Value::is_string) => "code",
        Some(Value::Object(_)) => "other",
        Some(_) => "invalid",
    }
}

impl Decoder {
    /// Omit routine text completions. The actual tool adapter and client
    /// delivery are later phases and have separate counters.
    pub fn terminal_receipt(&self) -> Option<TerminalReceipt> {
        self.receipt.as_deref().copied()
    }

    pub(super) fn settle(&mut self, value: &Value, result: &'static str) {
        let event = match value["type"].as_str() {
            Some("response.completed") => "completed",
            Some("response.incomplete") => "incomplete",
            Some("response.failed") => "failed",
            Some("response.cancelled") => "cancelled",
            Some("error") => "error",
            _ => return,
        };
        let response = if event == "error" { value } else { &value["response"] };
        let status_label = status(response.get("status"));
        let error = error_shape(
            response
                .get("error")
                .or_else(|| (event == "error").then_some(value)),
        );
        let mut item_status = None;
        let mut count = 0;
        for item in response["output"].as_array().into_iter().flatten() {
            if item["type"] == "function_call" {
                count += 1;
                let next = status(item.get("status"));
                item_status = Some(match item_status {
                    Some(prev) if prev != next => "mixed",
                    _ => next,
                });
            }
        }
        let calls = self.call_ids.len().max(count);
        if result == "text"
            && calls == 0
            && matches!(error, "absent" | "null")
            && matches!(status_label, "absent" | "completed")
        {
            return;
        }
        self.receipt = Some(Box::new(TerminalReceipt {
            event,
            status: status_label,
            error,
            result,
            calls,
            item_status,
        }));
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::wire::Event;

    fn receipt(kind: &str, status: Value, error: Value, item_status: Value) -> (Value, Vec<Event>) {
        let item = json!({"type":"function_call","id":"id-private","call_id":"call-private",
            "name":"name-private","arguments":"{\"path\":\"value-private\"}","status":item_status});
        let end = json!({"type":kind,"response":{"status":status,"error":error,"output":[item],
            "usage":{"input_tokens":53,"output_tokens":30,"kiro:credits":{"value":0.17}}}});
        let mut decoder = Decoder::default();
        let stream = format!("data: {end}\n\ndata: {end}\n\n");
        let mut events = decoder.push(stream.as_bytes()).expect("terminal event");
        events.extend(decoder.finish().expect("complete stream"));
        let record = json!(decoder.terminal_receipt());
        assert!(!record.to_string().contains("private"));
        assert_eq!(record["calls"], 1);
        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(e, Event::Metering(_)))
                .count(),
            1
        );
        (record, events)
    }

    #[test]
    fn optional_null_fields_require_a_positive_complete_event_and_a_valid_call() {
        for (status, error) in [
            (Value::Null, Value::Null),
            (json!("completed"), json!({})),
            (json!("completed"), json!({"message":null,"code":null})),
        ] {
            let (record, events) = receipt("response.completed", status, error, Value::Null);
            assert_eq!(record["result"], "tools");
            assert_eq!(record["item_status"], "null");
            assert_eq!(
                events
                    .iter()
                    .filter(|e| matches!(e, Event::ToolUse(t) if t.stop))
                    .count(),
                1
            );
        }
    }

    #[test]
    fn contradictory_or_negative_receipts_never_commit_pending_tools() {
        for (kind, status, error, item, result) in [
            (
                "response.completed",
                json!("in_progress"),
                Value::Null,
                json!("completed"),
                "conflict",
            ),
            (
                "response.completed",
                json!("private-status"),
                Value::Null,
                json!("private-item"),
                "conflict",
            ),
            ("response.completed", json!(true), Value::Null, Value::Null, "conflict"),
            ("response.completed", Value::Null, json!({}), Value::Null, "conflict"),
            (
                "response.completed",
                json!("completed"),
                json!({"code":"private"}),
                Value::Null,
                "upstream_error",
            ),
            (
                "response.completed",
                json!("completed"),
                json!({"unknown":null}),
                Value::Null,
                "upstream_error",
            ),
            ("response.completed", json!("failed"), json!({}), Value::Null, "upstream_error"),
            (
                "response.completed",
                json!("completed"),
                Value::Null,
                json!("incomplete"),
                "withheld",
            ),
            ("response.failed", json!("completed"), json!({}), Value::Null, "upstream_error"),
            ("response.cancelled", Value::Null, Value::Null, Value::Null, "upstream_error"),
            ("response.incomplete", Value::Null, Value::Null, json!("completed"), "incomplete"),
        ] {
            let (record, events) = receipt(kind, status, error, item);
            assert_eq!(record["result"], result);
            assert!(!events.iter().any(|e| matches!(e, Event::ToolUse(_))));
        }
    }

    #[test]
    fn requires_action_hands_off_a_parallel_group_once_in_output_order() {
        let mut items = vec![json!({"type":"reasoning","id":"r0"})];
        let mut input = Vec::new();
        for n in 1..=8 {
            items.push(json!({"type":"function_call","id":format!("item-{n}"),
                "call_id":format!("call-{n}"),"name":"read_file","status":"completed",
                "arguments":json!({"path":format!("private-{n}")}).to_string()}));
        }
        for (n, item) in items.iter().enumerate().skip(1).rev() {
            input.extend([
                json!({"type":"response.output_item.added","output_index":n,
                    "item":{"type":"function_call","id":item["id"],"call_id":item["call_id"],
                        "name":item["name"],"status":"in_progress"}}),
                json!({"type":"response.function_call_arguments.delta","item_id":item["id"],"delta":"{"}),
                json!({"type":"response.function_call_arguments.done","item_id":item["id"],"arguments":item["arguments"]}),
                json!({"type":"response.output_item.done","output_index":n,"item":item}),
            ]);
        }
        let mut decoder = Decoder::default();
        for value in input {
            let pending = decoder
                .push(format!("data: {value}\n\n").as_bytes())
                .expect("part");
            assert!(pending
                .iter()
                .all(|e| matches!(e, Event::PendingTool { .. })));
        }
        let end = json!({"type":"response.completed","response":{"status":"requires_action",
            "error":null,"output":items,"usage":{"input_tokens":123,"output_tokens":321,
                "kiro:credits":{"value":0.17}}}});
        let mut events = decoder
            .push(format!("data: {end}\n\ndata: {end}\n\n").as_bytes())
            .expect("end");
        events.extend(decoder.finish().expect("clean finish"));
        let receipt = json!(decoder.terminal_receipt());
        assert_eq!(
            receipt,
            json!({"event":"completed","result":"tools","status":"requires_action",
            "calls":8,"item_status":"completed","error":"null"})
        );
        let ids = events
            .iter()
            .filter_map(|e| match e {
                Event::ToolUse(t) if t.stop => Some(t.tool_use_id.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(ids, (1..=8).map(|i| format!("call-{i}")).collect::<Vec<_>>());
        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(e, Event::ToolUse(_)))
                .count(),
            16
        );
        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(e, Event::Metering(_)))
                .count(),
            1
        );
        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(e, Event::Metadata(m)
            if m.stop_reason.as_deref() == Some("TOOL_USE") && m.token_usage.as_ref()
                .is_some_and(|u| u.output_tokens == 321)))
                .count(),
            1
        );
    }

    #[test]
    fn requires_action_must_not_publish_a_partial_or_unconfirmed_group() {
        let a = json!({"type":"function_call","id":"a","call_id":"ca","status":"completed",
            "name":"example","arguments":"{}"});
        let b = json!({"type":"function_call","id":"b","call_id":"cb","status":"completed",
            "name":"example","arguments":"{"});
        let mut no_id = a.clone();
        no_id.as_object_mut().expect("item").remove("call_id");
        for output in [
            json!([]),
            json!([a, a]),
            json!([a, b]),
            json!([no_id]),
            json!([{"type":"message","content":[{"type":"output_text","text":"invalid"}]}]),
        ] {
            let end = json!({"type":"response.completed","response":{"status":"requires_action",
                "output":output,"usage":{"kiro:credits":{"value":0.03}}}});
            let mut decoder = Decoder::default();
            let events = decoder
                .push(format!("data: {end}\n\n").as_bytes())
                .expect("end");
            assert_eq!(json!(decoder.terminal_receipt())["result"], "conflict");
            assert!(events.iter().any(|e| matches!(e, Event::Metering(_))));
            assert!(!events
                .iter()
                .any(|e| matches!(e, Event::ToolUse(_) | Event::AssistantResponse(_))));
        }
        for (kind, error, item, result) in [
            ("response.incomplete", Value::Null, json!("completed"), "conflict"),
            ("response.failed", Value::Null, json!("completed"), "upstream_error"),
            ("response.completed", json!({"code":"failure"}), json!("completed"), "upstream_error"),
            ("response.completed", json!({}), json!("completed"), "conflict"),
            ("response.completed", Value::Null, json!("incomplete"), "conflict"),
            ("response.completed", Value::Null, json!("failed"), "conflict"),
            ("response.completed", Value::Null, Value::Null, "conflict"),
        ] {
            let (record, events) = receipt(kind, json!("requires_action"), error, item);
            assert_eq!(record["result"], result);
            assert!(!events.iter().any(|e| matches!(e, Event::ToolUse(_))));
        }
    }

    #[test]
    fn requires_action_cannot_override_a_refusal_or_truncation() {
        for (reason, result) in [("content_filter", "refused"), ("max_output_tokens", "incomplete")]
        {
            let end = json!({"type":"response.completed","response":{"status":"requires_action",
                "incomplete_details":{"reason":reason},"output":[{"type":"function_call",
                    "status":"completed","name":"read_file","call_id":"a","arguments":"{}"}]}});
            let mut decoder = Decoder::default();
            let events = decoder
                .push(format!("data: {end}\n\n").as_bytes())
                .expect("end");
            assert_eq!(json!(decoder.terminal_receipt())["result"], result);
            assert!(!events.iter().any(|e| matches!(e, Event::ToolUse(_))));
        }
    }

    #[test]
    fn ordinary_text_does_not_need_a_second_receipt() {
        let mut decoder = Decoder::default();
        decoder.push(b"data: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\"}}\n").expect("fixture");
        assert!(decoder.terminal_receipt().is_none());
    }
}
