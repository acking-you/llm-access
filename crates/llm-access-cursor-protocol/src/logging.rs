//! Protocol logging facade backed by llm-access' shared `tracing` runtime.
//!
//! The imported adapters previously opened and rotated a second JSON log file.
//! Keeping this small facade preserves contextual call sites while delegating
//! output, rotation, and retention to `llm-access-support::runtime_logging`.

use serde_json::Value;

pub const REDACT_KEYS: [&str; 14] = [
    "authorization",
    "access",
    "access_token",
    "refresh",
    "refresh_token",
    "id_token",
    "code",
    "code_verifier",
    "chatgpt-account-id",
    "cookie",
    "set-cookie",
    "x-api-key",
    "apikey",
    "api_key",
];

#[derive(Clone)]
pub struct Logger {
    service: String,
    base: serde_json::Map<String, Value>,
}

impl Logger {
    pub fn child(&self, bindings: serde_json::Map<String, Value>) -> Logger {
        let mut merged = self.base.clone();
        merged.extend(bindings);
        Logger {
            service: self.service.clone(),
            base: merged,
        }
    }

    pub fn debug(&self, message: &str, fields: Option<serde_json::Map<String, Value>>) {
        self.emit(tracing::Level::DEBUG, message, fields);
    }

    pub fn info(&self, message: &str, fields: Option<serde_json::Map<String, Value>>) {
        self.emit(tracing::Level::INFO, message, fields);
    }

    pub fn warn(&self, message: &str, fields: Option<serde_json::Map<String, Value>>) {
        self.emit(tracing::Level::WARN, message, fields);
    }

    pub fn error(&self, message: &str, fields: Option<serde_json::Map<String, Value>>) {
        self.emit(tracing::Level::ERROR, message, fields);
    }

    fn emit(
        &self,
        level: tracing::Level,
        message: &str,
        fields: Option<serde_json::Map<String, Value>>,
    ) {
        let mut merged = self.base.clone();
        if let Some(fields) = fields {
            merged.extend(fields);
        }
        let fields = redact_value(Value::Object(merged));
        match level {
            tracing::Level::ERROR => {
                tracing::error!(service = %self.service, fields = %fields, "{message}")
            },
            tracing::Level::WARN => {
                tracing::warn!(service = %self.service, fields = %fields, "{message}")
            },
            tracing::Level::INFO => {
                tracing::info!(service = %self.service, fields = %fields, "{message}")
            },
            _ => tracing::debug!(service = %self.service, fields = %fields, "{message}"),
        }
    }
}

pub fn create_logger(service: &str) -> Logger {
    Logger {
        service: service.to_string(),
        base: serde_json::Map::new(),
    }
}

pub fn redact_value(value: Value) -> Value {
    redact_with_depth(value, 0)
}

fn redact_with_depth(value: Value, depth: u8) -> Value {
    if depth > 6 {
        return Value::String("[depth-limit]".into());
    }
    match value {
        Value::String(value) if value.len() > 4_000 => Value::String(truncate_string(value)),
        Value::Array(values) => Value::Array(
            values
                .into_iter()
                .map(|value| redact_with_depth(value, depth + 1))
                .collect(),
        ),
        Value::Object(fields) => Value::Object(
            fields
                .into_iter()
                .map(|(key, value)| {
                    let value = if REDACT_KEYS.contains(&key.to_ascii_lowercase().as_str()) {
                        match value {
                            Value::String(value) => {
                                Value::String(format!("[redacted len={}]", value.len()))
                            },
                            _ => Value::String("[redacted]".into()),
                        }
                    } else {
                        redact_with_depth(value, depth + 1)
                    };
                    (key, value)
                })
                .collect(),
        ),
        value => value,
    }
}

fn truncate_string(value: String) -> String {
    let mut end = 4_000;
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…[{} more]", &value[..end], value.len() - end)
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::redact_value;

    #[test]
    fn redacts_nested_credentials() {
        let value = redact_value(json!({"nested": {"authorization": "Bearer secret"}}));
        assert_eq!(value["nested"]["authorization"], "[redacted len=13]");
    }

    #[test]
    fn truncates_utf8_without_splitting_a_character() {
        let value = redact_value(Value::String(format!("{}界", "a".repeat(3_999))));
        assert_eq!(
            value
                .as_str()
                .expect("redacted string should stay a string"),
            format!("{}…[3 more]", "a".repeat(3_999))
        );
    }
}
