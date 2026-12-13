use anyhow::Result;
use serde_json::Value;

#[llm_access_erased::erased(CustomToolRecovery)]
pub(crate) trait NativeCustomToolRecovery: Send {
    /// Regenerate only this unexecuted call. Returned arguments must still
    /// pass the ordinary custom-tool validator before being exposed.
    fn regenerate(
        &mut self,
        call: &Value,
        visible: &[Value],
        error: &str,
    ) -> impl std::future::Future<Output = Result<String>> + Send;

    fn usage(&self) -> &[Value];
}

/// Sum independent inference usage without interpreting missing data as zero.
/// Optional provider cost/count fields are summed along with token counters.
pub(crate) fn add_response_usage(total: &mut Value, extra: &Value) {
    add_usage_fields(total, extra);
    // Responses requires numeric token counts and breakdowns. Use its nullable
    // usage field when an inference omitted those counters.
    if [
        "/input_tokens",
        "/output_tokens",
        "/total_tokens",
        "/input_tokens_details/cached_tokens",
        "/output_tokens_details/reasoning_tokens",
    ]
    .iter()
    .any(|path| total.pointer(path).is_some_and(|value| !value.is_u64()))
    {
        *total = Value::Null;
    }
}

fn add_usage_fields(total: &mut Value, extra: &Value) {
    match (total, extra) {
        (Value::Object(total), Value::Object(extra)) => {
            for (key, value) in total.iter_mut() {
                if let Some(next) = extra.get(key) {
                    add_usage_fields(value, next);
                } else {
                    *value = Value::Null;
                }
            }
        },
        (total, extra) => {
            *total = total
                .as_u64()
                .zip(extra.as_u64())
                .and_then(|(a, b)| a.checked_add(b).map(Value::from))
                .unwrap_or(Value::Null);
        },
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn missing_usage_and_overflow_remain_unknown() {
        for extra in [
            Value::Null,
            json!({"input_tokens":2}),
            json!({"input_tokens":u64::MAX,"output_tokens":2}),
        ] {
            let mut total = json!({"input_tokens":10,"output_tokens":2});
            add_response_usage(&mut total, &extra);
            assert!(total.is_null());
        }
    }
}
