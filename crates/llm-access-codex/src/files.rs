//! File references are key-scoped and must stay on the uploading account.

use http::StatusCode;
use llm_access_core::store::{CodexFileOwner, ProviderRouteStore};
use serde::Deserialize;
use serde_json::{value::RawValue, Value};

use crate::error::{bad_request, CodexGatewayError, CodexGatewayResult};

/// Extract typed media references in messages and structured tool outputs.
/// Arbitrary metadata and tool arguments never establish file ownership.
pub fn input_file_ids(body: &Value) -> Vec<&str> {
    body.get("input")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .flat_map(|item| {
            let field = if item.get("type").and_then(Value::as_str) == Some("function_call_output")
            {
                "output"
            } else {
                "content"
            };
            item.get(field)
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
        })
        .filter(|part| {
            matches!(part.get("type").and_then(Value::as_str), Some("input_image" | "input_file"))
        })
        .filter_map(|part| part.get("file_id").and_then(Value::as_str))
        .collect()
}

/// Scan routing fields while borrowing large text, images and arguments.
pub fn input_file_ids_from_bytes(body: &[u8]) -> CodexGatewayResult<Vec<String>> {
    #[derive(Deserialize)]
    struct Root<'a> {
        #[serde(borrow)]
        input: Option<&'a RawValue>,
    }
    #[derive(Deserialize)]
    struct Item<'a> {
        #[serde(rename = "type")]
        kind: Option<String>,
        #[serde(borrow)]
        content: Option<&'a RawValue>,
        #[serde(borrow)]
        output: Option<&'a RawValue>,
    }
    #[derive(Deserialize)]
    struct Part {
        #[serde(rename = "type")]
        kind: Option<String>,
        file_id: Option<String>,
    }
    let invalid = |_| bad_request("invalid structured file reference");
    let root: Root<'_> = serde_json::from_slice(body).map_err(invalid)?;
    let Some(input) = root.input.filter(|raw| raw.get().starts_with('[')) else {
        return Ok(Vec::new());
    };
    let items: Vec<Item<'_>> = serde_json::from_str(input.get()).map_err(invalid)?;
    let mut ids = Vec::new();
    for item in items {
        let content = if item.kind.as_deref() == Some("function_call_output") {
            item.output
        } else {
            item.content
        };
        if let Some(content) = content.filter(|raw| raw.get().starts_with('[')) {
            let parts: Vec<Part> = serde_json::from_str(content.get()).map_err(invalid)?;
            ids.extend(parts.into_iter().filter_map(|part| {
                matches!(part.kind.as_deref(), Some("input_image" | "input_file"))
                    .then_some(part.file_id)
                    .flatten()
            }));
        }
    }
    Ok(ids)
}

/// Resolve all references without disclosing files belonging to other keys.
pub async fn resolve_file_owner(
    store: &dyn ProviderRouteStore,
    key_id: &str,
    file_ids: &[&str],
) -> CodexGatewayResult<Option<CodexFileOwner>> {
    let mut owner = None;
    for file_id in file_ids
        .iter()
        .copied()
        .collect::<std::collections::BTreeSet<_>>()
    {
        if file_id.trim().is_empty() || file_id.len() > 512 {
            return Err(bad_request("file_id must be a nonempty string of at most 512 bytes"));
        }
        let found = store
            .get_codex_file_owner(key_id, file_id)
            .await
            .map_err(|_| {
                CodexGatewayError::new(
                    StatusCode::SERVICE_UNAVAILABLE,
                    "file ownership store unavailable",
                )
            })?
            .ok_or_else(|| bad_request("file_id is not an upload owned by this key"))?;
        if owner.as_ref().is_some_and(|owner| owner != &found) {
            return Err(bad_request("all file references must belong to the same Codex account"));
        }
        owner = Some(found);
    }
    Ok(owner)
}
