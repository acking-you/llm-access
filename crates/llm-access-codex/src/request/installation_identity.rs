//! Gateway-managed Codex installation identity normalization.

use bytes::Bytes;
use http::HeaderMap;
use serde_json::{Map, Value};
use uuid::Uuid;

use crate::{
    error::{bad_request, internal_error, CodexGatewayResult},
    types::PreparedGatewayRequest,
};

const CLIENT_METADATA_INSTALLATION_ID: &str = "x-codex-installation-id";
const CLIENT_METADATA_TURN_METADATA: &str = "x-codex-turn-metadata";
const RESERVED_PLAIN_INSTALLATION_ID: &str = "installation_id";
const TURN_METADATA_INSTALLATION_ID: &str = "installation_id";

/// Force the account-owned installation id into every Responses body
/// projection.
///
/// The direct HTTP/WebSocket headers are handled by the transport layer after
/// account routing. Compact requests intentionally carry the id only as a
/// direct header because their upstream body contract does not accept
/// `client_metadata`.
pub fn force_account_installation_id(
    prepared: &mut PreparedGatewayRequest,
    request_headers: &HeaderMap,
    installation_id: &str,
) -> CodexGatewayResult<()> {
    validate_installation_id(installation_id)?;
    if !super::is_responses_inference_path(&prepared.upstream_path)
        || prepared.request_body.is_empty()
    {
        return Ok(());
    }

    let mut root = super::raw_object::RawObject::parse(&prepared.request_body)
        .map_err(|err| internal_error("failed to decode prepared Codex request", err))?;
    let mut metadata_root = Map::new();
    if let Some(metadata) = root
        .value("client_metadata")
        .map_err(|err| internal_error("failed to decode Codex client metadata", err))?
    {
        metadata_root.insert("client_metadata".into(), metadata);
    }
    force_installation_id_in_responses_object(
        &mut metadata_root,
        request_headers,
        installation_id,
    )?;
    root.set("client_metadata", &metadata_root["client_metadata"])
        .map_err(|err| internal_error("failed to encode Codex client metadata", err))?;
    prepared.request_body = Bytes::from(
        root.encode()
            .map_err(|err| internal_error("failed to encode prepared Codex request", err))?,
    );
    Ok(())
}

fn validate_installation_id(installation_id: &str) -> CodexGatewayResult<()> {
    Uuid::parse_str(installation_id)
        .map_err(|_| bad_request("Codex account installation id must be a valid UUID"))?;
    Ok(())
}

fn force_installation_id_in_responses_object(
    root: &mut Map<String, Value>,
    request_headers: &HeaderMap,
    installation_id: &str,
) -> CodexGatewayResult<()> {
    let client_metadata = root
        .entry("client_metadata")
        .or_insert_with(|| Value::Object(Map::new()))
        .as_object_mut()
        .ok_or_else(|| bad_request("responses client_metadata must be an object"))?;
    // Codex core reserves this non-canonical alias, so a caller must not be
    // able to smuggle a second installation identity alongside the canonical
    // projection.
    client_metadata.remove(RESERVED_PLAIN_INSTALLATION_ID);
    client_metadata.insert(
        CLIENT_METADATA_INSTALLATION_ID.to_string(),
        Value::String(installation_id.to_string()),
    );

    let raw_turn_metadata = client_metadata
        .get(CLIENT_METADATA_TURN_METADATA)
        .cloned()
        .or_else(|| {
            request_headers
                .get(CLIENT_METADATA_TURN_METADATA)
                .and_then(|value| value.to_str().ok())
                .map(|value| Value::String(value.to_string()))
        });
    let Some(raw_turn_metadata) = raw_turn_metadata else {
        return Ok(());
    };
    let raw_turn_metadata = raw_turn_metadata.as_str().ok_or_else(|| {
        bad_request("client_metadata x-codex-turn-metadata must be a JSON string")
    })?;
    let mut turn_metadata = serde_json::from_str::<Value>(raw_turn_metadata)
        .map_err(|_| bad_request("client_metadata x-codex-turn-metadata must be valid JSON"))?;
    let turn_metadata = turn_metadata.as_object_mut().ok_or_else(|| {
        bad_request("client_metadata x-codex-turn-metadata must be a JSON object")
    })?;
    turn_metadata.insert(
        TURN_METADATA_INSTALLATION_ID.to_string(),
        Value::String(installation_id.to_string()),
    );
    client_metadata.insert(
        CLIENT_METADATA_TURN_METADATA.to_string(),
        Value::String(Value::Object(turn_metadata.clone()).to_string()),
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use http::Method;
    use serde_json::json;

    use super::*;
    use crate::types::{GatewayResponseAdapter, PreparedGatewayRequest};

    const ACCOUNT_INSTALLATION_ID: &str = "f930da16-c89f-4d3c-b5d0-58b50f5d71e8";

    fn prepared(path: &str, body: Value) -> PreparedGatewayRequest {
        PreparedGatewayRequest {
            original_path: path.to_string(),
            upstream_path: path.to_string(),
            method: Method::POST,
            client_request_body: None,
            request_body: Bytes::from(body.to_string()),
            model: Some("gpt-5.5".to_string()),
            client_visible_model: None,
            wants_stream: true,
            force_upstream_stream: false,
            content_type: "application/json".to_string(),
            response_adapter: GatewayResponseAdapter::Responses,
            use_responses_lite: false,
            thread_anchor: None,
            resolved_session_id: None,
            resolved_session_source: None,
            upstream_session_id: None,
            upstream_identity_headers: None,
            strip_account_bound_turn_state: false,
            account_identity_restore_map: Default::default(),
            forked_from_thread_id: None,
            affinity_thread_id: None,
            affinity_parent_thread_id: None,
            tool_name_restore_map: Default::default(),
            billable_multiplier: 1,
            last_message_content: None,
            guardian_role: None,
        }
    }

    #[test]
    fn forces_account_id_over_all_responses_body_projections() {
        let turn_metadata = json!({
            "installation_id": "client-installation",
            "session_id": "session-a"
        })
        .to_string();
        let mut prepared = prepared(
            "/v1/responses",
            json!({
                "model": "gpt-5.5",
                "input": [],
                "client_metadata": {
                    "installation_id": "client-installation-alias",
                    "x-codex-installation-id": "client-installation",
                    "x-codex-turn-metadata": turn_metadata
                }
            }),
        );

        force_account_installation_id(&mut prepared, &HeaderMap::new(), ACCOUNT_INSTALLATION_ID)
            .expect("account installation id should be applied");

        let body: Value = serde_json::from_slice(&prepared.request_body)
            .expect("prepared request should remain valid JSON");
        assert_eq!(
            body["client_metadata"][CLIENT_METADATA_INSTALLATION_ID],
            ACCOUNT_INSTALLATION_ID
        );
        assert!(body["client_metadata"]
            .get(RESERVED_PLAIN_INSTALLATION_ID)
            .is_none());
        let turn_metadata: Value = serde_json::from_str(
            body["client_metadata"][CLIENT_METADATA_TURN_METADATA]
                .as_str()
                .expect("turn metadata should remain a JSON string"),
        )
        .expect("turn metadata should remain valid JSON");
        assert_eq!(turn_metadata[TURN_METADATA_INSTALLATION_ID], ACCOUNT_INSTALLATION_ID);
        assert_eq!(turn_metadata["session_id"], "session-a");
    }

    #[test]
    fn inserts_account_id_when_client_metadata_is_missing() {
        let mut prepared = prepared("/v1/responses", json!({"model":"gpt-5.5","input":[]}));

        force_account_installation_id(&mut prepared, &HeaderMap::new(), ACCOUNT_INSTALLATION_ID)
            .expect("account installation id should be applied");

        let body: Value = serde_json::from_slice(&prepared.request_body)
            .expect("prepared request should remain valid JSON");
        assert_eq!(
            body["client_metadata"][CLIENT_METADATA_INSTALLATION_ID],
            ACCOUNT_INSTALLATION_ID
        );
    }

    #[test]
    fn accepts_existing_uuid_from_any_version_like_codex_core() {
        let existing_v1_id = "f47ac10b-58cc-11cf-a447-001122334455";
        let mut prepared = prepared("/v1/responses", json!({"model":"gpt-5.5","input":[]}));

        force_account_installation_id(&mut prepared, &HeaderMap::new(), existing_v1_id)
            .expect("Codex core accepts every parseable persisted UUID");

        let body: Value = serde_json::from_slice(&prepared.request_body)
            .expect("prepared request should remain valid JSON");
        assert_eq!(body["client_metadata"][CLIENT_METADATA_INSTALLATION_ID], existing_v1_id);
    }

    #[test]
    fn projects_header_turn_metadata_into_responses_body_with_account_id() {
        let mut headers = HeaderMap::new();
        headers.insert(
            CLIENT_METADATA_TURN_METADATA,
            r#"{"installation_id":"client-installation","session_id":"session-a"}"#
                .parse()
                .expect("turn metadata header"),
        );
        let mut prepared = prepared("/v1/responses", json!({"model":"gpt-5.5","input":[]}));

        force_account_installation_id(&mut prepared, &headers, ACCOUNT_INSTALLATION_ID)
            .expect("account installation id should be applied");

        let body: Value = serde_json::from_slice(&prepared.request_body)
            .expect("prepared request should remain valid JSON");
        let turn_metadata: Value = serde_json::from_str(
            body["client_metadata"][CLIENT_METADATA_TURN_METADATA]
                .as_str()
                .expect("turn metadata should be projected into the body"),
        )
        .expect("turn metadata should remain valid JSON");
        assert_eq!(turn_metadata[TURN_METADATA_INSTALLATION_ID], ACCOUNT_INSTALLATION_ID);
        assert_eq!(turn_metadata["session_id"], "session-a");
    }

    #[test]
    fn compact_body_is_not_given_unsupported_client_metadata() {
        let original = json!({"model":"gpt-5.5","input":[]});
        let mut prepared = prepared("/v1/responses/compact", original.clone());

        force_account_installation_id(&mut prepared, &HeaderMap::new(), ACCOUNT_INSTALLATION_ID)
            .expect("compact request should accept the account installation id");

        assert_eq!(
            serde_json::from_slice::<Value>(&prepared.request_body)
                .expect("compact request should remain valid JSON"),
            original
        );
    }
}
