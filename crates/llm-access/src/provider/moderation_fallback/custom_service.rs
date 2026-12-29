//! External connections never receive the trusted managed-provider headers.
mod chat;
use std::collections::BTreeMap;

use eventsource_stream::Eventsource;
use llm_access_core::store::FallbackServiceProtocol;

use super::*;
use crate::fallback_service::endpoint_url;

pub(super) struct Prepared {
    pub body: Bytes,
    pub url: String,
    pub protocol: FallbackServiceProtocol,
    pub messages_downstream: bool,
    pub restore_names: BTreeMap<String, String>,
}

pub(super) fn prepare(
    input: &ModerationFallbackInput,
    body: &Bytes,
    handoff: Option<&liftgate::Approved>,
) -> Result<Prepared, String> {
    let node = input.config.node.as_ref().expect("custom node context");
    let protocol = node.protocol.expect("custom protocol");
    let endpoint = input.endpoint.as_str();
    if !matches!(endpoint, "/v1/responses" | "/v1/messages" | "/cc/v1/messages") {
        if protocol == FallbackServiceProtocol::Responses && endpoint == "/v1/responses/compact" {
            return Ok(Prepared {
                body: body.clone(),
                url: endpoint_url(&input.config.base_url, "responses/compact")?,
                protocol,
                messages_downstream: false,
                restore_names: BTreeMap::new(),
            });
        }
        return Err("This custom service protocol does not support the requested endpoint".into());
    }
    let messages_downstream = endpoint.ends_with("/messages");
    let mut value: Value = serde_json::from_slice(body).map_err(|error| error.to_string())?;
    // Resolve policy before adapters add defaults or validate client effort.
    let capped = input.key.reasoning_mode == llm_access_core::store::KeyReasoningMode::Cap;
    let effort = if capped {
        node.policy
            .reasoning_effort
            .map_or(input.key.reasoning_effort, |effort| effort.min(input.key.reasoning_effort))
    } else {
        node.policy
            .reasoning_effort
            .unwrap_or(input.key.reasoning_effort)
    };
    let mode = if !capped && node.policy.reasoning_effort.is_some() {
        llm_access_core::store::KeyReasoningMode::Force
    } else {
        input.key.reasoning_mode
    };
    mode.apply(effort, &mut value, messages_downstream);
    let mut restore_names = BTreeMap::new();
    let route = match protocol {
        FallbackServiceProtocol::Responses => {
            if messages_downstream {
                let (object, names) =
                    llm_access_responses::messages::adapt_anthropic_messages_request(
                        value.as_object().ok_or("request must be an object")?,
                    )
                    .map_err(|error| error.message)?;
                value = Value::Object(object);
                restore_names = names;
                value["model"] = json!(input.config.model);
            }
            "responses"
        },
        FallbackServiceProtocol::AnthropicMessages => {
            if !messages_downstream {
                value = serde_json::to_value(
                    llm_access_managed_protocol::openai::responses_to_messages(&value)
                        .map_err(|error| error.to_string())?,
                )
                .map_err(|error| error.to_string())?;
                if value.get("thinking").is_none_or(Value::is_null) {
                    if let Some(effort) = value
                        .pointer("/output_config/effort")
                        .and_then(Value::as_str)
                    {
                        // Effort alone does not enable Anthropic thinking. This
                        // also covers Chat requests normalized before fallback.
                        let disabled = effort == "none";
                        value["thinking"] =
                            json!({"type":if disabled { "disabled" } else { "adaptive" }});
                        if disabled {
                            value["output_config"]
                                .as_object_mut()
                                .expect("effort object")
                                .remove("effort");
                        }
                    }
                }
            }
            if value["max_tokens"].is_null() {
                value["max_tokens"] = json!(4096);
            }
            "messages"
        },
        FallbackServiceProtocol::ChatCompletions => {
            if messages_downstream {
                let (object, names) =
                    llm_access_responses::messages::adapt_anthropic_messages_request(
                        value.as_object().ok_or("request must be an object")?,
                    )
                    .map_err(|error| error.message)?;
                value = Value::Object(object);
                restore_names = names;
                value["model"] = json!(input.config.model);
            }
            value = chat::request(&value)?;
            "chat/completions"
        },
    };
    // Translation may map a fixed budget to a higher named level. The key
    // ceiling must also hold on the final protocol sent to the custom service.
    if capped {
        mode.apply(effort, &mut value, protocol == FallbackServiceProtocol::AnthropicMessages);
    }
    Ok(Prepared {
        body: Bytes::from(serde_json::to_vec(&value).map_err(|error| error.to_string())?),
        url: match handoff {
            Some(approved) => crate::fallback_service::build_endpoint_url(approved.base(), route)?,
            None => endpoint_url(&input.config.base_url, route)?,
        },
        protocol,
        messages_downstream,
        restore_names,
    })
}


/// Apply both idle and total deadlines to the raw upstream before translating
/// it.
pub(super) fn transport_response(
    response: reqwest::Response,
    node: Option<&graph::NodeContext>,
) -> Response {
    let status = response.status();
    let headers = response.headers().clone();
    let idle = node.map_or(FALLBACK_BODY_IDLE_TIMEOUT, |node| {
        Duration::from_secs(node.policy.body_idle_timeout_seconds)
    });
    let deadline = node.and_then(|node| node.deadline);
    let body = stream! {
        let mut stream = response.bytes_stream();
        loop {
            let until = deadline.map_or(tokio::time::Instant::now() + idle, |deadline| deadline.min(tokio::time::Instant::now() + idle));
            match tokio::time::timeout_at(until, stream.next()).await {
                Ok(Some(Ok(chunk))) => yield Ok::<Bytes, io::Error>(chunk),
                Ok(Some(Err(error))) => { yield Err(io::Error::other(error.without_url())); return; },
                Ok(None) => return,
                Err(_) => { yield Err(io::Error::new(io::ErrorKind::TimedOut, "Fallback node body or total deadline exceeded")); return; },
            }
        }
    };
    let mut response = Response::new(Body::from_stream(body));
    *response.status_mut() = status;
    *response.headers_mut() = headers;
    response
}

pub(super) async fn adapt(response: Response, prepared: Prepared, model: &str) -> Response {
    if !response.status().is_success() {
        return response;
    }
    if prepared.protocol == FallbackServiceProtocol::AnthropicMessages
        && prepared.messages_downstream
    {
        return response;
    }
    let response = match prepared.protocol {
        FallbackServiceProtocol::Responses => response,
        FallbackServiceProtocol::AnthropicMessages => {
            llm_access_managed_protocol::server::responses::wrap_anthropic_as_responses_with_functions(response, model, BTreeMap::new()).await
        },
        FallbackServiceProtocol::ChatCompletions => chat::response(response, model).await,
    };
    if !response.status().is_success() || !prepared.messages_downstream {
        return response;
    }
    if !is_event_stream(response.headers()) {
        return match read_limited_body(response).await.and_then(|body| {
            serde_json::from_slice::<Value>(&body).map_err(|error| error.to_string())
        }) {
            Ok(value) => {
                axum::Json(llm_access_responses::messages::map_response_to_anthropic_message(
                    &value,
                    Some(&prepared.restore_names),
                ))
                .into_response()
            },
            Err(_) => (
                StatusCode::BAD_GATEWAY,
                axum::Json(json!({"error":{"message":"Invalid custom service response"}})),
            )
                .into_response(),
        };
    }
    let stream = stream! {
        let mut events = response.into_body().into_data_stream().eventsource();
        let mut metadata = llm_access_responses::messages::AnthropicStreamMetadata::default();
        while let Some(event) = events.next().await {
            match event {
                Ok(event) => {

                    for chunk in llm_access_responses::messages::convert_response_event_to_anthropic_sse_chunks(
                        &event, Some(&prepared.restore_names), &mut metadata, None, None) {
                        yield Ok::<Bytes, io::Error>(chunk);
                    }
                },
                Err(_) => { yield Err(io::Error::other("Custom service stream adaptation failed")); return; },
            }
        }
    };
    ([(header::CONTENT_TYPE, "text/event-stream")], Body::from_stream(stream)).into_response()
}
