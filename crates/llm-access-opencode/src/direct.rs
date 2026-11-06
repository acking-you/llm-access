//! OpenCode Console's direct System One API for typed decision models.
//!
//! A personal or service-account API key is sent only to the configured API
//! origin. Requests, credentials, and upstream response bodies are not logged.

use std::{collections::HashMap, time::Duration};

use reqwest::{StatusCode, Url};
use serde::Deserialize;
use serde_json::{json, Map, Value};

use crate::{
    map_transport, validate_request, validate_response, ChoiceProbability, ChoiceValue,
    ClientError, DecisionAnswer, DecisionInput, DecisionQuestion, DecisionRequest, DecisionResult,
    ModelInfo, ScoreProbability, TextRequest, TextResult, Usage, MAX_RESPONSE_BYTES,
};

/// A connection to OpenCode Console's System One inference API.
///
/// Credentials are deliberately excluded from `Debug`.
#[derive(Clone)]
pub struct DirectClient {
    origin: Url,
    api_key: String,
    http: reqwest::Client,
}

impl DirectClient {
    /// Construct a client. Plain HTTP is accepted only for loopback tests.
    pub fn new(origin: &str, api_key: String, timeout: Duration) -> Result<Self, ClientError> {
        Self::with_proxy(origin, api_key, timeout, None)
    }

    /// Construct a client using an explicitly selected account proxy, if any.
    pub fn with_proxy(
        origin: &str,
        api_key: String,
        timeout: Duration,
        proxy: Option<reqwest::Proxy>,
    ) -> Result<Self, ClientError> {
        let mut origin = Url::parse(origin).map_err(|_| ClientError::InvalidUrl)?;
        let host = origin.host_str().ok_or(ClientError::InvalidUrl)?;
        let loopback = host == "localhost"
            || host
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback());
        if (origin.scheme() != "https" && !(origin.scheme() == "http" && loopback))
            || !origin.username().is_empty()
            || origin.password().is_some()
            || origin.query().is_some()
            || origin.fragment().is_some()
            || origin.path() != "/"
            || api_key.is_empty()
            || timeout.is_zero()
        {
            return Err(ClientError::InvalidUrl);
        }
        origin.set_path("/");
        let mut builder = reqwest::Client::builder()
            .user_agent(concat!("llm-access-opencode/", env!("CARGO_PKG_VERSION")))
            .timeout(timeout)
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy();
        if let Some(proxy) = proxy {
            builder = builder.proxy(proxy);
        }
        let http = builder.build().map_err(map_transport)?;
        Ok(Self {
            origin,
            api_key,
            http,
        })
    }

    /// Evaluate typed questions and preserve provider-reported token and cost
    /// data.
    pub async fn decide(&self, request: &DecisionRequest) -> Result<DecisionResult, ClientError> {
        validate_request(request)?;
        if request.model.provider_id != "opencode" || request.model.variant.is_some() {
            return Err(ClientError::InvalidRequest);
        }
        let body = encode_request(request)?;
        let url = self
            .origin
            .join("inference/systemone/v1/systemone")
            .map_err(|_| ClientError::InvalidUrl)?;
        let response = self
            .http
            .post(url)
            .bearer_auth(&self.api_key)
            .json(&body)
            .send()
            .await
            .map_err(map_transport)?;
        let response: SystemResponse = read_response(response).await?;
        let result = decode_response(request, response)?;
        validate_response(request, &result)?;
        Ok(result)
    }

    /// List the currently published direct-inference model catalogue.
    /// Decision models can be absent from this upstream list even when usable.
    pub async fn models(&self, kind: &str) -> Result<Vec<ModelInfo>, ClientError> {
        if kind.is_empty() {
            return Err(ClientError::InvalidRequest);
        }
        let url = self
            .origin
            .join("inference/v1/models")
            .map_err(|_| ClientError::InvalidUrl)?;
        let response = self
            .http
            .get(url)
            .bearer_auth(&self.api_key)
            .send()
            .await
            .map_err(map_transport)?;
        let envelope: ModelEnvelope = read_response(response).await?;
        Ok(envelope
            .data
            .into_iter()
            .filter(|model| model.kind.as_deref().unwrap_or("chat") == kind)
            .map(|model| ModelInfo {
                provider_id: "opencode".into(),
                id: model.id,
                name: model.name,
                kind: model.kind,
                enabled: true,
                cost: model.cost.into_iter().collect(),
            })
            .collect())
    }

    /// Run a single text prompt through an OpenAI Chat Completions model.
    /// The model must use that API family; other families need their own API.
    pub async fn generate_text(&self, request: &TextRequest) -> Result<TextResult, ClientError> {
        let model = request.model.as_ref().ok_or(ClientError::InvalidRequest)?;
        if request.prompt.is_empty()
            || model.provider_id != "opencode"
            || model.id.is_empty()
            || model.variant.is_some()
        {
            return Err(ClientError::InvalidRequest);
        }
        let url = self
            .origin
            .join("inference/openai/v1/chat/completions")
            .map_err(|_| ClientError::InvalidUrl)?;
        let body = json!({"model":model.id,"messages":[{"role":"user","content":request.prompt}],"stream":false});
        let response = self
            .http
            .post(url)
            .bearer_auth(&self.api_key)
            .json(&body)
            .send()
            .await
            .map_err(map_transport)?;
        let response: ChatResponse = read_response(response).await?;
        let text = response
            .choices
            .into_iter()
            .next()
            .and_then(|choice| choice.message.content)
            .ok_or(ClientError::InvalidResponse)?;
        let cost = response.usage.as_ref().and_then(|usage| usage.cost);
        let tokens = response.usage.map(|usage| Usage {
            input: usage.prompt_tokens,
            output: usage.completion_tokens,
        });
        if cost.is_some_and(|value| !value.is_finite() || value < 0.0)
            || tokens.as_ref().is_some_and(|usage| {
                [usage.input, usage.output]
                    .into_iter()
                    .flatten()
                    .any(|value| !value.is_finite() || value < 0.0)
            })
        {
            return Err(ClientError::InvalidResponse);
        }
        Ok(TextResult {
            text,
            tokens,
            cost,
        })
    }
}

async fn read_response<T: serde::de::DeserializeOwned>(
    mut response: reqwest::Response,
) -> Result<T, ClientError> {
    let status = response.status();
    let retry_after_ms = response
        .headers()
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .and_then(|seconds| seconds.checked_mul(1_000));
    if response
        .content_length()
        .is_some_and(|size| size > MAX_RESPONSE_BYTES as u64)
    {
        return Err(ClientError::ResponseTooLarge);
    }
    let mut data = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(map_transport)? {
        if data.len().saturating_add(chunk.len()) > MAX_RESPONSE_BYTES {
            return Err(ClientError::ResponseTooLarge);
        }
        data.extend_from_slice(&chunk);
    }
    if status != StatusCode::OK {
        return Err(ClientError::Server {
            status: status.as_u16(),
            reason: None,
            upstream_status: Some(status.as_u16()),
            retry_after_ms,
        });
    }
    serde_json::from_slice(&data).map_err(|_| ClientError::InvalidResponse)
}

#[derive(Deserialize)]
struct ModelEnvelope {
    data: Vec<DirectModel>,
}
#[derive(Deserialize)]
struct DirectModel {
    id: String,
    name: String,
    #[serde(rename = "type")]
    kind: Option<String>,
    cost: Option<Value>,
}

#[derive(Deserialize)]
struct ChatResponse {
    choices: Vec<ChatChoice>,
    usage: Option<ChatUsage>,
}
#[derive(Deserialize)]
struct ChatChoice {
    message: ChatMessage,
}
#[derive(Deserialize)]
struct ChatMessage {
    content: Option<String>,
}
#[derive(Deserialize)]
struct ChatUsage {
    prompt_tokens: Option<f64>,
    completion_tokens: Option<f64>,
    cost: Option<f64>,
}

fn choice_key(value: &ChoiceValue) -> String {
    match value {
        ChoiceValue::String(value) => value.clone(),
        ChoiceValue::Boolean(value) => value.to_string(),
    }
}

fn encode_request(request: &DecisionRequest) -> Result<Value, ClientError> {
    let mut parts = Vec::new();
    let mut assets = Map::new();
    for item in &request.input {
        match item {
            DecisionInput::Text {
                text,
            } => parts.push(Value::String(text.clone())),
            DecisionInput::Json {
                value,
            } => parts.push(value.clone()),
            DecisionInput::File {
                data,
                mime,
                ..
            } => {
                let format = mime
                    .strip_prefix("image/")
                    .filter(|value| !value.is_empty())
                    .ok_or(ClientError::InvalidRequest)?;
                let reference = format!("<image-{}>", assets.len() + 1);
                assets.insert(
                    reference.clone(),
                    json!({"type":"image","format":format,"data_base64":data}),
                );
                parts.push(Value::String(reference));
            },
        }
    }
    let state = if parts.len() == 1 { parts.remove(0) } else { Value::Array(parts) };
    let mut questions = Map::new();
    for question in &request.questions {
        let body = match question {
            DecisionQuestion::Predicate {
                instructions, ..
            } => json!({"type":"noul","instructions":instructions}),
            DecisionQuestion::Choice {
                instructions,
                choices,
                ..
            } => {
                let mut criteria = Map::new();
                for choice in choices {
                    if criteria
                        .insert(choice_key(&choice.value), json!(choice.description))
                        .is_some()
                    {
                        return Err(ClientError::InvalidRequest);
                    }
                }
                json!({"type":"choice","instructions":instructions,"criteria":criteria})
            },
            DecisionQuestion::Score {
                instructions,
                levels,
                ..
            } => {
                let criteria: Vec<_> = levels
                    .iter()
                    .map(|level| match &level.description {
                        Some(description) => format!("{}: {description}", level.label),
                        None => level.label.clone(),
                    })
                    .collect();
                json!({"type":"score","instructions":instructions,"criteria":criteria})
            },
        };
        questions.insert(question.name().to_owned(), body);
    }
    let mut body = json!({"model":request.model.id,"state":state,"questions":questions});
    if !assets.is_empty() {
        body["assets"] = Value::Object(assets);
    }
    Ok(body)
}

#[derive(Deserialize)]
struct SystemResponse {
    model: String,
    answers: HashMap<String, SystemAnswer>,
    usage: Option<SystemUsage>,
    id: Option<String>,
    provider: Option<String>,
}

#[derive(Deserialize)]
struct SystemUsage {
    input_tokens: Option<f64>,
    output_tokens: Option<f64>,
    cost: Option<f64>,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum SystemAnswer {
    Noul { noul: f64 },
    Choice { choice: String, probabilities: HashMap<String, f64>, confidence: f64 },
    Score { score: f64, probabilities: HashMap<String, f64>, confidence: f64 },
}

fn decode_response(
    request: &DecisionRequest,
    mut response: SystemResponse,
) -> Result<DecisionResult, ClientError> {
    if response.model != request.model.id || response.answers.len() != request.questions.len() {
        return Err(ClientError::InvalidResponse);
    }
    let mut answers = Vec::new();
    for question in &request.questions {
        let name = question.name().to_owned();
        let answer = response
            .answers
            .remove(&name)
            .ok_or(ClientError::InvalidResponse)?;
        answers.push(match (question, answer) {
            (
                DecisionQuestion::Predicate {
                    ..
                },
                SystemAnswer::Noul {
                    noul,
                },
            ) => DecisionAnswer::Predicate {
                name,
                probability: noul,
            },
            (
                DecisionQuestion::Choice {
                    choices, ..
                },
                SystemAnswer::Choice {
                    choice,
                    probabilities,
                    confidence,
                },
            ) => {
                if probabilities.len() != choices.len() {
                    return Err(ClientError::InvalidResponse);
                }
                let selected = choices
                    .iter()
                    .find(|item| choice_key(&item.value) == choice)
                    .ok_or(ClientError::InvalidResponse)?
                    .value
                    .clone();
                let probabilities = choices
                    .iter()
                    .map(|item| {
                        let probability = probabilities
                            .get(&choice_key(&item.value))
                            .copied()
                            .ok_or(ClientError::InvalidResponse)?;
                        Ok(ChoiceProbability {
                            value: item.value.clone(),
                            probability,
                        })
                    })
                    .collect::<Result<Vec<_>, ClientError>>()?;
                DecisionAnswer::Choice {
                    name,
                    choice: selected,
                    probabilities,
                    confidence,
                }
            },
            (
                DecisionQuestion::Score {
                    levels, ..
                },
                SystemAnswer::Score {
                    score,
                    probabilities,
                    confidence,
                },
            ) => {
                if probabilities.len() != levels.len() {
                    return Err(ClientError::InvalidResponse);
                }
                let probabilities = levels
                    .iter()
                    .enumerate()
                    .map(|(index, level)| {
                        let probability = probabilities
                            .get(&index.to_string())
                            .copied()
                            .ok_or(ClientError::InvalidResponse)?;
                        Ok(ScoreProbability {
                            value: index as i64,
                            label: level.label.clone(),
                            probability,
                        })
                    })
                    .collect::<Result<Vec<_>, ClientError>>()?;
                DecisionAnswer::Score {
                    name,
                    score,
                    probabilities,
                    confidence,
                }
            },
            _ => return Err(ClientError::InvalidResponse),
        });
    }
    let cost = response.usage.as_ref().and_then(|usage| usage.cost);
    let tokens = response.usage.map(|usage| Usage {
        input: usage.input_tokens,
        output: usage.output_tokens,
    });
    let native = Some(
        json!({"model":response.model,"response_id":response.id,"provider":response.provider}),
    );
    Ok(DecisionResult {
        answers,
        cost,
        tokens,
        native,
    })
}
