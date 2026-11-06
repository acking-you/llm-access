//! Client for the official OpenCode v2 server's stateless decision API.
//!
//! OpenCode owns authentication and provider credentials. This client talks to
//! an actual OpenCode server and never stores or logs prompts or credentials.

use std::{collections::HashSet, time::Duration};

use reqwest::{StatusCode, Url};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

/// OpenCode Console's direct System One inference API.
pub mod direct;
/// HTTP bridge for the official OpenCode server.
pub mod service;

const MAX_RESPONSE_BYTES: usize = 2 * 1024 * 1024;

/// A provider and model as identified by OpenCode.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ModelRef {
    /// OpenCode provider identifier.
    #[serde(rename = "providerID")]
    pub provider_id: String,
    /// Provider-specific model identifier.
    pub id: String,
    /// Optional provider-defined model variant.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub variant: Option<String>,
}

/// Selected public metadata from OpenCode's model catalogue.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ModelInfo {
    /// OpenCode provider identifier.
    #[serde(rename = "providerID")]
    pub provider_id: String,
    /// Model identifier.
    pub id: String,
    /// Display name.
    pub name: String,
    /// Model capability class, such as `decision` or `chat`.
    #[serde(rename = "type")]
    pub kind: Option<String>,
    /// Whether OpenCode currently enables this model.
    pub enabled: bool,
    /// Published per-token pricing tiers, when supplied.
    #[serde(default)]
    pub cost: Vec<Value>,
}

/// Evidence passed to a stateless decision model.
#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DecisionInput {
    /// Plain-text evidence.
    Text {
        /// Text to evaluate.
        text: String,
    },
    /// Structured JSON evidence.
    Json {
        /// JSON value to evaluate.
        value: Value,
    },
    /// A base64-encoded file accepted by the selected model.
    File {
        /// Base64-encoded contents.
        data: String,
        /// Media type.
        mime: String,
        /// Optional file name.
        #[serde(skip_serializing_if = "Option::is_none")]
        name: Option<String>,
    },
}

/// One value in a choice question; booleans and strings are distinct.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(untagged)]
pub enum ChoiceValue {
    /// String choice.
    String(String),
    /// Boolean choice.
    Boolean(bool),
}

/// A candidate answer to a choice question.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Choice {
    /// Exact value returned if selected.
    pub value: ChoiceValue,
    /// Optional explanation of this choice.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// An ordered level for a score question.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Level {
    /// Level label.
    pub label: String,
    /// Optional explanation of this level.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

/// A question in OpenCode's decision API.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DecisionQuestion {
    /// Ask for the probability that a statement holds.
    Predicate {
        /// Name unique within the request.
        name: String,
        /// The statement to assess.
        instructions: String,
    },
    /// Ask the model to select one of several choices.
    Choice {
        /// Name unique within the request.
        name: String,
        /// The question to answer.
        instructions: String,
        /// Allowed choices.
        choices: Vec<Choice>,
    },
    /// Ask the model to place the input on ordered levels.
    Score {
        /// Name unique within the request.
        name: String,
        /// The question to answer.
        instructions: String,
        /// Levels in increasing order.
        levels: Vec<Level>,
    },
}

impl DecisionQuestion {
    fn name(&self) -> &str {
        match self {
            Self::Predicate {
                name, ..
            }
            | Self::Choice {
                name, ..
            }
            | Self::Score {
                name, ..
            } => name,
        }
    }
}

/// Stateless decision request accepted by the OpenCode server.
#[derive(Clone, Serialize, Deserialize)]
pub struct DecisionRequest {
    /// Decision model to use.
    pub model: ModelRef,
    /// Evidence in order.
    pub input: Vec<DecisionInput>,
    /// Questions in order, with unique names.
    pub questions: Vec<DecisionQuestion>,
}

/// Probability assigned to a choice.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ChoiceProbability {
    /// The candidate value.
    pub value: ChoiceValue,
    /// Probability in the inclusive range zero to one.
    pub probability: f64,
}

/// Probability assigned to an ordered score level.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ScoreProbability {
    /// Zero-based level index.
    pub value: i64,
    /// Level label.
    pub label: String,
    /// Probability in the inclusive range zero to one.
    pub probability: f64,
}

/// One typed answer, including explicit per-question failures.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DecisionAnswer {
    /// Probability of a predicate.
    Predicate {
        /// Question name.
        name: String,
        /// Probability in the inclusive range zero to one.
        probability: f64,
    },
    /// Selected choice and its probability distribution.
    Choice {
        /// Question name.
        name: String,
        /// Selected value.
        choice: ChoiceValue,
        /// Probability assigned to each value.
        probabilities: Vec<ChoiceProbability>,
        /// Model-reported confidence.
        confidence: f64,
    },
    /// Score and its distribution over ordered levels.
    Score {
        /// Question name.
        name: String,
        /// Probability-weighted level index.
        score: f64,
        /// Probability assigned to each level.
        probabilities: Vec<ScoreProbability>,
        /// Model-reported confidence.
        confidence: f64,
    },
    /// The provider did not answer this question, for example due to refusal.
    Error {
        /// Question name.
        name: String,
        /// Provider-reported failure classification.
        reason: String,
        /// Optional provider explanation; it must not be exposed to clients.
        message: Option<String>,
    },
}

impl DecisionAnswer {
    fn name(&self) -> &str {
        match self {
            Self::Predicate {
                name, ..
            }
            | Self::Choice {
                name, ..
            }
            | Self::Score {
                name, ..
            }
            | Self::Error {
                name, ..
            } => name,
        }
    }
}

/// Token counts returned by the upstream provider, if available.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Usage {
    /// Input tokens.
    pub input: Option<f64>,
    /// Output tokens.
    pub output: Option<f64>,
}

/// Result from a successful OpenCode decision call.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DecisionResult {
    /// Answers in question order.
    pub answers: Vec<DecisionAnswer>,
    /// Provider-reported cost in US dollars, when available.
    pub cost: Option<f64>,
    /// Provider-reported token counts, when available.
    pub tokens: Option<Usage>,
    /// Provider-specific metadata, when available.
    pub native: Option<Value>,
}

/// A stateless text request; OpenCode does not report usage on this endpoint.
#[derive(Clone, Serialize, Deserialize)]
pub struct TextRequest {
    /// Prompt to send to the selected chat model.
    pub prompt: String,
    /// Model to use, or the server's configured default.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub model: Option<ModelRef>,
}

/// Text returned by OpenCode. Token counts and cost are unknown on this API.
#[derive(Clone, Serialize, Deserialize)]
pub struct TextResult {
    /// The model's text response.
    pub text: String,
    /// Token counts, when the selected API reports them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tokens: Option<Usage>,
    /// Provider-reported cost in US dollars, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost: Option<f64>,
}

/// A sanitized transport or protocol failure.
#[derive(Debug, Error)]
pub enum ClientError {
    /// The configured server URL is not suitable for authenticated requests.
    #[error("invalid OpenCode server URL")]
    InvalidUrl,
    /// The request does not satisfy the decision API contract.
    #[error("invalid decision request")]
    InvalidRequest,
    /// The request could not reach or complete on the server.
    #[error("OpenCode server transport failed")]
    Transport,
    /// The server did not respond within the configured deadline.
    #[error("OpenCode server timed out")]
    Timeout,
    /// The server returned an unsuccessful status.
    #[error("OpenCode server returned HTTP {status}")]
    Server {
        /// HTTP status from the OpenCode server.
        status: u16,
        /// Sanitized provider error class, when recognized.
        reason: Option<ProviderErrorReason>,
        /// HTTP status reported by the upstream provider, when available.
        upstream_status: Option<u16>,
        /// Provider-specified retry delay in milliseconds, when available.
        retry_after_ms: Option<u64>,
    },
    /// The response exceeded the configured safety limit.
    #[error("OpenCode server response was too large")]
    ResponseTooLarge,
    /// The server returned malformed or inconsistent data.
    #[error("invalid OpenCode server response")]
    InvalidResponse,
}

/// Recognized OpenCode provider error classifications.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ProviderErrorReason {
    /// Credentials are missing or invalid.
    Authentication,
    /// The provider rate-limited this call.
    RateLimit,
    /// The provider refused the content.
    ContentFilter,
    /// The provider rejected the request.
    InvalidRequest,
    /// The provider is overloaded.
    Overloaded,
    /// Another provider error occurred.
    Provider,
}

#[derive(Deserialize)]
struct Envelope<T> {
    data: T,
}

#[derive(Deserialize)]
struct ServerError {
    reason: Option<ProviderErrorReason>,
    status: Option<u16>,
    #[serde(rename = "retryAfterMs")]
    retry_after_ms: Option<u64>,
}

/// Authenticated connection to an official OpenCode server.
///
/// The password is intentionally not printable through `Debug`.
#[derive(Clone)]
pub struct Client {
    base: Url,
    username: String,
    password: String,
    http: reqwest::Client,
}

impl Client {
    /// Connect to an OpenCode server. Plain HTTP is accepted only for loopback.
    pub fn new(
        base: &str,
        username: String,
        password: String,
        timeout: Duration,
    ) -> Result<Self, ClientError> {
        let mut base = Url::parse(base).map_err(|_| ClientError::InvalidUrl)?;
        let host = base.host_str().ok_or(ClientError::InvalidUrl)?;
        let loopback = host == "localhost"
            || host
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback());
        if (base.scheme() != "https" && !(base.scheme() == "http" && loopback))
            || !base.username().is_empty()
            || base.password().is_some()
            || base.query().is_some()
            || base.fragment().is_some()
            || base.path() != "/"
            || username.is_empty()
            || password.is_empty()
            || timeout.is_zero()
        {
            return Err(ClientError::InvalidUrl);
        }
        base.set_path("/");
        let http = reqwest::Client::builder()
            .timeout(timeout)
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|_| ClientError::Transport)?;
        Ok(Self {
            base,
            username,
            password,
            http,
        })
    }

    /// List model metadata of the requested OpenCode capability class.
    pub async fn models(&self, kind: &str) -> Result<Vec<ModelInfo>, ClientError> {
        if kind.is_empty()
            || !kind
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_')
        {
            return Err(ClientError::InvalidRequest);
        }
        let mut url = self
            .base
            .join("api/model")
            .map_err(|_| ClientError::InvalidUrl)?;
        url.query_pairs_mut().append_pair("types", kind);
        let response = self
            .http
            .get(url)
            .basic_auth(&self.username, Some(&self.password))
            .send()
            .await
            .map_err(map_transport)?;
        Ok(self.decode::<Vec<ModelInfo>>(response).await?.data)
    }

    /// Generate typed answers. Inconsistent answers are rejected, not mapped to
    /// allow.
    pub async fn decide(&self, request: &DecisionRequest) -> Result<DecisionResult, ClientError> {
        validate_request(request)?;
        let url = self
            .base
            .join("api/experimental/generate/decisions")
            .map_err(|_| ClientError::InvalidUrl)?;
        let response = self
            .http
            .post(url)
            .basic_auth(&self.username, Some(&self.password))
            .json(request)
            .send()
            .await
            .map_err(map_transport)?;
        let result = self.decode::<DecisionResult>(response).await?.data;
        validate_response(request, &result)?;
        Ok(result)
    }

    /// Generate text without session storage. This API does not report usage.
    pub async fn generate_text(&self, request: &TextRequest) -> Result<TextResult, ClientError> {
        if request.prompt.is_empty() {
            return Err(ClientError::InvalidRequest);
        }
        let url = self
            .base
            .join("api/experimental/generate/text")
            .map_err(|_| ClientError::InvalidUrl)?;
        let response = self
            .http
            .post(url)
            .basic_auth(&self.username, Some(&self.password))
            .json(request)
            .send()
            .await
            .map_err(map_transport)?;
        Ok(self.decode::<TextResult>(response).await?.data)
    }

    async fn decode<T: serde::de::DeserializeOwned>(
        &self,
        mut response: reqwest::Response,
    ) -> Result<Envelope<T>, ClientError> {
        let status = response.status();
        if response
            .content_length()
            .is_some_and(|length| length > MAX_RESPONSE_BYTES as u64)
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
            let error: Option<ServerError> = serde_json::from_slice(&data).ok();
            return Err(ClientError::Server {
                status: status.as_u16(),
                reason: error.as_ref().and_then(|value| value.reason),
                upstream_status: error.as_ref().and_then(|value| value.status),
                retry_after_ms: error.and_then(|value| value.retry_after_ms),
            });
        }
        serde_json::from_slice(&data).map_err(|_| ClientError::InvalidResponse)
    }
}

fn map_transport(error: reqwest::Error) -> ClientError {
    if error.is_timeout() {
        ClientError::Timeout
    } else {
        ClientError::Transport
    }
}

fn validate_request(request: &DecisionRequest) -> Result<(), ClientError> {
    if request.model.provider_id.is_empty()
        || request.model.id.is_empty()
        || request.questions.is_empty()
    {
        return Err(ClientError::InvalidRequest);
    }
    let mut names = HashSet::new();
    for question in &request.questions {
        if question.name().is_empty() || !names.insert(question.name()) {
            return Err(ClientError::InvalidRequest);
        }
        match question {
            DecisionQuestion::Choice {
                choices, ..
            } if choices.is_empty()
                || choices
                    .iter()
                    .map(|choice| &choice.value)
                    .collect::<HashSet<_>>()
                    .len()
                    != choices.len() =>
            {
                return Err(ClientError::InvalidRequest)
            },
            DecisionQuestion::Score {
                levels, ..
            } if levels.is_empty() => return Err(ClientError::InvalidRequest),
            _ => {},
        }
    }
    Ok(())
}

fn valid_probability(value: f64) -> bool {
    value.is_finite() && (0.0..=1.0).contains(&value)
}

fn validate_response(
    request: &DecisionRequest,
    result: &DecisionResult,
) -> Result<(), ClientError> {
    if request.questions.len() != result.answers.len()
        || result.cost.is_some_and(|v| !v.is_finite() || v < 0.0)
        || result.tokens.as_ref().is_some_and(|usage| {
            [usage.input, usage.output]
                .into_iter()
                .flatten()
                .any(|v| !v.is_finite() || v < 0.0)
        })
    {
        return Err(ClientError::InvalidResponse);
    }
    for (question, answer) in request.questions.iter().zip(&result.answers) {
        if question.name() != answer.name() {
            return Err(ClientError::InvalidResponse);
        }
        let valid = match (question, answer) {
            (
                _,
                DecisionAnswer::Error {
                    ..
                },
            ) => true,
            (
                DecisionQuestion::Predicate {
                    ..
                },
                DecisionAnswer::Predicate {
                    probability, ..
                },
            ) => valid_probability(*probability),
            (
                DecisionQuestion::Choice {
                    choices, ..
                },
                DecisionAnswer::Choice {
                    choice,
                    probabilities,
                    confidence,
                    ..
                },
            ) => {
                let allowed: HashSet<_> = choices.iter().map(|item| &item.value).collect();
                let reported: HashSet<_> = probabilities.iter().map(|item| &item.value).collect();
                allowed.contains(choice)
                    && reported == allowed
                    && probabilities.len() == allowed.len()
                    && valid_probability(*confidence)
                    && probabilities
                        .iter()
                        .all(|item| valid_probability(item.probability))
            },
            (
                DecisionQuestion::Score {
                    levels, ..
                },
                DecisionAnswer::Score {
                    score,
                    probabilities,
                    confidence,
                    ..
                },
            ) => {
                score.is_finite()
                    && *score >= 0.0
                    && *score <= (levels.len() - 1) as f64
                    && valid_probability(*confidence)
                    && probabilities.len() == levels.len()
                    && probabilities.iter().enumerate().all(|(index, item)| {
                        item.value == index as i64
                            && item.label == levels[index].label
                            && valid_probability(item.probability)
                    })
            },
            _ => false,
        };
        if !valid {
            return Err(ClientError::InvalidResponse);
        }
    }
    Ok(())
}
