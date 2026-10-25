//! Offline replay of a Messages request or saved Usage detail; prints no
//! content.
use std::{error::Error, time::Instant};

use llm_access_kiro::{
    anthropic::{
        converter::{
            convert_normalized_request_with_resolved_session_and_profile,
            resolve_conversation_id_from_metadata, KiroRequestProfile,
        },
        image_preprocessing::normalize_kiro_request_async,
        types::MessagesRequest,
    },
    budget_compaction::{compact, Budget},
    token::count_tokens,
};
use sha2::{Digest, Sha256};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let path = std::env::args()
        .nth(1)
        .ok_or("expected request or Usage JSON path")?;
    let value: serde_json::Value = serde_json::from_slice(&std::fs::read(path)?)?;
    let request: MessagesRequest = if let Some(body) = value["full_request_json"].as_str() {
        serde_json::from_str(body)?
    } else {
        serde_json::from_value(value)?
    };
    let normalized = normalize_kiro_request_async(&request, &request.model).await?;
    let conversion = convert_normalized_request_with_resolved_session_and_profile(
        normalized,
        true,
        resolve_conversation_id_from_metadata(request.metadata.as_ref()),
        Some(&KiroRequestProfile {
            upstream_model_id: Some(request.model.clone()),
            ..Default::default()
        }),
    )?;
    for system_field in [false, true] {
        let mut state = conversion.conversation_state_for_system_prompt_field(system_field);
        let system = system_field
            .then_some(conversion.system_prompt.as_deref())
            .flatten();
        let before_hash = Sha256::digest(serde_json::to_vec(&state)?);
        let legacy_started = Instant::now();
        let legacy_tokens = system.map_or(0, count_tokens)
            + count_tokens(&serde_json::to_string(&state.current_message.user_input_message)?)
            + state
                .history
                .iter()
                .map(|message| count_tokens(&serde_json::to_string(message).expect("wire JSON")))
                .sum::<u64>();
        let legacy_measure_us = legacy_started.elapsed().as_micros();
        let started = Instant::now();
        let report = compact(
            &mut state,
            system,
            Budget {
                input_tokens: 779_999,
                content_chars: 1_000_000,
            },
            &request.model,
        )?;
        let compact_us = started.elapsed().as_micros();
        let after_hash = Sha256::digest(serde_json::to_vec(&state)?);
        println!(
            "{}",
            serde_json::json!({
                "system_prompt_field":system_field, "legacy_estimated_input_tokens":legacy_tokens,
                "legacy_measure_us":legacy_measure_us, "compact_us":compact_us,
                "payload_unchanged":before_hash == after_hash,
                "report":report,
            })
        );
    }
    Ok(())
}
