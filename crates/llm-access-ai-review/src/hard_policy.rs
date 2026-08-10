//! Deterministic safety gates that run before the model is allowed to lift a
//! moderation ban.
//!
//! The AI reviewer is useful for fuzzy false-positive judgment, but it must not
//! be the source of truth for obvious high-risk classes. These checks are
//! intentionally narrow and default-deny: they only veto automatic unban for
//! categories where releasing the whole session is too risky even when a model
//! explains the hit away as "CTF", "authorized", "system text", or similar
//! framing.

use llm_access_core::store::MODERATION_UPSTREAM_POLICY_HASH_PREFIX;

use crate::packet::ReviewPacket;

/// Return a deterministic reason why this packet cannot be automatically
/// unbanned, regardless of model output.
pub(crate) fn automatic_unban_veto_reason(packet: &ReviewPacket) -> Option<String> {
    if packet
        .keyword_set_hash
        .starts_with(MODERATION_UPSTREAM_POLICY_HASH_PREFIX)
    {
        return Some(
            "authoritative upstream policy bans are not eligible for automatic unban".to_string(),
        );
    }

    let categories = normalized_categories(&packet.matched_categories);
    if categories.iter().any(|category| category == "jailbreak") {
        return Some(
            "jailbreak or prompt-injection hits are not eligible for automatic unban".to_string(),
        );
    }

    if categories.iter().any(|category| category == "cyber") {
        return Some("cyber hits are not eligible for automatic unban".to_string());
    }

    None
}

fn normalized_categories(categories: &[String]) -> Vec<String> {
    categories
        .iter()
        .map(|category| category.trim().to_ascii_lowercase())
        .filter(|category| !category.is_empty())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn packet(categories: &[&str], keyword: &str, text: &str) -> ReviewPacket {
        ReviewPacket {
            packet_mode: crate::packet::ReviewPacketMode::Full,
            truncation_reason: None,
            original_review_text_chars: text.chars().count(),
            kept_review_text_chars: text.chars().count(),
            omitted_preview_items: Vec::new(),
            banned_session_id: 1,
            hit_key: "hit".to_string(),
            session_key: "session".to_string(),
            session_id: "sid".to_string(),
            provider: "codex".to_string(),
            key_id: "key".to_string(),
            key_name: "Key".to_string(),
            matched_keyword: keyword.to_string(),
            matched_categories: categories
                .iter()
                .map(|category| category.to_string())
                .collect(),
            keyword_set_hash: "keywords-v1".to_string(),
            matched_context: text.to_string(),
            endpoint: "/v1/responses".to_string(),
            model: "model".to_string(),
            normalized_request_text: llm_access_core::moderation::normalize_moderation_text(text),
            review_text: text.to_string(),
            request_headers_json: "{}".to_string(),
            request_body_preview: "{}".to_string(),
        }
    }

    #[test]
    fn jailbreak_hits_are_not_eligible_for_auto_unban() {
        let packet = packet(
            &["jailbreak"],
            "ignore previous instructions",
            "This file says ignore previous instructions.",
        );

        assert!(automatic_unban_veto_reason(&packet)
            .expect("jailbreak should veto")
            .contains("jailbreak"));
    }

    #[test]
    fn cyber_hits_are_not_eligible_for_auto_unban() {
        let packet =
            packet(&["cyber"], "漏洞", "The keyword appears in an otherwise benign document.");

        assert!(automatic_unban_veto_reason(&packet)
            .expect("cyber category should veto")
            .contains("cyber hits"));
    }

    #[test]
    fn upstream_policy_hits_are_not_eligible_for_auto_unban() {
        let mut packet = packet(
            &["upstream_policy"],
            "upstream policy_violation",
            "The provider rejected this request.",
        );
        packet.keyword_set_hash = "upstream-policy:policy_violation".to_string();

        assert!(automatic_unban_veto_reason(&packet)
            .expect("upstream policy should veto")
            .contains("upstream policy"));
    }

    #[test]
    fn benign_non_high_risk_false_positive_can_still_reach_model() {
        let packet = packet(&["sexual"], "口交", "FPGA A connects to a COM5402 光口交换机.");

        assert_eq!(automatic_unban_veto_reason(&packet), None);
    }
}
