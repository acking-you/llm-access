//! Bounded fresh-conversation recovery shared by live-open error paths.
use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum FreshStartRecoveryKind {
    CompactionLoop,
    KvOverflow,
    MissingImage,
}

impl FreshStartRecoveryKind {
    pub(super) fn from_event(error: &str, compaction: bool) -> Option<Self> {
        if compaction && live_error_is_agent_looping_detected(error) {
            Some(Self::CompactionLoop)
        } else if live_error_is_kv_blob_overflow_replayable(error) {
            Some(Self::KvOverflow)
        } else if cursor_connect_error_is_missing_image(error) {
            Some(Self::MissingImage)
        } else {
            None
        }
    }

    pub(super) fn from_start(error: &CursorError, compaction: bool) -> Option<Self> {
        if compaction && live_error_is_agent_looping_detected(&error.client_message()) {
            Some(Self::CompactionLoop)
        } else if cursor_error_is_kv_blob_overflow(error)
            && live_error_is_kv_blob_overflow_replayable(&error.client_message())
        {
            Some(Self::KvOverflow)
        } else if cursor_error_is_missing_image(error) {
            Some(Self::MissingImage)
        } else {
            None
        }
    }

    pub(super) fn status(self) -> u16 {
        match self {
            Self::CompactionLoop => 400,
            Self::KvOverflow => 413,
            Self::MissingImage => 502,
        }
    }
}

pub(super) struct FreshStartRecovery<'a> {
    pub session_id: &'a str,
    pub agent_id: Option<&'a str>,
    pub reset_user_text: &'a str,
    pub reset_images: &'a [CursorSelectedImage],
    pub images: &'a Arc<Mutex<Option<Vec<CursorSelectedImage>>>>,
    pub compaction_attempted: &'a AtomicBool,
    pub kv_attempted: &'a AtomicBool,
    pub image_attempted: &'a AtomicBool,
}

impl FreshStartRecovery<'_> {
    /// Claim the request-wide fence before resetting its account-scoped
    /// binding. Open error / early stream error -> shared budget ->
    /// full-history replay.
    pub(super) fn claim(&self, kind: FreshStartRecoveryKind) -> bool {
        let attempted = match kind {
            FreshStartRecoveryKind::CompactionLoop => self.compaction_attempted,
            FreshStartRecoveryKind::KvOverflow => self.kv_attempted,
            FreshStartRecoveryKind::MissingImage => self.image_attempted,
        };
        attempted
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    pub(super) fn replay(
        &self,
        kind: FreshStartRecoveryKind,
        account_key: Option<&str>,
    ) -> (String, Vec<CursorSelectedImage>) {
        let event = match kind {
            FreshStartRecoveryKind::CompactionLoop => "compact_loop_recovery",
            FreshStartRecoveryKind::KvOverflow => "kv_blob_start_recovery",
            FreshStartRecoveryKind::MissingImage => "image_start_recovery",
        };
        let key =
            live_retry_conversation_key_for_account(self.session_id, self.agent_id, account_key);
        conversation::reset(&key);
        let images = cached_image_recovery_images(self.images, self.reset_images);
        let mut fields = serde_json::Map::from_iter([
            ("sessionId".into(), serde_json::json!(self.session_id)),
            ("recovery".into(), serde_json::json!("fresh_conversation")),
        ]);
        match kind {
            FreshStartRecoveryKind::CompactionLoop => {
                fields.insert("attempt".into(), serde_json::json!(1));
            },
            FreshStartRecoveryKind::KvOverflow => {
                fields.insert("replay".into(), serde_json::json!("full_history"));
            },
            FreshStartRecoveryKind::MissingImage => {
                fields.insert("imageCount".into(), serde_json::json!(images.len()));
            },
        }
        create_logger("cursor").warn(event, Some(fields));
        (self.reset_user_text.to_string(), images)
    }
}
