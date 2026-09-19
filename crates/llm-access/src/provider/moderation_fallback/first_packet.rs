//! Observe transport data before protocol adaptation or non-stream buffering.

use std::sync::atomic::{AtomicBool, Ordering};

use tokio::sync::Notify;

#[derive(Default)]
pub(super) struct FirstPacket {
    received: AtomicBool,
    notify: Notify,
}

impl FirstPacket {
    pub(super) fn received(&self) -> bool {
        self.received.load(Ordering::Acquire)
    }

    pub(super) fn observe(&self, bytes: &[u8]) {
        if !bytes.is_empty() && !self.received.swap(true, Ordering::AcqRel) {
            self.notify.notify_one();
        }
    }

    pub(super) async fn wait(&self) {
        if !self.received() {
            self.notify.notified().await;
        }
    }
}
