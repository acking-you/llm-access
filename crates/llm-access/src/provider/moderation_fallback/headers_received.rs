//! Observe HTTP response headers before body reads or non-stream buffering.

use std::sync::atomic::{AtomicBool, Ordering};

use tokio::sync::Notify;

#[derive(Default)]
pub(super) struct HeadersReceived {
    received: AtomicBool,
    notify: Notify,
}

impl HeadersReceived {
    pub(super) fn received(&self) -> bool {
        self.received.load(Ordering::Acquire)
    }

    pub(super) fn observe(&self) {
        if !self.received.swap(true, Ordering::AcqRel) {
            self.notify.notify_one();
        }
    }

    pub(super) async fn wait(&self) {
        if !self.received() {
            self.notify.notified().await;
        }
    }
}
