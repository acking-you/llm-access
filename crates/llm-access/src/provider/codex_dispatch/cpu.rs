//! Bound CPU-heavy request work without blocking the HTTP scheduler.

use std::sync::{Arc, LazyLock};

use llm_access_codex::error::{internal_error, CodexGatewayResult};
use tokio::sync::Semaphore;

static REQUEST_CPU_SLOTS: LazyLock<Arc<Semaphore>> = LazyLock::new(|| Arc::new(Semaphore::new(2)));

pub(in crate::provider) async fn run<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> CodexGatewayResult<T> {
    let permit = Arc::clone(&REQUEST_CPU_SLOTS)
        .acquire_owned()
        .await
        .map_err(|err| internal_error("request processing is unavailable", err))?;
    tokio::task::spawn_blocking(move || {
        // Cancellation of the HTTP future must not release the slot before
        // the synchronous worker actually stops using CPU and scratch memory.
        let _permit = permit;
        work()
    })
    .await
    .map_err(|err| internal_error("request processing failed", err))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    #[tokio::test(flavor = "current_thread")]
    async fn slow_request_work_leaves_http_timers_runnable() {
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let task = tokio::spawn(super::run(move || {
            started_tx.send(()).expect("signal worker start");
            release_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("release blocking worker");
        }));
        started_rx.await.expect("wait for worker start");
        tokio::time::timeout(
            Duration::from_millis(100),
            tokio::time::sleep(Duration::from_millis(1)),
        )
        .await
        .expect("HTTP timer remains responsive");
        release_tx.send(()).expect("release worker");
        task.await
            .expect("join HTTP task")
            .expect("CPU work succeeds");
    }
}
