//! Binary entrypoint for the local AI moderation review worker.

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            std::env::var("RUST_LOG")
                .unwrap_or_else(|_| "llm_access_ai_review=info,tower_http=info".to_string()),
        )
        .init();
    llm_access_ai_review::cli::run().await
}
