//! PostgreSQL control plane, repository integration and stable storage imports.
use anyhow::Context;
pub use llm_access_analytics::{
    duckdb, duckdb_schema_sql, write_duckdb_schema_file, KeyUsageRollupSummary,
};
#[cfg(feature = "duckdb-runtime")]
pub use llm_access_analytics::{initialize_duckdb_target, initialize_duckdb_target_path};
pub use llm_access_dispatch::local_dispatch_cache;
use llm_access_store_model as records;

/// OAuth registry and provider account bindings.
pub mod oauth;
/// Authoritative control plane.
pub mod postgres;
/// Valkey payload codecs.
pub mod request_cache;

/// Initialize a Postgres control-plane database at `database_url`.
pub async fn initialize_postgres_target(database_url: &str) -> anyhow::Result<()> {
    let pool = sqlx_postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(database_url)
        .await
        .context("connect postgres for initialization")?;
    llm_access_migrations::run_postgres_migrations(&pool).await?;
    pool.close().await;
    Ok(())
}
