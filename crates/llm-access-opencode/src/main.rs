//! Standalone authenticated bridge to the OpenCode inference API.

use std::{env, net::SocketAddr, time::Duration};

use llm_access_opencode::{
    direct::DirectClient,
    service::{self, Bridge},
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let upstream = env::var("OPENCODE_API_ORIGIN").unwrap_or_else(|_| "https://opencode.ai".into());
    let api_key = env::var("OPENCODE_API_KEY").map_err(|_| "OPENCODE_API_KEY is required")?;
    let bridge_user = env::var("OPENCODE_BRIDGE_USERNAME").unwrap_or_else(|_| "opencode".into());
    let bridge_password =
        env::var("OPENCODE_BRIDGE_PASSWORD").map_err(|_| "OPENCODE_BRIDGE_PASSWORD is required")?;
    let address: SocketAddr = env::var("OPENCODE_BRIDGE_BIND")
        .unwrap_or_else(|_| "127.0.0.1:19197".into())
        .parse()?;
    if !address.ip().is_loopback() {
        return Err("OPENCODE_BRIDGE_BIND must use a loopback address".into());
    }
    let client = DirectClient::new(&upstream, api_key, Duration::from_secs(30))?;
    let bridge = Bridge::direct(client, &bridge_user, &bridge_password)
        .ok_or("invalid bridge authentication configuration")?;
    let listener = tokio::net::TcpListener::bind(address).await?;
    axum::serve(listener, service::router(bridge)).await?;
    Ok(())
}
