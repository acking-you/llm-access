//! Shared, reconnecting Valkey transport for cache reads and cluster metadata.
use std::{sync::Arc, time::Duration};

use anyhow::Context;
use redis::aio::{ConnectionManager, ConnectionManagerConfig};
use tokio::sync::OnceCell;

// The cache is reached over a WAN. Measured response jitter exceeds redis-rs'
// 500 ms default, and TCP/auth handshakes can exceed its 1 s connect default.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(2);

/// A lazily opened connection shared by clones and reconnected after I/O loss.
#[derive(Clone, Debug)]
pub struct RequestCacheConnection {
    client: redis::Client,
    manager: Arc<OnceCell<ConnectionManager>>,
}

impl RequestCacheConnection {
    /// Configure the transport without connecting or exposing URL credentials.
    pub fn new(url: &str) -> anyhow::Result<Self> {
        Ok(Self {
            client: redis::Client::open(url).context("invalid request cache Redis URL")?,
            manager: Arc::new(OnceCell::new()),
        })
    }

    /// Share one multiplexed connection for cache operations and heartbeats.
    pub async fn connection(&self) -> anyhow::Result<ConnectionManager> {
        self.manager
            .get_or_try_init(|| async {
                // A failed attempt must return control to the caller instead of
                // holding it through the library's six exponential retries.
                // ConnectionManager still reconnects after a dropped connection.
                let config = ConnectionManagerConfig::new()
                    .set_connection_timeout(Some(CONNECT_TIMEOUT))
                    .set_response_timeout(Some(RESPONSE_TIMEOUT))
                    .set_number_of_retries(0);
                self.client
                    .get_connection_manager_with_config(config)
                    .await
                    .context("connect request cache Redis")
            })
            .await
            .cloned()
    }

    #[cfg(feature = "duckdb-runtime")]
    pub(super) fn blocking_connection(&self) -> anyhow::Result<redis::Connection> {
        let connection = self
            .client
            .get_connection_with_timeout(CONNECT_TIMEOUT)
            .context("connect blocking request cache Redis")?;
        connection.set_read_timeout(Some(RESPONSE_TIMEOUT))?;
        connection.set_write_timeout(Some(RESPONSE_TIMEOUT))?;
        Ok(connection)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use redis::AsyncCommands;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

    use super::*;

    async fn fake_redis() -> (String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("fake Redis test operation");
        let url = format!("redis://{}/", listener.local_addr().expect("fake Redis test operation"));
        let accepted = Arc::new(AtomicUsize::new(0));
        let count = accepted.clone();
        let server = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                count.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    let (reader, mut writer) = socket.into_split();
                    let mut reader = BufReader::new(reader);
                    loop {
                        let mut line = String::new();
                        if reader.read_line(&mut line).await.unwrap_or(0) == 0 {
                            break;
                        }
                        let n: usize = line
                            .trim()
                            .strip_prefix('*')
                            .expect("fake Redis test operation")
                            .parse()
                            .expect("fake Redis test operation");
                        let mut args = Vec::new();
                        for _ in 0..n {
                            line.clear();
                            reader
                                .read_line(&mut line)
                                .await
                                .expect("fake Redis test operation");
                            let n: usize = line
                                .trim()
                                .strip_prefix('$')
                                .expect("fake Redis test operation")
                                .parse()
                                .expect("fake Redis test operation");
                            let mut value = vec![0; n + 2];
                            reader
                                .read_exact(&mut value)
                                .await
                                .expect("fake Redis test operation");
                            value.truncate(n);
                            args.push(value);
                        }
                        let key = args.get(1).map(Vec::as_slice).unwrap_or_default();
                        if args[0].eq_ignore_ascii_case(b"GET") {
                            if key == b"drop" {
                                break;
                            }
                            let delay = if key == b"slow" {
                                750
                            } else if key == b"stalled" {
                                3500
                            } else {
                                0
                            };
                            tokio::time::sleep(Duration::from_millis(delay)).await;
                            if writer.write_all(b"$2\r\nok\r\n").await.is_err() {
                                break;
                            }
                        } else if writer.write_all(b"+OK\r\n").await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        (url, accepted, server)
    }

    #[tokio::test]
    async fn wan_response_succeeds_and_concurrent_clones_share_one_connection() {
        let (url, accepted, server) = fake_redis().await;
        // Reproduce the old 500 ms timeout on the same simulated WAN response.
        let mut old = redis::Client::open(url.as_str())
            .expect("fake Redis test operation")
            .get_multiplexed_async_connection()
            .await
            .expect("fake Redis test operation");
        assert!(
            old.get::<_, String>("slow")
                .await
                .expect_err("fake Redis test should time out")
                .is_timeout()
        );
        let transport = RequestCacheConnection::new(&url).expect("fake Redis test operation");
        let mut tasks = tokio::task::JoinSet::new();
        for _ in 0..8 {
            let transport = transport.clone();
            tasks.spawn(async move {
                transport
                    .connection()
                    .await
                    .expect("fake Redis test operation")
                    .get::<_, String>("fast")
                    .await
                    .expect("fake Redis test operation")
            });
        }
        while let Some(result) = tasks.join_next().await {
            assert_eq!(result.expect("fake Redis test operation"), "ok");
        }
        assert_eq!(
            transport
                .connection()
                .await
                .expect("fake Redis test operation")
                .get::<_, String>("slow")
                .await
                .expect("fake Redis test operation"),
            "ok"
        );
        assert_eq!(
            accepted.load(Ordering::SeqCst),
            2,
            "one baseline connection and one shared connection"
        );
        server.abort();
    }

    #[tokio::test]
    async fn dropped_connections_reconnect_and_stalled_responses_remain_bounded() {
        let (url, accepted, server) = fake_redis().await;
        let transport = RequestCacheConnection::new(&url).expect("fake Redis test operation");
        let mut connection = transport
            .connection()
            .await
            .expect("fake Redis test operation");
        assert!(connection.get::<_, String>("drop").await.is_err());
        let value = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if let Ok(value) = connection.get::<_, String>("fast").await {
                    break value;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("manager reconnects");
        assert_eq!(value, "ok");
        assert_eq!(accepted.load(Ordering::SeqCst), 2);
        let error =
            tokio::time::timeout(Duration::from_secs(3), connection.get::<_, String>("stalled"))
                .await
                .expect("response timeout is bounded")
                .expect_err("fake Redis test should time out");
        assert!(error.is_timeout());
        server.abort();
    }
}
