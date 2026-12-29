//! Share immutable identifiers across rolling gateway upgrades. A second
//! writer may repeat exactly the same attribution, but cannot replace it.
//! Keep a conflict marker for the rest of the original expiration window.
use llm_access_valkey::RequestCacheConnection;

use super::{Proof, TTL};

const BIND: &str = r#"
for i,key in ipairs(KEYS) do
    local current = redis.call('GET',key)
    if not current then
        redis.call('SET',key,ARGV[i+1],'EX',ARGV[1])
    elseif current ~= ARGV[i+1] and current ~= '!' then
        redis.call('SET',key,'!','KEEPTTL')
    end
end
return 1
"#;

#[derive(Clone)]
pub(super) struct Shared {
    prefix: String,
    connection: RequestCacheConnection,
}
impl Shared {
    pub(super) fn new(cfg: crate::RequestCacheConfig) -> anyhow::Result<Self> {
        Ok(Self {
            prefix: format!("{}:{{lg-origin}}:v1:", cfg.key_prefix),
            connection: RequestCacheConnection::new(&cfg.url)?,
        })
    }
    pub(super) async fn bind(&self, entries: Vec<(String, Proof)>) -> anyhow::Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let mut conn = self.connection.connection().await?;
        let script = redis::Script::new(BIND);
        let mut op = script.prepare_invoke();
        op.arg(TTL.as_secs());
        for (id, proof) in entries {
            op.key(format!("{}{id}", self.prefix));
            op.arg(if proof.conflict { "!".to_owned() } else { serde_json::to_string(&proof)? });
        }
        let _: u8 = op.invoke_async(&mut conn).await?;
        Ok(())
    }

    pub(super) async fn load(&self, ids: &[String]) -> anyhow::Result<Vec<Option<String>>> {
        let mut conn = self.connection.connection().await?;
        let keys = ids
            .iter()
            .map(|id| format!("{}{id}", self.prefix))
            .collect::<Vec<_>>();
        let values = redis::cmd("MGET")
            .arg(&keys)
            .query_async::<Vec<Option<String>>>(&mut conn)
            .await?;
        anyhow::ensure!(values.len() == ids.len(), "incomplete handoff origin batch");
        Ok(values)
    }
}
