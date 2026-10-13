//! Desktop 0.70.2 attachment negotiation. API prompts fit a single upload;
//! advertise that capability and use Box only when the server selects it.
use super::*;

impl Client {
    pub async fn upload_request(
        &self,
        agent: &str,
        prompt: &str,
        ctx: &RequestContext,
    ) -> anyhow::Result<String> {
        ensure!(
            prompt.len() <= super::super::request::MAX_TEXT,
            "Grok Bot attachment exceeds 1 MiB"
        );
        let begin = self
            .unary(
                "BeginGrokBotAttachmentUpload",
                json!({
                    "agentId":agent, "sessionId":"",
                    "fileName":super::super::request::ATTACHMENT_NAME,
                    "sizeBytes":prompt.len().to_string(),
                    "sha256Hex":format!("{:x}", Sha256::digest(prompt.as_bytes())),
                    "supportsStoreAttachmentRefs":true, "supportsMultipart":false,
                }),
                ctx,
            )
            .await?;
        if matches!(begin["mode"].as_str(), Some("GROK_BOT_ATTACHMENT_UPLOAD_MODE_USE_BOX"))
            || begin["mode"] == 1
        {
            return self.upload_box_request(agent, prompt, ctx).await;
        }
        let result = self.upload_store_request(&begin, prompt, ctx).await;
        if result.is_err()
            && let Some(token) = begin["uploadToken"].as_str().filter(|s| !s.is_empty())
        {
            // Abort the negotiated upload, never another attachment or agent.
            let _ = self
                .unary("AbortGrokBotAttachmentUpload", json!({"uploadToken":token}), ctx)
                .await;
        }
        result
    }

    async fn upload_store_request(
        &self,
        begin: &Value,
        prompt: &str,
        ctx: &RequestContext,
    ) -> anyhow::Result<String> {
        ensure!(
            begin["mode"] == "GROK_BOT_ATTACHMENT_UPLOAD_MODE_SINGLE_PUT" || begin["mode"] == 2,
            "Grok Bot attachment upload was not accepted for a single PUT (mode={}, refusal={})",
            begin["mode"],
            begin["refusal"]
        );
        let token = begin["uploadToken"]
            .as_str()
            .filter(|s| !s.is_empty())
            .context("Missing Grok Bot attachment upload token")?;
        let target = &begin["put"];
        let url = reqwest::Url::parse(target["url"].as_str().unwrap_or_default())
            .map_err(|_| anyhow::anyhow!("Invalid Grok Bot attachment upload URL"))?;
        ensure!(
            url.scheme() == "https"
                // Local mock RPC endpoints may exercise the same HTTP upload.
                || (cfg!(test) && self.base.starts_with("http://127.0.0.1:")
                    && url.scheme() == "http"
                    && url.host_str() == Some("127.0.0.1")),
            "Grok Bot attachment upload requires HTTPS"
        );
        ensure!(
            url.username().is_empty() && url.password().is_none() && url.fragment().is_none(),
            "Invalid Grok Bot attachment upload URL"
        );
        // A fresh request carries only the presigned target's headers, never
        // the account bearer, client checksum or team headers. Redirects are
        // disabled on the client, including for presigned requests.
        let mut put = self.client.put(url).timeout(Duration::from_secs(60));
        for (name, value) in target["headers"].as_object().into_iter().flatten() {
            let value = value.as_str().context("Invalid attachment upload header")?;
            if name.eq_ignore_ascii_case("content-length") {
                ensure!(value == prompt.len().to_string(), "Attachment upload length mismatch");
            } else {
                put = put.header(name, value);
            }
        }
        let response = put
            .body(prompt.to_owned())
            .send()
            .await
            .map_err(|_| anyhow::anyhow!("Grok Bot attachment PUT transport failed"))?;
        ensure!(
            response.status().is_success(),
            "Grok Bot attachment PUT returned HTTP {}",
            response.status().as_u16()
        );
        let complete = self
            .unary("CompleteGrokBotAttachmentUpload", json!({"uploadToken":token}), ctx)
            .await?;
        ensure!(
            complete["refusal"].is_null()
                || complete["refusal"] == 0
                || complete["refusal"] == "GROK_BOT_ATTACHMENT_UPLOAD_REFUSAL_UNSPECIFIED",
            "Grok Bot attachment completion refused: {}",
            complete["refusal"]
        );
        let alias = complete["alias"]
            .as_str()
            .filter(|s| !s.is_empty() && s.len() <= 4096 && !s.chars().any(char::is_control))
            .context("Missing or invalid Grok Bot attachment alias")?;
        Ok(alias.to_owned())
    }
}
