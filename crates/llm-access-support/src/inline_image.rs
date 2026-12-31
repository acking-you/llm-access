//! Inline attachments shared by the Responses bridge and the Kiro compiler.

/// Normalize data-URI spelling for a Messages image block. Leave decoding
/// and pixel budgets to the provider after history reconciliation. This
/// function never resolves remote URLs or includes payloads in errors.
pub fn messages_image(url: &str) -> Result<serde_json::Value, &'static str> {
    let (meta, data) = url
        .get(5..)
        .filter(|_| {
            url.get(..5)
                .is_some_and(|s| s.eq_ignore_ascii_case("data:"))
        })
        .and_then(|s| s.split_once(','))
        .ok_or("expected an inline image data URI")?;
    if meta.len() > 256 || data.is_empty() || data.len() > 15 * 1024 * 1024 {
        return Err("invalid inline image length");
    }
    let (media, encoding) = meta.rsplit_once(';').ok_or("missing base64 encoding")?;
    let mut parts = media.split(';');
    let mime = parts.next().unwrap_or_default().to_ascii_lowercase();
    if !encoding.eq_ignore_ascii_case("base64")
        || !parts.all(|p| p.contains('='))
        || !matches!(
            mime.as_str(),
            "image/png" | "image/jpeg" | "image/jpg" | "image/gif" | "image/webp"
        )
    {
        return Err("unsupported inline image type or encoding");
    }
    let mime = if mime == "image/jpg" { "image/jpeg" } else { mime.as_str() };
    Ok(serde_json::json!({
        "type": "image",
        "source": {"type": "base64", "media_type": mime, "data": data}
    }))
}
