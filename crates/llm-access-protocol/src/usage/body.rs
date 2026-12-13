//! Shared UTF-8 diagnostic bodies with the existing string wire contract.

use std::{fmt, ops::Deref};

use bytes::Bytes;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// A complete diagnostic body. Clones share the HTTP allocation instead of
/// copying multi-megabyte requests into each usage field and queue entry.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct UsageBody(Bytes);

impl UsageBody {
    /// Retain valid UTF-8 bytes directly. Invalid input keeps the previous
    /// diagnostic behavior of replacing invalid UTF-8 sequences.
    pub fn from_bytes(bytes: Bytes) -> Self {
        match std::str::from_utf8(&bytes) {
            Ok(_) => Self(bytes),
            Err(_) => Self::from(String::from_utf8_lossy(&bytes).into_owned()),
        }
    }
}

impl From<String> for UsageBody {
    fn from(value: String) -> Self {
        Self(Bytes::from(value))
    }
}

impl From<&str> for UsageBody {
    fn from(value: &str) -> Self {
        Self(Bytes::copy_from_slice(value.as_bytes()))
    }
}

impl Deref for UsageBody {
    type Target = str;

    fn deref(&self) -> &str {
        // SAFETY: all constructors validate UTF-8, and the private immutable
        // bytes cannot subsequently be changed.
        unsafe { std::str::from_utf8_unchecked(&self.0) }
    }
}

impl fmt::Debug for UsageBody {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&**self, f)
    }
}

impl Serialize for UsageBody {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self)
    }
}

impl<'de> Deserialize<'de> for UsageBody {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer).map(Self::from)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capture_and_clone_share_the_http_buffer_and_keep_string_json() {
        let bytes = Bytes::from("日志 body ".repeat(1024));
        let body = UsageBody::from_bytes(bytes.clone());
        let duplicate = body.clone();
        assert_eq!(bytes.as_ptr(), body.as_ptr());
        assert_eq!(body.as_ptr(), duplicate.as_ptr());
        let encoded = serde_json::to_vec(&body).expect("serialize shared body");
        assert_eq!(encoded, serde_json::to_vec(&*body).expect("serialize legacy string"));
        assert_eq!(
            serde_json::from_slice::<UsageBody>(&encoded).expect("decode shared body"),
            body
        );
    }

    #[test]
    fn invalid_utf8_keeps_lossy_diagnostic_semantics() {
        let body = UsageBody::from_bytes(Bytes::from_static(b"before\xffafter"));
        assert_eq!(&*body, "before\u{fffd}after");
    }
}
