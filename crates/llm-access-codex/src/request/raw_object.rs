//! Edit protocol metadata while borrowing the large, unchanged JSON payload.

use std::collections::BTreeMap;

use serde::Serialize;
use serde_json::{value::RawValue, Value};

#[derive(Serialize)]
pub(super) struct RawObject<'a>(BTreeMap<String, RawFragment<'a>>);

#[derive(Serialize)]
#[serde(untagged)]
pub(super) enum RawFragment<'a> {
    Borrowed(&'a RawValue),
    Owned(Box<RawValue>),
    Object(RawObject<'a>),
    Array(Vec<RawFragment<'a>>),
}

impl RawFragment<'_> {
    fn encoded_len(&self) -> usize {
        match self {
            Self::Borrowed(value) => value.get().len(),
            Self::Owned(value) => value.get().len(),
            Self::Object(value) => value.encoded_len(),
            Self::Array(values) => {
                2 + values.iter().map(Self::encoded_len).sum::<usize>()
                    + values.len().saturating_sub(1)
            },
        }
    }
}

impl<'a> RawObject<'a> {
    fn encoded_len(&self) -> usize {
        2 + self
            .0
            .iter()
            .map(|(key, value)| {
                // Only object keys are small materialized strings. Payloads stay
                // borrowed and already contain their valid JSON representation.
                serde_json::to_vec(key).expect("JSON object key").len() + 1 + value.encoded_len()
            })
            .sum::<usize>()
            + self.0.len().saturating_sub(1)
    }

    pub(super) fn encode(&self) -> serde_json::Result<Vec<u8>> {
        let mut output = Vec::with_capacity(self.encoded_len());
        serde_json::to_writer(&mut output, self)?;
        Ok(output)
    }

    pub(super) fn parse(bytes: &'a [u8]) -> serde_json::Result<Self> {
        let fields: BTreeMap<String, &'a RawValue> = serde_json::from_slice(bytes)?;
        Ok(Self(
            fields
                .into_iter()
                .map(|(key, value)| (key, RawFragment::Borrowed(value)))
                .collect(),
        ))
    }

    pub(super) fn get(&self, key: &str) -> Option<&RawValue> {
        match self.0.get(key)? {
            RawFragment::Borrowed(value) => Some(value),
            RawFragment::Owned(value) => Some(value),
            _ => None,
        }
    }

    /// Borrow an untouched source field so a nested edit can retain the source
    /// lifetime instead of serializing another complete array into memory.
    pub(super) fn original(&self, key: &str) -> Option<&'a RawValue> {
        match self.0.get(key)? {
            RawFragment::Borrowed(value) => Some(value),
            _ => None,
        }
    }

    pub(super) fn value(&self, key: &str) -> serde_json::Result<Option<Value>> {
        if let Some(raw) = self.get(key) {
            serde_json::from_str(raw.get()).map(Some)
        } else {
            self.0.get(key).map(serde_json::to_value).transpose()
        }
    }

    pub(super) fn set(&mut self, key: &str, value: &impl Serialize) -> serde_json::Result<()> {
        self.0
            .insert(key.to_string(), RawFragment::Owned(serde_json::value::to_raw_value(value)?));
        Ok(())
    }

    pub(super) fn remove(&mut self, key: &str) -> bool {
        self.0.remove(key).is_some()
    }

    pub(super) fn set_array(&mut self, key: &str, values: Vec<RawFragment<'a>>) {
        self.0.insert(key.to_string(), RawFragment::Array(values));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn edits_preserve_opaque_json_without_materializing_it() {
        let body = br#"{"input":[{"text":"escaped \\ \" \u4e2d\n","opaque":[null,true,1.25]}],"service_tier":"fast"}"#;
        let mut root = RawObject::parse(body).expect("object");
        let raw = root.get("input").expect("input").get();
        assert!(raw.as_ptr() >= body.as_ptr());
        assert!((raw.as_ptr() as usize) + raw.len() <= body.as_ptr() as usize + body.len());
        root.set("service_tier", &"priority").expect("edit");
        let actual: Value = serde_json::from_slice(&root.encode().expect("encode")).expect("json");
        let mut expected: Value = serde_json::from_slice(body).expect("json");
        expected["service_tier"] = Value::String("priority".into());
        assert_eq!(actual, expected);
        let encoded = root.encode().expect("exact-size encode");
        assert_eq!(encoded.len(), root.encoded_len());
        assert_eq!(encoded.len(), encoded.capacity());
    }

    #[test]
    fn duplicate_fields_follow_object_semantics_and_invalid_json_is_rejected() {
        let root = RawObject::parse(br#"{"store":true,"store":false}"#).expect("object");
        assert_eq!(root.value("store").expect("store"), Some(Value::Bool(false)));
        for invalid in [b"[]".as_slice(), br#"{"input":[}"#, br#"{"input":"\x"}"#] {
            assert!(RawObject::parse(invalid).is_err());
        }
    }
}
