//! Validate function arguments without materializing a second JSON tree.
//! Consumers disagree about which occurrence of a duplicate key wins.

use std::{collections::HashSet, fmt};

use serde::de::{self, Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};

/// Some producers encode the final argument string twice. Peel at most one
/// extra JSON string envelope, only after the complete stream was confirmed.
/// No empty defaults, repairs or partial execution. Never include wire bytes
/// in an error, even if the JSON decoder returns a detailed message.
pub(super) fn validate(input: &mut String) -> anyhow::Result<()> {
    let bad = |reason| {
        anyhow::anyhow!(
            "CreateResponse function arguments are not an unambiguous JSON object ({reason})"
        )
    };
    let unwrapped = if input.trim_start().starts_with('"') {
        Some(serde_json::from_str::<String>(input).map_err(|_| bad("invalid_string"))?)
    } else {
        None
    };
    let value = unwrapped.as_deref().unwrap_or(input).trim();
    if value.is_empty() {
        return Err(bad("missing"));
    }
    if !value.starts_with('{') {
        return Err(bad("not_object"));
    }
    if let Err(err) = serde_json::from_str::<Checked>(value) {
        let reason = if err.is_eof() {
            "incomplete"
        } else if err.is_data() {
            "duplicate_or_budget"
        } else {
            "invalid_json"
        };
        return Err(bad(reason));
    }
    if let Some(valid) = unwrapped {
        *input = valid;
    }
    Ok(())
}

struct Checked;

impl<'de> Deserialize<'de> for Checked {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_any(Checked)
    }
}

impl<'de> Visitor<'de> for Checked {
    type Value = Self;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a JSON value with unique object keys")
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self, A::Error> {
        let mut names = HashSet::new();
        while let Some(key) = map.next_key::<String>()? {
            if names.len() >= 65_536 || !names.insert(key) {
                return Err(de::Error::custom("too many or repeated function argument keys"));
            }
            map.next_value::<Checked>()?;
        }
        Ok(self)
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self, A::Error> {
        while seq.next_element::<Checked>()?.is_some() {}
        Ok(self)
    }
    fn visit_str<E: de::Error>(self, _: &str) -> Result<Self, E> {
        Ok(self)
    }
    fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self, E> {
        Ok(self)
    }
    fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self, E> {
        Ok(self)
    }
    fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self, E> {
        Ok(self)
    }
    fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self, E> {
        Ok(self)
    }
    fn visit_unit<E: de::Error>(self) -> Result<Self, E> {
        Ok(self)
    }
}

#[test]
fn validates_json_object_keys_in_nested_arrays_after_unescaping() {
    let valid = |s: &str| validate(&mut s.to_string()).is_ok();
    for input in [
        r#"{"a":1,"a":2}"#,
        r#"{"data":[{"x":1,"\u0078":2}]}"#,
        r#"{"a":invalid}"#,
        "[]",
        "null",
        "{}",
    ] {
        assert_eq!(valid(input), input == "{}");
    }
    assert!(valid(r#"{"a":[{"a":"文本"},{"a":null},true,1,2.0,-3]}"#));
}

#[test]
fn only_one_complete_json_envelope_can_be_unwrapped() {
    let raw = r#"{"path":"文档","s":"{\"a\":1}"}"#;
    let encode = |s: &str| serde_json::to_string(s).expect("JSON string");
    let mut wire = encode(raw);
    validate(&mut wire).expect("one unambiguous object");
    assert_eq!(wire, raw);
    for mut value in [
        encode(&encode(raw)),
        encode("[]"),
        encode(r#"{"q":1,"q":2}"#),
        encode(r#"{"partial":"#),
        encode(r#"{"safe":true}{}"#),
        String::new(),
    ] {
        let original = value.clone();
        assert!(validate(&mut value).is_err());
        assert_eq!(value, original);
    }
}
