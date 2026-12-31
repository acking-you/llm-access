//! Validate function arguments without materializing a second JSON tree.
//! Consumers disagree about which occurrence of a duplicate key wins.

use std::{collections::HashSet, fmt};

use serde::de::{self, Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};

pub(super) fn valid(input: &str) -> bool {
    input.trim_start().starts_with('{') && serde_json::from_str::<Checked>(input).is_ok()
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
