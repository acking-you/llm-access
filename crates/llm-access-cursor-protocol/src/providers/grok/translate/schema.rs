//! Lower JSON Schema regex character classes to Grok's Unicode scalar domain.
//!
//! Grok Build forwards function parameters unchanged (upstream 2bdd1d6a,
//! sampling-types/conversation/responses.rs). Foreign clients can additionally
//! express UTF-16 validity using a negated surrogate class. Grok rejects those
//! code points in a regex, although every string on our UTF-8 wire already
//! excludes them. Express that class as any scalar, without deleting
//! constraints.

use serde_json::Value;

pub(super) fn normalize_patterns(schema: &mut Value) -> bool {
    let Some(object) = schema.as_object_mut() else {
        return false;
    };
    let mut changed = false;
    if let Some(Value::String(pattern)) = object.get_mut("pattern") {
        let normalized = scalar_pattern(pattern);
        if normalized != *pattern {
            *pattern = normalized;
            changed = true;
        }
    }
    // Visit schema positions only. Examples, defaults, enum values, and tool
    // arguments can contain objects named `pattern` and must remain verbatim.
    for keyword in ["properties", "patternProperties", "$defs", "definitions", "dependentSchemas"] {
        if let Some(Value::Object(schemas)) = object.get_mut(keyword) {
            for child in schemas.values_mut() {
                changed |= normalize_patterns(child);
            }
        }
    }
    for keyword in ["allOf", "anyOf", "oneOf", "prefixItems"] {
        if let Some(Value::Array(schemas)) = object.get_mut(keyword) {
            for child in schemas {
                changed |= normalize_patterns(child);
            }
        }
    }
    for keyword in [
        "items",
        "additionalItems",
        "contains",
        "additionalProperties",
        "unevaluatedProperties",
        "unevaluatedItems",
        "propertyNames",
        "not",
        "if",
        "then",
        "else",
        "contentSchema",
    ] {
        if let Some(child) = object.get_mut(keyword) {
            if let Value::Array(children) = child {
                for child in children {
                    changed |= normalize_patterns(child);
                }
            } else {
                changed |= normalize_patterns(child);
            }
        }
    }
    changed
}

fn scalar_pattern(pattern: &str) -> String {
    const SURROGATES: &str = r"[^\uD800-\uDFFF]";
    let mut result = String::with_capacity(pattern.len());
    let mut rest = pattern;
    let mut in_class = false;
    while !rest.is_empty() {
        if !in_class
            && rest.get(..SURROGATES.len()).is_some_and(|s| {
                s.starts_with(r"[^\u") && s.contains(r"-\u") && s.eq_ignore_ascii_case(SURROGATES)
            })
        {
            // Unlike `.`, this also matches newlines. Keep anchors and
            // quantifiers intact, including when embedded in a larger regex.
            result.push_str(r"[\s\S]");
            rest = &rest[SURROGATES.len()..];
            continue;
        }
        let ch = rest.chars().next().expect("nonempty pattern");
        rest = &rest[ch.len_utf8()..];
        result.push(ch);
        if ch == '\\' {
            if let Some(escaped) = rest.chars().next() {
                result.push(escaped);
                rest = &rest[escaped.len_utf8()..];
            }
        } else if ch == '[' {
            in_class = true;
        } else if ch == ']' {
            in_class = false;
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn scalar_class_preserves_bounds_newlines_and_unicode() {
        let pattern = scalar_pattern(r"^prefix:[^\ud800-\udfff]{1,3}$");
        let regex = regex_lite::Regex::new(&pattern).unwrap();
        for valid in ["prefix:a", "prefix:中", "prefix:😀", "prefix:\n", "prefix:a😀中"] {
            assert!(regex.is_match(valid), "{valid:?}");
        }
        for invalid in ["prefix:", "prefix:abcd", "other:a"] {
            assert!(!regex.is_match(invalid), "{invalid:?}");
        }
        assert_eq!(scalar_pattern(&pattern), pattern);
    }

    #[test]
    fn unrelated_and_escaped_patterns_are_preserved() {
        for pattern in [
            r"^[a-z]+$",
            r"^[^\\uD800-\\uDFFF]*$",
            r"\[^\uD800-\uDFFF]",
            r"[a[^\uD800-\uDFFF]]",
            r"[^\uD800-\uDBFF]",
            r"[\uD800-\uDFFF]",
            r"[^\UD800-\UDFFF]",
            r"^中.*😀$",
        ] {
            assert_eq!(scalar_pattern(pattern), pattern);
        }
    }

    #[test]
    fn schema_walk_keeps_data_and_other_constraints_intact() {
        let constraint = json!({"pattern":r"^[^\uD800-\uDFFF]*$"});
        let mut schema = json!({
            "type":"object", "required":["path"], "additionalProperties":false,
            "properties":{"path":{"type":"string","allOf":[{"minLength":1},constraint]}},
            "$defs":{"nested":{"items":{"anyOf":[constraint,{"type":"null"}]}}},
            "examples":[constraint], "default":constraint, "enum":[constraint]
        });
        let mut expected = schema.clone();
        expected["properties"]["path"]["allOf"][1]["pattern"] = json!(r"^[\s\S]*$");
        expected["$defs"]["nested"]["items"]["anyOf"][0]["pattern"] = json!(r"^[\s\S]*$");
        assert!(normalize_patterns(&mut schema));
        assert_eq!(schema, expected);
        assert!(!normalize_patterns(&mut schema));
    }
}
