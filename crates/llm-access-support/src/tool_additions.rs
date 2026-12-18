//! Resolve Messages system tool additions for providers with a single tool
//! catalog.

use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
};

use anyhow::{bail, ensure, Context, Result};
use serde::de::DeserializeOwned;
use serde_json::Value;

/// Current catalog plus the tools explicitly offered in system turns.
pub struct Catalog<'a, T: Clone> {
    /// Borrow the original declarations unless an inline definition changes
    /// them.
    pub tools: Cow<'a, [T]>,
    /// Includes deferred tools re-offered by name.
    pub loaded: HashSet<String>,
}

/// Apply only protocol blocks in system turns. Never inspect tool arguments or
/// results. References can activate a deferred declaration, but cannot invent
/// one.
pub fn resolve<'a, 'm, T: Clone + DeserializeOwned>(
    declared: &'a [T],
    messages: impl IntoIterator<Item = (&'m str, &'m Value)>,
    name: fn(&T) -> &str,
) -> Result<Catalog<'a, T>> {
    let mut tools = Cow::Borrowed(declared);
    let mut positions = HashMap::new();
    let mut loaded = HashSet::new();
    for (index, (role, content)) in messages.into_iter().enumerate() {
        if role != "system" {
            continue;
        }
        for (block_index, block) in content.as_array().into_iter().flatten().enumerate() {
            if block["type"] != "tool_addition" {
                continue;
            }
            if positions.is_empty() {
                positions.extend(
                    tools
                        .iter()
                        .enumerate()
                        .map(|(i, t)| (name(t).to_owned(), i)),
                );
            }
            let tool = &block["tool"];
            let declaration = match tool["type"].as_str() {
                Some("tool_reference") => None,
                Some("tool_definition") => Some(&tool["definition"]),
                _ => bail!(
                    "message {index} system block {block_index} has unsupported tool_addition \
                     target"
                ),
            };
            let key = declaration.unwrap_or(tool)["name"]
                .as_str()
                .filter(|s| !s.trim().is_empty())
                .with_context(|| {
                    format!("message {index} system block {block_index} has invalid tool name")
                })?;
            if let Some(definition) = declaration {
                ensure!(
                    matches!(definition.get("type"), None | Some(Value::Null))
                        || definition["type"] == "custom",
                    "unsupported inline tool type"
                );
                ensure!(
                    definition["input_schema"].is_object(),
                    "inline tool requires input_schema"
                );
                let value = T::deserialize(definition).context("invalid inline tool definition")?;
                if let Some(existing) = positions.get(key).and_then(|i| tools.to_mut().get_mut(*i))
                {
                    *existing = value;
                } else {
                    positions.insert(key.to_owned(), tools.len());
                    tools.to_mut().push(value);
                }
            } else {
                ensure!(
                    positions.contains_key(key),
                    "message {index} system block {block_index} references an undeclared tool"
                );
            }
            loaded.insert(key.to_owned());
        }
    }
    Ok(Catalog {
        tools,
        loaded,
    })
}
