use std::collections::BTreeMap;

use anyhow::{Result, bail};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::required_string;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ToolKind {
    Function,
    Custom,
    Search,
}

impl ToolKind {
    fn label(self) -> &'static str {
        match self {
            Self::Function => "function",
            Self::Custom => "custom",
            Self::Search => "tool_search",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct ToolBinding {
    pub name: String,
    pub namespace: Option<String>,
    pub kind: ToolKind,
}

impl ToolBinding {
    fn wire_name(&self) -> String {
        if self.kind == ToolKind::Function && self.namespace.is_none() {
            return self.name.clone();
        }
        let identity = json!([self.kind.label(), self.namespace, self.name]).to_string();
        // Stable across history, tool discovery, and turns. Fits the usual
        // 64-byte upstream function-name limit without ambiguous truncation.
        format!("sf_{}", &format!("{:x}", Sha256::digest(identity.as_bytes()))[..60])
    }
}

#[derive(Default)]
pub(super) struct ToolRegistry {
    pub bindings: BTreeMap<String, ToolBinding>,
    definitions: BTreeMap<String, Value>,
}

impl ToolRegistry {
    fn bind(&mut self, binding: ToolBinding) -> Result<String> {
        let wire = binding.wire_name();
        if self
            .bindings
            .get(&wire)
            .is_some_and(|previous| previous != &binding)
        {
            bail!("Responses tool wire-name collision");
        }
        self.bindings.insert(wire.clone(), binding);
        Ok(wire)
    }

    pub fn declare(
        &mut self,
        tool: &Value,
        namespace: Option<&Value>,
        loaded: bool,
        out: &mut Vec<Value>,
    ) -> Result<()> {
        let kind = tool
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("function");
        if kind == "namespace" {
            if namespace.is_some() {
                bail!("nested tool namespaces are unsupported");
            }
            required_string(tool, "name")?;
            for child in tool
                .get("tools")
                .and_then(Value::as_array)
                .ok_or_else(|| anyhow::anyhow!("namespace.tools must be an array"))?
            {
                self.declare(child, Some(tool), loaded, out)?;
            }
            return Ok(());
        }
        let kind = match kind {
            "function" => ToolKind::Function,
            "custom" => ToolKind::Custom,
            "tool_search" if namespace.is_none() && tool["execution"] == "client" => {
                ToolKind::Search
            },
            _ if namespace.is_some() => bail!("namespaces support only function/custom tools"),
            _ => {
                out.push(tool.clone());
                return Ok(());
            },
        };
        let binding = ToolBinding {
            name: if kind == ToolKind::Search {
                "tool_search"
            } else {
                required_string(tool, "name")?
            }
            .into(),
            namespace: namespace
                .map(|ns| required_string(ns, "name").map(str::to_string))
                .transpose()?,
            kind,
        };
        let wire = self.bind(binding.clone())?;
        let mut normalized = tool.clone();
        normalized["type"] = json!("function");
        normalized["name"] = json!(wire);
        let object = normalized.as_object_mut().expect("tool definition");
        object.remove("defer_loading");
        object.remove("execution");
        let mut description = Vec::new();
        if binding.kind != ToolKind::Function || binding.namespace.is_some() {
            let original_name = binding
                .namespace
                .as_ref()
                .map(|ns| format!("{ns}.{}", binding.name))
                .unwrap_or_else(|| binding.name.clone());
            description.push(format!("Original client tool: {original_name}"));
        }
        if let Some(namespace) = namespace {
            description.push(format!(
                "Namespace {}: {}",
                binding.namespace.as_deref().unwrap_or_default(),
                namespace
                    .get("description")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
            ));
        }
        if let Some(text) = tool.get("description").and_then(Value::as_str) {
            description.push(text.to_string());
        }
        if kind == ToolKind::Custom {
            description.push(
                "Pass the tool's exact raw text in the input string. Do not add JSON, Markdown \
                 fences, or explanations inside that string unless the tool itself requests them."
                    .into(),
            );
            if let Some(format) = tool.get("format") {
                description.push(format!("Required raw-text format: {format}"));
            }
            normalized.as_object_mut().expect("tool").remove("format");
            normalized["parameters"] = json!({"type":"object", "properties":{"input":{"type":"string"}},
                "required":["input"], "additionalProperties":false});
            normalized["strict"] = json!(true);
        }
        if !description.is_empty() {
            normalized["description"] = json!(description.join("\n\n"));
        }
        if let Some(previous) = self.definitions.get(&wire) {
            if previous != &normalized {
                bail!("conflicting definitions for Responses tool {}", binding.name);
            }
        } else {
            self.definitions.insert(wire.clone(), normalized.clone());
        }
        if (loaded || tool["defer_loading"] != true) && !out.iter().any(|tool| tool["name"] == wire)
        {
            out.push(normalized);
        }
        Ok(())
    }

    pub fn history_name(&mut self, item: &Value, kind: ToolKind) -> Result<String> {
        self.bind(ToolBinding {
            name: required_string(item, "name")?.into(),
            namespace: item
                .get("namespace")
                .filter(|value| !value.is_null())
                .map(|value| {
                    value
                        .as_str()
                        .map(str::to_string)
                        .ok_or_else(|| anyhow::anyhow!("namespace must be a string"))
                })
                .transpose()?,
            kind,
        })
    }

    pub fn search_history_name(&mut self) -> Result<String> {
        self.bind(ToolBinding {
            name: "tool_search".into(),
            namespace: None,
            kind: ToolKind::Search,
        })
    }

    pub fn lower_choice(&self, choice: &mut Value) -> Result<()> {
        let kind = match choice["type"].as_str() {
            Some("function") => ToolKind::Function,
            Some("custom") => ToolKind::Custom,
            Some("tool_search") if self.count_kind(ToolKind::Search) != 0 => ToolKind::Search,
            Some("allowed_tools") => {
                if let Some(tools) = choice.get_mut("tools").and_then(Value::as_array_mut) {
                    for tool in tools {
                        self.lower_choice(tool)?;
                    }
                }
                return Ok(());
            },
            _ => return Ok(()),
        };
        let name =
            if kind == ToolKind::Search { "tool_search" } else { required_string(choice, "name")? };
        let namespace = choice.get("namespace").and_then(Value::as_str);
        let wire = self
            .bindings
            .iter()
            .find(|(_, binding)| {
                binding.kind == kind
                    && binding.name == name
                    && binding.namespace.as_deref() == namespace
            })
            .map(|(wire, _)| wire.clone())
            .ok_or_else(|| anyhow::anyhow!("tool_choice refers to an undeclared Responses tool"))?;
        *choice = json!({"type":"function","name":wire});
        Ok(())
    }

    pub fn count_namespaced(&self) -> usize {
        self.bindings
            .values()
            .filter(|tool| tool.namespace.is_some())
            .count()
    }
    pub fn count_kind(&self, kind: ToolKind) -> usize {
        self.bindings
            .values()
            .filter(|tool| tool.kind == kind)
            .count()
    }
    pub fn needs_restore(&self) -> bool {
        self.bindings
            .values()
            .any(|tool| tool.kind != ToolKind::Function || tool.namespace.is_some())
    }
}
