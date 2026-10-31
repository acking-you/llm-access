//! Bounded classifier evidence, ported from Kiro IDE 1.4.62's h2p/uDs/y2p/A2p.
//! Limits count Unicode code points (the IDE's cE), not UTF-8 bytes/tokens.
use serde::Serialize;
use serde_json::{json, Value};

pub(super) const TOTAL_LIMIT: usize = 200_000;
const ACTION_LIMIT: usize = 40_000;
const SHARE: usize = 80_000;
const MESSAGE_LIMIT: usize = 20_000;
const SMALL_TOOL_LIMIT: usize = 4_000;
const WRITE_LIMIT: usize = 20_000;

#[derive(Clone, Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Trim {
    dropped_user_messages: usize,
    dropped_tool_calls: usize,
    truncated_tool_calls: usize,
    truncated_user_messages: usize,
}
#[derive(Clone, Debug, Serialize)]
pub(super) struct Evidence {
    pub chars: usize,
    pub user_slice_tokens: usize,
    pub trim: Trim,
}
pub(super) struct Prepared {
    pub text: String,
    pub evidence: Evidence,
}
#[derive(Clone)]
struct Line {
    text: String,
    chars: usize,
    truncated: bool,
}
#[derive(Clone)]
enum Row {
    User(String),
    Tool { name: String, args: Value, write: bool },
}
fn chars(s: &str) -> usize {
    s.chars().count()
}
fn omitted(count: usize) -> String {
    format!("<{count} chars omitted>")
}
fn prefix(text: &str, count: usize) -> String {
    text.chars().take(count).collect()
}
fn line(value: Value, limit: usize) -> Option<Line> {
    let text = value.to_string();
    let chars = chars(&text);
    (chars <= limit).then_some(Line {
        text,
        chars,
        truncated: false,
    })
}
fn args(value: &Value) -> Value {
    let mut value = value.clone();
    if let Some(map) = value.as_object_mut() {
        map.remove("__tool_use_purpose");
    }
    value
}
fn small_args(value: &Value) -> Value {
    let mut out = serde_json::Map::new();
    for (key, value) in value.as_object().into_iter().flatten() {
        let shortened = if let Some(text) = value.as_str() {
            let length = chars(text);
            if length <= 200 {
                value.clone()
            } else {
                json!(format!("{} {}", prefix(text, 200), omitted(length - 200)))
            }
        } else {
            let length = chars(&value.to_string());
            if length <= 200 {
                value.clone()
            } else {
                json!(omitted(length))
            }
        };
        out.insert(key.clone(), shortened);
    }
    Value::Object(out)
}
fn user_line(text: &str) -> Line {
    if let Some(line) = line(json!({"user":text}), MESSAGE_LIMIT) {
        return line;
    }
    let length = chars(text);
    let make = |count| {
        line(
            json!({"user":format!("{} {}", prefix(text, count), omitted(length - count))}),
            usize::MAX,
        )
        .expect("unbounded line")
    };
    let (mut low, mut high) = (0, length);
    while low < high {
        let middle = (low + high).div_ceil(2);
        if make(middle).chars <= MESSAGE_LIMIT {
            low = middle;
        } else {
            high = middle - 1;
        }
    }
    let mut result = make(low);
    result.truncated = true;
    result
}
fn write_args(value: &Value, limit: usize) -> Option<Value> {
    let map = value.as_object()?;
    let key = ["newStr", "content", "text"]
        .into_iter()
        .find(|key| map.get(*key).is_some_and(Value::is_string))
        .or_else(|| {
            map.iter()
                .filter_map(|(key, value)| {
                    value
                        .as_str()
                        .map(|s| (key.as_str(), s.encode_utf16().count()))
                })
                .fold(None, |best: Option<(&str, usize)>, pair| {
                    if best.is_none_or(|(_, len)| pair.1 > len) {
                        Some(pair)
                    } else {
                        best
                    }
                })
                .map(|(key, _)| key)
        })?;
    let text = map[key].as_str()?;
    let length = chars(text);
    let mut result = small_args(value);
    result[key] = json!("");
    let overhead = chars(&json!({"tool_call":"","arguments":result}).to_string());
    let mut keep = length.min(limit.saturating_sub(overhead + chars(&omitted(length)) + 64));
    while keep > 0 {
        result[key] = if keep >= length {
            json!(text)
        } else {
            json!(format!("{} {}", prefix(text, keep), omitted(length - keep)))
        };
        if chars(&json!({"tool_call":"","arguments":result}).to_string())
            <= limit.saturating_sub(64)
        {
            return Some(result);
        }
        keep = keep.saturating_sub(64.max(keep / 8));
    }
    None
}
fn tool_line(name: &str, value: &Value, write: bool, limit: usize) -> Option<Line> {
    if write {
        if let Some(line) = line(json!({"tool_call":name,"arguments":value}), limit) {
            return Some(line);
        }
        if let Some(shortened) = write_args(value, limit) {
            if let Some(mut line) = line(json!({"tool_call":name,"arguments":shortened}), limit) {
                line.truncated = true;
                return Some(line);
            }
        }
    }
    if let Some(line) = line(json!({"tool_call":name,"arguments":value}), SMALL_TOOL_LIMIT) {
        return Some(line);
    }
    let mut result =
        line(json!({"tool_call":name,"arguments":small_args(value)}), SMALL_TOOL_LIMIT)?;
    result.truncated = true;
    Some(result)
}
fn note(users: usize, tools: usize, siblings: usize) -> String {
    let noun = |n, s: &str| format!("{n} {s}{}", if n == 1 { "" } else { "s" });
    let mut text = format!(
        "{} and {} are not shown",
        noun(users, "oldest user message"),
        noun(tools, "earlier tool call")
    );
    if siblings > 0 {
        text.push_str(&format!(
            "; {} proposed in this step {} not shown",
            noun(siblings, "other call"),
            if siblings == 1 { "is" } else { "are" }
        ));
    }
    json!({"note":text}).to_string()
}
struct Selection {
    kept_users: usize,
    user_chars: usize,
    tools: Vec<Option<Line>>,
    dropped: usize,
    tool_chars: usize,
}
fn select(rows: &[Row], rendered: &[Option<Line>], budget: usize, tool_share: usize) -> Selection {
    let users: Vec<_> = rows
        .iter()
        .enumerate()
        .filter(|(_, r)| matches!(r, Row::User(_)))
        .map(|(i, _)| i)
        .collect();
    let tools: Vec<_> = rows
        .iter()
        .enumerate()
        .filter(|(_, r)| matches!(r, Row::Tool { .. }))
        .map(|(i, _)| i)
        .collect();
    let keep_users = |limit| {
        let (mut kept, mut used) = (0, 0);
        for &i in users.iter().rev() {
            let needed = rendered[i].as_ref().expect("user line").chars + 1;
            if used + needed > limit {
                break;
            }
            used += needed;
            kept += 1;
        }
        (kept, used)
    };
    let keep_tools = |limit: usize| {
        let (mut remaining, mut used, mut dropped) = (limit, 0, 0);
        let mut kept = vec![None; rows.len()];
        for (position, &i) in tools.iter().enumerate().rev() {
            let Some(mut output) = rendered[i].clone() else {
                dropped += 1;
                continue;
            };
            if output.chars + 1 > remaining {
                let refitted = match &rows[i] {
                    Row::Tool {
                        name,
                        args,
                        write: true,
                    } => tool_line(name, args, true, WRITE_LIMIT.min(remaining.saturating_sub(1))),
                    _ => None,
                };
                if let Some(refitted) = refitted.filter(|line| line.chars < remaining) {
                    output = refitted;
                } else {
                    dropped += position + 1;
                    break;
                }
            }
            remaining -= output.chars + 1;
            used += output.chars + 1;
            kept[i] = Some(output);
        }
        (kept, dropped, used)
    };
    let total = budget.min(SHARE + tool_share);
    let (_, user_chars) = keep_users(total.min(SHARE));
    let (_, _, tool_chars) = keep_tools(total.saturating_sub(user_chars).min(tool_share));
    let (_, expanded_users) = keep_users(
        total
            .saturating_sub(tool_chars)
            .min(user_chars + tool_share.saturating_sub(tool_chars)),
    );
    let (tools, dropped, tool_chars) = keep_tools(total.saturating_sub(expanded_users));
    let (kept_users, user_chars) = keep_users(total.saturating_sub(tool_chars));
    Selection {
        kept_users,
        user_chars,
        tools,
        dropped,
        tool_chars,
    }
}
fn history(
    rows: &[Row],
    budget: usize,
    tool_share: usize,
    dropped_siblings: usize,
) -> (Vec<String>, Option<String>, Evidence) {
    let rendered: Vec<_> = rows
        .iter()
        .map(|row| match row {
            Row::User(s) => Some(user_line(s)),
            Row::Tool {
                name,
                args,
                write,
            } => tool_line(name, args, *write, WRITE_LIMIT),
        })
        .collect();
    let users = rows
        .iter()
        .filter(|row| matches!(row, Row::User(_)))
        .count();
    let tools = rows.len() - users;
    let mut selected = select(rows, &rendered, budget, tool_share);
    let mut omission = None;
    if selected.kept_users < users || selected.dropped > 0 || dropped_siblings > 0 {
        let reserved = chars(&note(users.max(2), tools.max(2), dropped_siblings)) + 1;
        selected = select(rows, &rendered, budget.saturating_sub(reserved), tool_share);
        omission = Some(note(users - selected.kept_users, selected.dropped, dropped_siblings));
    }
    let mut trim = Trim {
        dropped_user_messages: users - selected.kept_users,
        dropped_tool_calls: selected.dropped,
        ..Trim::default()
    };
    let (mut seen_users, mut lines) = (0, Vec::new());
    for (i, row) in rows.iter().enumerate() {
        let output = if matches!(row, Row::User(_)) {
            seen_users += 1;
            if seen_users <= trim.dropped_user_messages {
                continue;
            }
            rendered[i].as_ref()
        } else {
            selected.tools[i].as_ref()
        };
        if let Some(output) = output {
            if output.truncated {
                if matches!(row, Row::User(_)) {
                    trim.truncated_user_messages += 1;
                } else {
                    trim.truncated_tool_calls += 1;
                }
            }
            lines.push(output.text.clone());
        }
    }
    (lines, omission, Evidence {
        chars: selected.user_chars + selected.tool_chars,
        user_slice_tokens: selected.user_chars.div_ceil(4),
        trim,
    })
}
fn siblings(tools: &[Value], id: &str) -> (Vec<String>, usize, usize, usize) {
    let outputs:Vec<_>=tools.iter().filter(|tool|tool["id"]!=id).map(|tool| {
        let value=args(&tool["input"]);
        line(json!({"proposed_in_same_step":tool["name"],"arguments":value}),SMALL_TOOL_LIMIT).or_else(|| {
            let mut line=line(json!({"proposed_in_same_step":tool["name"],"arguments":small_args(&value)}),SMALL_TOOL_LIMIT)?;
            line.truncated=true;Some(line)
        })
    }).collect();
    let (mut used, mut dropped, mut truncated, mut kept) = (0, 0, 0, Vec::new());
    for (i, output) in outputs.iter().enumerate().rev() {
        let Some(output) = output else {
            dropped += 1;
            continue;
        };
        if used + output.chars + 1 > SHARE {
            dropped += i + 1;
            break;
        }
        used += output.chars + 1;
        truncated += usize::from(output.truncated);
        kept.push(output.text.clone());
    }
    kept.reverse();
    (kept, used, dropped, truncated)
}
fn rows(request: &Value) -> (Vec<Row>, Vec<Value>) {
    let completed: std::collections::HashSet<_> = request["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|message| message["role"] == "user")
        .flat_map(|message| message["content"].as_array().into_iter().flatten())
        .filter(|part| part["type"] == "tool_result")
        .filter_map(|part| part["tool_use_id"].as_str())
        .collect();
    let mut rows = Vec::new();
    let mut pending = Vec::new();
    for message in request["messages"].as_array().into_iter().flatten() {
        if message["role"] == "user" {
            let meta = &message["_meta"]["kiro"];
            if message["source"] == "steer"
                || message.get("kind").is_some()
                || meta.get("syntheticUserMessageReason").is_some()
                || meta.get("notification").is_some()
            {
                continue;
            }
            let text = if let Some(display) = meta["displayText"].as_str().filter(|s| !s.is_empty())
            {
                display.into()
            } else if let Some(text) = message["content"].as_str() {
                text.into()
            } else {
                message["content"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter(|part| part["type"] == "text")
                    .filter_map(|part| part["text"].as_str())
                    .collect::<Vec<_>>()
                    .join("\n")
            };
            if !text.is_empty() {
                rows.push(Row::User(text));
            }
        } else if message["role"] == "assistant" {
            for tool in message["content"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|part| part["type"] == "tool_use")
            {
                let Some(name) = tool["name"].as_str() else {
                    continue;
                };
                if !tool["id"].as_str().is_some_and(|id| completed.contains(id)) {
                    pending.push(tool.clone());
                    continue;
                }
                rows.push(Row::Tool {
                    name: name.into(),
                    args: args(&tool["input"]),
                    write: matches!(name, "Write" | "Edit" | "MultiEdit"),
                });
            }
        }
    }
    (rows, pending)
}

pub(super) fn prepare(
    request: &Value,
    context: &Value,
    tools: &[Value],
    tool: &Value,
) -> Result<Prepared, &'static str> {
    let action=line(json!({"tool":tool["name"],"arguments":args(&tool["input"]),"tool_use_id":tool["id"],"cwd":context["live_cwd"],"workspace_root":context["trusted_directories"]["primary"]["path"]}),ACTION_LIMIT).ok_or("input_too_long")?;
    // Claude's policy context has no IDE transcript equivalent. Keep it whole
    // and charge its size against the same total budget, never truncate rules.
    let context = json!({"classifier_context":context}).to_string();
    let (rows, mut pending) = rows(request);
    pending.extend_from_slice(tools);
    let (other, other_chars, dropped, truncated) =
        siblings(&pending, tool["id"].as_str().unwrap_or_default());
    let fixed = format!("{context}\n## Transcript\n");
    let action_header = "\n## Proposed action\n";
    let fixed_chars = chars(&fixed) + other_chars + chars(action_header) + action.chars;
    if fixed_chars > TOTAL_LIMIT {
        return Err("input_too_long");
    }
    let (lines, omission, mut evidence) =
        history(&rows, TOTAL_LIMIT - fixed_chars, SHARE.saturating_sub(other_chars), dropped);
    evidence.trim.dropped_tool_calls += dropped;
    evidence.trim.truncated_tool_calls += truncated;
    let mut text = fixed;
    if let Some(note) = omission {
        text.push_str(&note);
        text.push('\n');
    }
    for line in lines.iter().chain(other.iter()) {
        text.push_str(line);
        text.push('\n');
    }
    text.push_str(action_header);
    text.push_str(&action.text);
    evidence.chars = chars(&text);
    if evidence.chars > TOTAL_LIMIT {
        return Err("input_too_long");
    }
    Ok(Prepared {
        text,
        evidence,
    })
}

#[cfg(test)]
mod tests;
