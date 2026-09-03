use serde_json::Value;

const WORKING_DIRECTORY_PREFIXES: [&str; 3] =
    ["Primary working directory:", "Working directory:", "Current working directory:"];

/// Absolute working directory from Claude Code system metadata.
pub fn cwd_from_system(system: Option<&Value>) -> Option<String> {
    system.and_then(cwd_from_value)
}

pub fn cwd_from_request<'a>(
    system: Option<&Value>,
    message_contents: impl IntoIterator<Item = &'a Value>,
) -> Option<String> {
    cwd_from_system(system).or_else(|| message_contents.into_iter().find_map(cwd_from_value))
}

fn cwd_from_value(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => cwd_from_text(text),
        Value::Array(values) => values.iter().find_map(cwd_from_value),
        Value::Object(object) => object
            .get("text")
            .and_then(Value::as_str)
            .and_then(cwd_from_text)
            .or_else(|| object.get("content").and_then(cwd_from_value)),
        _ => None,
    }
}

fn cwd_from_text(text: &str) -> Option<String> {
    text.lines().find_map(|line| {
        let line = line.trim().strip_prefix("- ").unwrap_or(line.trim());
        WORKING_DIRECTORY_PREFIXES.iter().find_map(|prefix| {
            line.strip_prefix(prefix)
                .map(str::trim)
                .filter(|path| !path.is_empty())
                .map(str::to_string)
        })
    })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn reads_working_directory_from_request_metadata() {
        let system = json!("<env>\nWorking directory: /home/user/example\n</env>");
        assert_eq!(cwd_from_system(Some(&system)).as_deref(), Some("/home/user/example"));

        let content = json!([{
            "type": "text",
            "text": "<system-reminder>\n - Primary working directory: /repo\n</system-reminder>"
        }]);
        assert_eq!(cwd_from_request(None, [&content]).as_deref(), Some("/repo"));
    }
}
