//! Resolve calls against earlier phases in chronological order. Operate on
//! semantic items before a transport can pad or regroup them.

use std::collections::HashSet;

use crate::canonical::{AssistantPart, Turn, UserPart};

pub(super) fn pair(history: &mut Vec<Turn>, current: &mut Vec<UserPart>) {
    let mut pending = HashSet::new();
    for turn in &mut *history {
        match turn {
            Turn::Assistant(phase) => {
                for part in &phase.parts {
                    if let AssistantPart::Call(call) = part {
                        pending.insert(call.tool_use_id.clone());
                    }
                }
            },
            Turn::User(parts) => consume(parts, &mut pending),
        }
    }
    consume(current, &mut pending);
    history.retain_mut(|turn| match turn {
        Turn::Assistant(phase) => {
            phase.parts.retain(|part| !matches!(part, AssistantPart::Call(call) if pending.contains(&call.tool_use_id)));
            !phase.parts.is_empty()
        }
        Turn::User(parts) => !parts.is_empty(),
    });
}

fn consume(parts: &mut Vec<UserPart>, pending: &mut HashSet<String>) {
    parts.retain(|part| !matches!(part, UserPart::Output(result) if !pending.remove(&result.id)));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        canonical::{Assistant, Output},
        wire::ToolUseEntry,
    };

    #[test]
    fn validate_tool_pairing_ignores_duplicate_results_already_paired_in_history() {
        let result = || {
            UserPart::Output(Output {
                id: "tool-1".into(),
                text: "history result".into(),
                failed: false,
                media: vec![],
            })
        };
        let mut history = vec![
            Turn::User(vec![UserPart::Text("Read the file".into())]),
            Turn::Assistant(Assistant {
                message_id: None,
                parts: vec![
                    AssistantPart::Text("I'll read the file".into()),
                    AssistantPart::Call(ToolUseEntry::new("tool-1", "read_file")),
                ],
            }),
            Turn::User(vec![result()]),
        ];
        let mut current = vec![result()];
        pair(&mut history, &mut current);
        assert!(current.is_empty());
        assert_eq!(history.len(), 3);
        assert!(matches!(&history[1], Turn::Assistant(phase) if phase.parts.len()==2));
    }
}
