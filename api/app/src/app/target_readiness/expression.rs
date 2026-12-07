//! Resolving the values a workflow names its workers, runners and channels with, the way
//! jobworkerp would: only a value that is a whole `${...}` is a jq expression, and only one that
//! depends on `$workflow.input` alone can be resolved before the workflow runs.
//!
//! The expressions come from whoever calls the admin API and are evaluated inside conductor, so
//! only a small set of pure functions is admitted: jq also offers `env` (conductor's own
//! environment, which holds its secrets), `input`, and generators that never end.

use command_utils::util::jq::{execute_jq, referenced_variables};
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;

/// Stands in for the task input (`.`) as a last guard: an expression whose result shows it, or
/// that fails on it, depends on the task input.
const TASK_INPUT_PROBE: &str = "conductor-readiness-task-input-probe-5c1e";

/// Names an admitted expression may use: keywords, literals and functions that end on any input
/// and read nothing but their input.
const ADMITTED_NAMES: &[&str] = &[
    "if",
    "then",
    "elif",
    "else",
    "end",
    "and",
    "or",
    "not",
    "null",
    "true",
    "false",
    "tostring",
    "tojson",
    "tonumber",
    "ascii_downcase",
    "ascii_upcase",
    "ltrimstr",
    "rtrimstr",
    "trim",
    "ltrim",
    "rtrim",
    "length",
    "join",
    "startswith",
    "endswith",
    "has",
    "contains",
    "type",
    "first",
    "last",
];

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Resolution {
    /// The value as jobworkerp would use it.
    Value(Value),
    /// The value depends on what is known only when the workflow runs.
    Unresolved(String),
}

enum Form<'a> {
    Literal,
    Jq(&'a str),
    Liquid,
}

/// jobworkerp treats a value as an expression only when the whole (trimmed) value is one;
/// text around it makes the value a literal.
fn form(text: &str) -> Form<'_> {
    let trimmed = text.trim();
    if trimmed.starts_with("$${") && trimmed.ends_with('}') {
        Form::Liquid
    } else if trimmed.starts_with("${") && trimmed.ends_with('}') {
        Form::Jq(&trimmed[2..trimmed.len() - 1])
    } else {
        Form::Literal
    }
}

/// True for a value jobworkerp evaluates rather than uses as it is.
pub(crate) fn is_expression(value: &Value) -> bool {
    matches!(value, Value::String(text) if !matches!(form(text), Form::Literal))
}

/// Resolves one value. `input` is the workflow's `$workflow.input`, None when unknown.
pub(crate) fn resolve(value: &Value, input: Option<&Value>) -> Resolution {
    let Value::String(text) = value else {
        return Resolution::Value(value.clone());
    };
    match form(text) {
        Form::Literal => Resolution::Value(value.clone()),
        Form::Liquid => Resolution::Unresolved(text.clone()),
        Form::Jq(filter) => {
            evaluate(filter, input).unwrap_or_else(|| Resolution::Unresolved(text.clone()))
        }
    }
}

fn is_name_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}

/// Whether the filter reads only `$workflow.input` with admitted names. Judged on the text,
/// outside string literals:
/// - a name after `$` must be `workflow`, followed by `.input`;
/// - a name after `.` is a field; any other name must be admitted;
/// - a `.` that does not continue a path (after a name, `)`, `]` or `?`) reads the task input;
/// - string interpolation, comments and `@` formats are not admitted.
fn admissible(filter: &str) -> bool {
    const BACKSLASH: char = '\u{5c}';
    let chars: Vec<char> = filter.chars().collect();
    let mut i = 0;
    while i < chars.len() {
        match chars[i] {
            '"' => {
                i += 1;
                while i < chars.len() && chars[i] != '"' {
                    if chars[i] == BACKSLASH {
                        if chars.get(i + 1) == Some(&'(') {
                            return false;
                        }
                        i += 1;
                    }
                    i += 1;
                }
                if i >= chars.len() {
                    return false;
                }
            }
            '#' | '@' => return false,
            '.' => {
                let continues = i > 0 && {
                    let prev = chars[i - 1];
                    is_name_char(prev) || matches!(prev, ')' | ']' | '?')
                };
                let next = chars.get(i + 1).copied();
                let path_follows = next.is_some_and(|n| is_name_char(n) || n == '[');
                if !continues || !path_follows {
                    return false;
                }
            }
            c if c.is_ascii_alphabetic() || c == '_' => {
                let start = i;
                while i < chars.len() && is_name_char(chars[i]) {
                    i += 1;
                }
                let name: String = chars[start..i].iter().collect();
                match start.checked_sub(1).map(|p| chars[p]) {
                    Some('$') => {
                        let field: String = chars[i..].iter().take(6).collect();
                        let after = chars.get(i + 6).copied();
                        if name != "workflow"
                            || field != ".input"
                            || after.is_some_and(is_name_char)
                        {
                            return false;
                        }
                    }
                    Some('.') => {}
                    _ if ADMITTED_NAMES.contains(&name.as_str()) => {}
                    _ => return false,
                }
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    true
}

fn evaluate(filter: &str, input: Option<&Value>) -> Option<Resolution> {
    if !admissible(filter) {
        return None;
    }
    let variables = referenced_variables(filter);
    if variables.iter().any(|name| *name != "workflow") {
        return None;
    }
    let mut params = BTreeMap::new();
    if !variables.is_empty() {
        params.insert(
            "workflow".to_string(),
            Arc::new(serde_json::json!({ "input": input? })),
        );
    }
    let result = execute_jq(Value::String(TASK_INPUT_PROBE.to_string()), filter, &params).ok()?;
    if result.to_string().contains(TASK_INPUT_PROBE) {
        return None;
    }
    Some(Resolution::Value(result))
}

/// Resolves every string inside `value`; None when any of them is unresolved.
pub(crate) fn resolve_deep(value: &Value, input: Option<&Value>) -> Option<Value> {
    match value {
        Value::Object(map) => map
            .iter()
            .map(|(k, v)| resolve_deep(v, input).map(|v| (k.clone(), v)))
            .collect::<Option<serde_json::Map<_, _>>>()
            .map(Value::Object),
        Value::Array(items) => items
            .iter()
            .map(|v| resolve_deep(v, input))
            .collect::<Option<Vec<_>>>()
            .map(Value::Array),
        other => match resolve(other, input) {
            Resolution::Value(v) => Some(v),
            Resolution::Unresolved(_) => None,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn literals_including_text_around_an_expression_are_kept() {
        let input = json!({"lang": "ja"});
        for text in ["plain", "x-${ $workflow.input.lang }", "${a} b"] {
            assert_eq!(
                resolve(&json!(text), Some(&input)),
                Resolution::Value(json!(text)),
                "{text}"
            );
            assert!(!is_expression(&json!(text)));
        }
        assert_eq!(resolve(&json!(3), None), Resolution::Value(json!(3)));
        assert!(is_expression(&json!(" ${ 1 } ")));
        assert!(is_expression(&json!("$${ x }")));
    }

    #[test]
    fn a_whole_expression_on_workflow_input_is_evaluated() {
        let input = json!({"lang": "ja"});
        assert_eq!(
            resolve(
                &json!("${ \"single-\" + $workflow.input.lang }"),
                Some(&input)
            ),
            Resolution::Value(json!("single-ja"))
        );
        assert_eq!(
            resolve(&json!("  ${ $workflow.input.missing } "), Some(&input)),
            Resolution::Value(Value::Null)
        );
        assert_eq!(
            resolve(&json!("${ \"constant\" }"), None),
            Resolution::Value(json!("constant"))
        );
    }

    #[test]
    fn only_pure_reads_of_workflow_input_are_evaluated() {
        let input = json!({"lang": "ja", "n": 1});
        for (text, expected) in [
            ("${ $workflow.input.lang | ascii_upcase }", json!("JA")),
            (
                "${ ($workflow.input.lang // \"en\") + \"-x\" }",
                json!("ja-x"),
            ),
            (
                "${ if $workflow.input.n == 1 then \"one\" else \"other\" end }",
                json!("one"),
            ),
            ("${ $workflow.input[\"lang\"] }", json!("ja")),
            ("${ \"a.b\" }", json!("a.b")),
        ] {
            assert_eq!(
                resolve(&json!(text), Some(&input)),
                Resolution::Value(expected),
                "{text}"
            );
        }
    }

    #[test]
    fn expressions_reaching_beyond_the_workflow_input_are_unresolved() {
        let input = json!({"lang": "ja"});
        let interpolation = format!("${{ \"{}(env.HOME)\" }}", '\u{5c}');
        let mut texts = vec![
            // conductor's environment holds its secrets.
            "${ env.SLACK_APP_TOKEN }".to_string(),
            "${ $ENV.HOME }".to_string(),
            "${ env | tostring }".to_string(),
            // Generators that never end, definitions and further inputs.
            "${ [repeat(1)] | length }".to_string(),
            "${ [range(1e12)] | length }".to_string(),
            "${ input }".to_string(),
            "${ def f: f; f }".to_string(),
            // Only the input of $workflow is known here.
            "${ $workflow.id }".to_string(),
            "${ $workflow.inputs }".to_string(),
            "${ $workflow | tostring }".to_string(),
            // The task input, however it is reached.
            "${ .lang }".to_string(),
            "${ . }".to_string(),
            "${ \"x-\" + . }".to_string(),
            "${ if . == \"a\" then \"x\" else \"y\" end }".to_string(),
            "${ .. }".to_string(),
            // Other variables, comments and formats.
            "${ $thread.id }".to_string(),
            "${ $task.raw_input.x }".to_string(),
            "${ @sh \"x\" }".to_string(),
            "${ \"x\" # env }".to_string(),
            "$${ lang }".to_string(),
            "${ $workflow.input.lang | }".to_string(),
        ];
        texts.push(interpolation);
        for text in texts {
            assert!(
                matches!(
                    resolve(&json!(text), Some(&input)),
                    Resolution::Unresolved(_)
                ),
                "{text}"
            );
        }
        assert!(matches!(
            resolve(&json!("${ $workflow.input.lang }"), None),
            Resolution::Unresolved(_)
        ));
    }

    #[test]
    fn deep_resolution_needs_every_value() {
        let input = json!({"lang": "ja"});
        assert_eq!(
            resolve_deep(
                &json!({"a": "${ $workflow.input.lang }", "b": [1, "x"]}),
                Some(&input)
            ),
            Some(json!({"a": "ja", "b": [1, "x"]}))
        );
        assert_eq!(resolve_deep(&json!({"a": "${ .x }"}), Some(&input)), None);
    }
}
