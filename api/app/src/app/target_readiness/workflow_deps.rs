//! The workers, runners and channels a workflow definition uses, read the way jobworkerp runs
//! the definition. The definition is walked as plain JSON rather than typed by the DSL schema,
//! so that extensions of the DSL do not break the reading.

use super::expression::{is_expression, resolve, resolve_deep, Resolution};
use super::fetch::{is_remote, DefinitionFetcher};
use super::model::{DependencyKind, IssueOrigin, NoticeCode, TargetNotice, UnresolvedDependency};
use super::requirements::{ChannelName, Need, Requirement};
use crate::app::server_operation::json_or_text;
use serde_json::Value;
use std::collections::HashSet;

/// Nested workflows are read this deep at most (the root is depth 0).
const MAX_DEPTH: usize = 3;
/// YAML aliases may be nested so that a small text expands without bound; definitions rarely
/// use more than a few.
const MAX_YAML_ALIASES: usize = 16;
pub(super) const WORKFLOW_RUNNER: &str = "WORKFLOW";
/// The WORKFLOW runner's default method, the only one that runs a definition.
pub(super) const RUN_METHOD: &str = "run";
/// The spellings of the `workflow_source` oneof and the override flag, as protobuf JSON and as
/// proto field names.
const DATA_FIELDS: [&str; 2] = ["workflowData", "workflow_data"];
const URL_FIELDS: [&str; 2] = ["workflowUrl", "workflow_url"];
const OVERRIDE_FIELDS: [&str; 2] = [
    "allowWorkflowSourceOverride",
    "allow_workflow_source_override",
];

#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub(crate) enum Source {
    Text(String),
    Url(String),
    /// A definition written inline as a mapping rather than as text.
    Parsed(Value),
}

#[derive(Debug, Default, PartialEq)]
pub(crate) struct Analysis {
    pub requirements: Vec<Requirement>,
    pub unresolved: Vec<UnresolvedDependency>,
    pub notices: Vec<TargetNotice>,
}

#[derive(Debug)]
struct Nested {
    source: Source,
    input: Option<Value>,
    task_path: String,
}

#[derive(Debug, Default)]
struct Walk {
    requirements: Vec<Requirement>,
    unresolved: Vec<UnresolvedDependency>,
    notices: Vec<TargetNotice>,
    nested: Vec<Nested>,
}

/// Which definition a WORKFLOW runner job runs. Mirrors jobworkerp (0.29.0 and later): a
/// definition fixed in the settings may be replaced by the arguments only when the settings
/// allow it; otherwise the job fails before any definition is loaded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum SourceChoice {
    Settings,
    Arguments,
    Rejected,
    Missing,
}

/// The choice for a job whose runner settings and `WorkflowRunArgs` are these.
pub(super) fn choose_source_for(
    settings: Option<&Value>,
    arguments: Option<&Value>,
) -> SourceChoice {
    choose_source(
        has_definition(settings),
        has_definition(arguments),
        allows_source_override(settings),
    )
}

fn choose_source(in_settings: bool, in_arguments: bool, allow_override: bool) -> SourceChoice {
    match (in_settings, in_arguments) {
        (true, true) if allow_override => SourceChoice::Arguments,
        (true, true) => SourceChoice::Rejected,
        (true, false) => SourceChoice::Settings,
        (false, true) => SourceChoice::Arguments,
        (false, false) => SourceChoice::Missing,
    }
}

fn first_field<'a>(holder: &'a Value, names: [&str; 2]) -> Option<&'a Value> {
    names
        .iter()
        .find_map(|name| holder.get(*name).filter(|value| !value.is_null()))
}

/// Whether the settings or arguments set the `workflow_source` oneof, whatever its value: an
/// empty URL still counts, as jobworkerp sees the field as set.
fn has_definition(holder: Option<&Value>) -> bool {
    holder.is_some_and(|holder| {
        first_field(holder, DATA_FIELDS)
            .or_else(|| first_field(holder, URL_FIELDS))
            .is_some()
    })
}

fn allows_source_override(settings: Option<&Value>) -> bool {
    settings.is_some_and(|settings| {
        OVERRIDE_FIELDS
            .iter()
            .any(|name| settings.get(*name) == Some(&Value::Bool(true)))
    })
}

/// The definition the settings or arguments hold, taken as written: for values that come from a
/// server or a caller rather than from a workflow, so nothing in them is an expression.
pub(super) fn literal_source(holder: &Value) -> Option<Source> {
    if let Some(data) = first_field(holder, DATA_FIELDS) {
        return Some(match data {
            Value::String(text) => Source::Text(text.clone()),
            other => Source::Parsed(other.clone()),
        });
    }
    match first_field(holder, URL_FIELDS)? {
        Value::String(url) if !url.is_empty() => Some(Source::Url(url.clone())),
        _ => None,
    }
}

/// `whose` names the job, so that the detail reads alone (clients that do not know the code
/// show the detail only).
pub(super) fn source_rejected(whose: &str) -> TargetNotice {
    TargetNotice {
        code: NoticeCode::WorkflowSourceRejected,
        detail: Some(format!(
            "{whose}: the arguments name a workflow while the settings fix one without \
             allow_workflow_source_override, so jobworkerp (0.29.0 and later) fails the job"
        )),
    }
}

/// What the definition (and the workflows it runs) needs. `input` is the workflow's
/// `$workflow.input`, None when unknown.
pub(crate) async fn analyze(
    source: Source,
    input: Option<Value>,
    fetcher: &DefinitionFetcher,
) -> Analysis {
    let mut analysis = Analysis::default();
    let mut queue = vec![(source, input, String::new(), 0usize)];
    // A workflow run twice with different inputs may need different names.
    let mut read = HashSet::new();
    while let Some((source, input, prefix, depth)) = queue.pop() {
        let key = serde_json::to_string(&(&source, &input)).unwrap_or_default();
        if !read.insert(key) {
            continue;
        }
        let text = match load(source, fetcher).await {
            Ok(text) => text,
            Err(notice) => {
                analysis.notices.push(notice);
                continue;
            }
        };
        // Parsing and jq evaluation have no time limit of their own; they run off the async
        // workers.
        let walked = tokio::task::spawn_blocking(move || {
            let definition = match text {
                Loaded::Text(text) => parse(&text)?,
                Loaded::Parsed(value) => value,
            };
            let mut walk = Walk::default();
            walk_definition(&definition, input, &prefix, &mut walk);
            Ok::<_, String>(walk)
        })
        .await
        .map_err(|_| "reading the definition failed".to_string())
        .and_then(|walked| walked);
        let walk = match walked {
            Ok(walk) => walk,
            Err(reason) => {
                analysis.notices.push(unavailable(reason));
                continue;
            }
        };
        analysis.requirements.extend(walk.requirements);
        analysis.unresolved.extend(walk.unresolved);
        analysis.notices.extend(walk.notices);
        for nested in walk.nested {
            if depth < MAX_DEPTH {
                let prefix = format!("{} > ", nested.task_path);
                queue.push((nested.source, nested.input, prefix, depth + 1));
            } else {
                analysis.notices.push(unavailable(format!(
                    "{}: workflows nested more than {MAX_DEPTH} deep were not read",
                    nested.task_path
                )));
            }
        }
    }
    analysis.unresolved.sort();
    analysis.unresolved.dedup();
    analysis.notices.sort();
    analysis.notices.dedup();
    analysis
}

fn unavailable(reason: String) -> TargetNotice {
    TargetNotice {
        code: NoticeCode::DefinitionUnavailable,
        detail: Some(reason),
    }
}

enum Loaded {
    Text(String),
    Parsed(Value),
}

async fn load(source: Source, fetcher: &DefinitionFetcher) -> Result<Loaded, TargetNotice> {
    match source {
        Source::Parsed(value) => Ok(Loaded::Parsed(value)),
        Source::Text(text) => Ok(Loaded::Text(text)),
        Source::Url(url) if !is_remote(&url) => Err(TargetNotice {
            code: NoticeCode::LocalWorkflowPath,
            detail: Some(url),
        }),
        Source::Url(url) => fetcher
            .fetch(&url)
            .await
            .map(Loaded::Text)
            .map_err(|reason| unavailable(format!("{url}: {reason}"))),
    }
}

/// Counts YAML aliases (`*name` where a value may start); counting some `*` of other text too
/// only makes the bound stricter.
fn yaml_aliases(text: &str) -> usize {
    let bytes = text.as_bytes();
    (0..bytes.len())
        .filter(|&i| {
            bytes[i] == b'*'
                && bytes
                    .get(i + 1)
                    .is_some_and(|c| c.is_ascii_alphanumeric() || *c == b'_' || *c == b'-')
                && (i == 0
                    || matches!(
                        bytes[i - 1],
                        b' ' | b'\t' | b'\n' | b'\r' | b'[' | b'{' | b',' | b':' | b'-'
                    ))
        })
        .count()
}

/// YAML, which JSON also is. The reason names the position only, not the text.
pub(crate) fn parse(text: &str) -> Result<Value, String> {
    if yaml_aliases(text) > MAX_YAML_ALIASES {
        return Err(format!(
            "the definition uses more than {MAX_YAML_ALIASES} YAML aliases"
        ));
    }
    let yaml: serde_yaml::Value = serde_yaml::from_str(text).map_err(|e| match e.location() {
        Some(at) => format!(
            "the definition is not valid YAML (line {}, column {})",
            at.line(),
            at.column()
        ),
        None => "the definition is not valid YAML".to_string(),
    })?;
    serde_json::to_value(yaml).map_err(|_| "the definition cannot be read as JSON".to_string())
}

/// Fills in the defaults of the input schema's properties, as jobworkerp does before evaluating
/// any expression.
fn with_schema_defaults(schema: &Value, value: &mut Value) {
    let (Some(Value::Object(properties)), Value::Object(fields)) =
        (schema.get("properties"), &mut *value)
    else {
        return;
    };
    for (name, property) in properties {
        match fields.get_mut(name) {
            Some(field) => with_schema_defaults(property, field),
            None => {
                if let Some(default) = property.get("default") {
                    fields.insert(name.clone(), default.clone());
                }
            }
        }
    }
}

struct Context<'a> {
    input: Option<&'a Value>,
    /// The defaults of the schema's document are filled in; any other form of schema (a
    /// reference to a resource, for one) may still fill a value this reading sees as empty.
    has_input_schema: bool,
}

fn walk_definition(definition: &Value, input: Option<Value>, prefix: &str, walk: &mut Walk) {
    let schema = definition.get("input").and_then(|i| i.get("schema"));
    let mut input = input;
    if let (Some(document), Some(input)) = (schema.and_then(|s| s.get("document")), &mut input) {
        with_schema_defaults(document, input);
    }
    let context = Context {
        input: input.as_ref(),
        has_input_schema: schema.is_some(),
    };
    if let Some(tasks) = definition.get("do") {
        walk_list(tasks, &format!("{prefix}do"), &context, walk);
    }
}

/// A task list is an array of single-entry maps from task name to task.
fn walk_list(list: &Value, path: &str, context: &Context, walk: &mut Walk) {
    let Value::Array(items) = list else { return };
    for (index, item) in items.iter().enumerate() {
        let Value::Object(entries) = item else {
            continue;
        };
        for (name, task) in entries {
            walk_task(task, &format!("{path}[{index}].{name}"), context, walk);
        }
    }
}

fn walk_task(task: &Value, path: &str, context: &Context, walk: &mut Walk) {
    // `do` tasks and `for` tasks both keep their tasks under `do`.
    if let Some(tasks) = task.get("do") {
        walk_list(tasks, &format!("{path}.do"), context, walk);
    }
    if let Some(branches) = task.get("fork").and_then(|f| f.get("branches")) {
        walk_list(branches, &format!("{path}.fork.branches"), context, walk);
    }
    if let Some(tasks) = task.get("try") {
        walk_list(tasks, &format!("{path}.try"), context, walk);
    }
    if let Some(tasks) = task.get("catch").and_then(|c| c.get("do")) {
        walk_list(tasks, &format!("{path}.catch.do"), context, walk);
    }
    if let Some(run) = task.get("run") {
        walk_run(run, path, context, walk);
    }
    if let Some(Value::String(call)) = task.get("call") {
        let runner = match call.as_str() {
            "http" => Some("HTTP_REQUEST"),
            "grpc" => Some("GRPC"),
            _ => None,
        };
        if let Some(runner) = runner {
            builtin(runner, path, walk);
        }
    }
}

fn walk_run(run: &Value, path: &str, context: &Context, walk: &mut Walk) {
    let mut step = Step {
        path,
        context,
        walk,
    };
    if let Some(runner) = run.get("runner") {
        step.runner_call(
            runner.get("name"),
            runner.get("options"),
            runner.get("settings"),
            runner.get("arguments"),
        );
    }
    if let Some(worker) = run.get("worker") {
        step.worker(worker.get("name"));
    }
    if let Some(function) = run.get("function") {
        if function.get("runnerName").is_some() {
            step.runner_call(
                function.get("runnerName"),
                function.get("options"),
                function.get("settings"),
                function.get("arguments"),
            );
        } else {
            step.worker(function.get("workerName"));
        }
    }
    if let Some(workflow) = run.get("workflow") {
        step.run_workflow(workflow);
    }
    for (key, runner) in [
        ("shell", "COMMAND"),
        ("script", "PYTHON_COMMAND"),
        ("container", "DOCKER"),
    ] {
        if run.get(key).is_some() {
            builtin(runner, path, step.walk);
        }
    }
}

/// A built-in runner the task runs on the default channel.
fn builtin(runner: &str, path: &str, walk: &mut Walk) {
    let task_path = Some(path.to_string());
    walk.requirements.push(Requirement::new(
        Need::Runner(runner.to_string()),
        IssueOrigin::WorkflowTask,
        task_path.clone(),
    ));
    walk.requirements.push(Requirement::new(
        Need::Channel(ChannelName::Default),
        IssueOrigin::WorkflowTask,
        task_path,
    ));
}

struct Step<'a, 'b> {
    path: &'a str,
    context: &'a Context<'b>,
    walk: &'a mut Walk,
}

impl Step<'_, '_> {
    fn require(&mut self, need: Need) {
        self.walk.requirements.push(Requirement::new(
            need,
            IssueOrigin::WorkflowTask,
            Some(self.path.to_string()),
        ));
    }

    fn unresolved(&mut self, kind: DependencyKind, expression: impl Into<String>) {
        self.walk.unresolved.push(UnresolvedDependency {
            kind,
            task_path: self.path.to_string(),
            expression: expression.into(),
        });
    }

    /// A worker or runner name; None (and an unresolved dependency) when it is not known.
    fn name(&mut self, value: Option<&Value>, kind: DependencyKind) -> Option<String> {
        let value = value?;
        match resolve(value, self.context.input) {
            Resolution::Value(Value::String(name)) if !name.is_empty() => Some(name),
            Resolution::Value(_) => {
                self.unresolved(kind, value_text(value));
                None
            }
            Resolution::Unresolved(expression) => {
                self.unresolved(kind, expression);
                None
            }
        }
    }

    /// The channel of `options.channel`; an absent or empty one is the default channel.
    fn channel(&mut self, options: Option<&Value>) -> Option<ChannelName> {
        let Some(value) = options.and_then(|o| o.get("channel")) else {
            return Some(ChannelName::Default);
        };
        if let Value::String(name) = value {
            if !is_expression(value) {
                return Some(ChannelName::of(Some(name)));
            }
        }
        match resolve(value, self.context.input) {
            Resolution::Value(Value::String(name)) if !name.is_empty() => {
                Some(ChannelName::of(Some(&name)))
            }
            Resolution::Value(Value::Null) | Resolution::Value(Value::String(_))
                if !self.context.has_input_schema =>
            {
                Some(ChannelName::Default)
            }
            Resolution::Unresolved(expression) => {
                self.unresolved(DependencyKind::Channel, expression);
                None
            }
            Resolution::Value(_) => {
                self.unresolved(DependencyKind::Channel, value_text(value));
                None
            }
        }
    }

    fn worker(&mut self, name: Option<&Value>) {
        if let Some(name) = self.name(name, DependencyKind::Worker) {
            self.require(Need::Worker(name));
        }
    }

    fn runner_call(
        &mut self,
        name: Option<&Value>,
        options: Option<&Value>,
        settings: Option<&Value>,
        arguments: Option<&Value>,
    ) {
        let runner = self.name(name, DependencyKind::Runner);
        if let Some(channel) = self.channel(options) {
            self.require(Need::Channel(channel));
        }
        let Some(runner) = runner else { return };
        let is_workflow = runner == WORKFLOW_RUNNER;
        self.require(Need::Runner(runner));
        if is_workflow {
            self.workflow_runner_call(settings, arguments);
        }
    }

    /// A WORKFLOW runner job: the arguments are `WorkflowRunArgs` only when they carry an
    /// `input`; otherwise jobworkerp wraps them whole as the input. The definition is then
    /// chosen by [`choose_source_for`].
    fn workflow_runner_call(&mut self, settings: Option<&Value>, arguments: Option<&Value>) {
        let run_args = arguments.filter(|a| a.get("input").is_some());
        let source = match choose_source_for(settings, run_args) {
            SourceChoice::Settings => self.definition_in(settings),
            SourceChoice::Arguments => self.definition_in(run_args),
            SourceChoice::Rejected => {
                self.walk.notices.push(source_rejected(self.path));
                return;
            }
            SourceChoice::Missing => None,
        };
        let input = match (run_args, arguments) {
            (Some(run_args), _) => run_args
                .get("input")
                .and_then(|v| resolve_deep(v, self.context.input))
                .map(|input| match input {
                    Value::String(text) => json_or_text(&text),
                    other => other,
                }),
            (None, Some(arguments)) => resolve_deep(arguments, self.context.input),
            (None, None) => Some(Value::Null),
        };
        self.nested(source, input);
    }

    /// `run.workflow`: the child's input is the evaluated `workflow.input`, `{}` when absent.
    fn run_workflow(&mut self, workflow: &Value) {
        self.require(Need::Runner(WORKFLOW_RUNNER.to_string()));
        self.require(Need::Channel(ChannelName::Default));
        let source = self.definition_in(Some(workflow));
        let input = match workflow.get("input") {
            Some(input) => resolve_deep(input, self.context.input),
            None => Some(Value::Object(Default::default())),
        };
        self.nested(source, input);
    }

    fn definition_in(&mut self, holder: Option<&Value>) -> Option<Source> {
        let holder = holder?;
        if let Some(data) = first_field(holder, DATA_FIELDS) {
            return match data {
                Value::String(_) => match resolve(data, self.context.input) {
                    Resolution::Value(Value::String(text)) => Some(Source::Text(text)),
                    Resolution::Value(other) => Some(Source::Parsed(other)),
                    Resolution::Unresolved(expression) => {
                        self.unresolved(DependencyKind::Workflow, expression);
                        None
                    }
                },
                other => Some(Source::Parsed(other.clone())),
            };
        }
        let url = first_field(holder, URL_FIELDS)?;
        match resolve(url, self.context.input) {
            Resolution::Value(Value::String(url)) if !url.is_empty() => Some(Source::Url(url)),
            Resolution::Value(_) => None,
            Resolution::Unresolved(expression) => {
                self.unresolved(DependencyKind::Workflow, expression);
                None
            }
        }
    }

    fn nested(&mut self, source: Option<Source>, input: Option<Value>) {
        if let Some(source) = source {
            self.walk.nested.push(Nested {
                source,
                input,
                task_path: self.path.to_string(),
            });
        }
    }
}

fn value_text(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::super::fetch::FetchLimits;
    use super::*;
    use serde_json::json;

    fn fetcher() -> DefinitionFetcher {
        DefinitionFetcher::new(FetchLimits::default()).unwrap()
    }

    async fn analyze_text(definition: &str, input: Option<Value>) -> Analysis {
        analyze(Source::Text(definition.to_string()), input, &fetcher()).await
    }

    fn needs(analysis: &Analysis) -> Vec<(Need, String)> {
        let mut needs: Vec<(Need, String)> = analysis
            .requirements
            .iter()
            .map(|r| (r.need.clone(), r.task_path.clone().unwrap_or_default()))
            .collect();
        needs.dedup();
        needs
    }

    fn channel(name: &str) -> Need {
        Need::Channel(ChannelName::of(Some(name)))
    }

    #[tokio::test]
    async fn every_task_form_is_read_in_every_kind_of_list() {
        let definition = r#"
do:
  - a:
      run:
        runner:
          name: LLM
          options: { channel: llm }
          arguments: {}
  - b:
      run:
        worker: { name: summarize, arguments: {} }
  - c:
      fork:
        branches:
          - d:
              run:
                function: { runnerName: HTTP_REQUEST, options: { channel: http }, arguments: {} }
          - e:
              run:
                function: { workerName: tagger, arguments: {} }
  - f:
      try:
        - g:
            run: { shell: { command: ls } }
      catch:
        do:
          - h:
              run: { script: { language: python, code: "" } }
  - i:
      for: { each: x, in: "${ [1] }" }
      do:
        - j:
            run: { container: { image: alpine } }
  - k:
      call: grpc
  - l:
      do:
        - m:
            call: http
"#;
        let analysis = analyze_text(definition, None).await;
        assert_eq!(
            needs(&analysis),
            vec![
                (channel("llm"), "do[0].a".to_string()),
                (Need::Runner("LLM".into()), "do[0].a".to_string()),
                (Need::Worker("summarize".into()), "do[1].b".to_string()),
                (channel("http"), "do[2].c.fork.branches[0].d".to_string()),
                (
                    Need::Runner("HTTP_REQUEST".into()),
                    "do[2].c.fork.branches[0].d".to_string()
                ),
                (
                    Need::Worker("tagger".into()),
                    "do[2].c.fork.branches[1].e".to_string()
                ),
                (
                    Need::Runner("COMMAND".into()),
                    "do[3].f.try[0].g".to_string()
                ),
                (
                    Need::Channel(ChannelName::Default),
                    "do[3].f.try[0].g".to_string()
                ),
                (
                    Need::Runner("PYTHON_COMMAND".into()),
                    "do[3].f.catch.do[0].h".to_string()
                ),
                (
                    Need::Channel(ChannelName::Default),
                    "do[3].f.catch.do[0].h".to_string()
                ),
                (Need::Runner("DOCKER".into()), "do[4].i.do[0].j".to_string()),
                (
                    Need::Channel(ChannelName::Default),
                    "do[4].i.do[0].j".to_string()
                ),
                (Need::Runner("GRPC".into()), "do[5].k".to_string()),
                (Need::Channel(ChannelName::Default), "do[5].k".to_string()),
                (
                    Need::Runner("HTTP_REQUEST".into()),
                    "do[6].l.do[0].m".to_string()
                ),
                (
                    Need::Channel(ChannelName::Default),
                    "do[6].l.do[0].m".to_string()
                ),
            ]
        );
        assert!(analysis.unresolved.is_empty());
        assert!(analysis
            .requirements
            .iter()
            .all(|r| r.origin == IssueOrigin::WorkflowTask));
    }

    #[tokio::test]
    async fn names_on_workflow_input_resolve_and_others_are_listed_unresolved() {
        let definition = r#"
do:
  - single:
      run:
        function:
          workerName: '${ "memories-thread-summary-single-" + $workflow.input.output_language }'
          arguments: {}
  - perThread:
      run:
        runner:
          name: LLM
          options: { channel: '${ $thread.channel }' }
          arguments: {}
  - templated:
      run:
        worker: { name: '$${ worker_name }', arguments: {} }
  - unset:
      run:
        runner:
          name: LLM
          options: { channel: '${ $workflow.input.channel }' }
          arguments: {}
"#;
        let analysis = analyze_text(definition, Some(json!({"output_language": "ja"}))).await;
        let needs = needs(&analysis);
        assert!(needs.contains(&(
            Need::Worker("memories-thread-summary-single-ja".into()),
            "do[0].single".to_string()
        )));
        // An expression evaluating to null names the default channel.
        assert!(needs.contains(&(
            Need::Channel(ChannelName::Default),
            "do[3].unset".to_string()
        )));
        assert_eq!(
            analysis
                .unresolved
                .iter()
                .map(|u| (u.kind, u.task_path.as_str()))
                .collect::<Vec<_>>(),
            vec![
                (DependencyKind::Worker, "do[2].templated"),
                (DependencyKind::Channel, "do[1].perThread"),
            ]
        );
    }

    #[tokio::test]
    async fn schema_defaults_fill_the_input_and_other_schemas_leave_empty_results_open() {
        let with_document = r#"
input:
  schema:
    document:
      type: object
      properties:
        channel: { type: string, default: llm }
        worker: { type: object, properties: { lang: { type: string, default: ja } } }
do:
  - a:
      run:
        runner:
          name: LLM
          options: { channel: '${ $workflow.input.channel }' }
          arguments: {}
  - b:
      run:
        worker: { name: '${ "w-" + $workflow.input.worker.lang }', arguments: {} }
  - c:
      run:
        runner: { name: LLM, options: { channel: "" }, arguments: {} }
"#;
        let analysis = analyze_text(with_document, Some(json!({"worker": {}}))).await;
        let found = needs(&analysis);
        assert!(found.contains(&(channel("llm"), "do[0].a".to_string())));
        assert!(found.contains(&(Need::Worker("w-ja".into()), "do[1].b".to_string())));
        // A literal empty channel is the default channel whatever the schema.
        assert!(found.contains(&(Need::Channel(ChannelName::Default), "do[2].c".to_string())));
        assert!(analysis.unresolved.is_empty(), "{:?}", analysis.unresolved);

        let with_resource = r#"
input:
  schema:
    resource: { endpoint: "https://example.com/schema.json" }
do:
  - a:
      run:
        runner:
          name: LLM
          options: { channel: '${ $workflow.input.channel }' }
          arguments: {}
"#;
        let analysis = analyze_text(with_resource, Some(json!({}))).await;
        assert!(!needs(&analysis)
            .iter()
            .any(|(need, _)| matches!(need, Need::Channel(_))));
        assert_eq!(analysis.unresolved.len(), 1);
        assert_eq!(analysis.unresolved[0].kind, DependencyKind::Channel);
    }

    #[tokio::test]
    async fn definitions_with_many_yaml_aliases_are_not_read() {
        let mut definition = String::from("a: &a [x, x]\n");
        for i in 0..20 {
            definition.push_str(&format!("b{i}: [*a, *a]\n"));
        }
        let analysis = analyze_text(&definition, None).await;
        assert_eq!(analysis.notices.len(), 1);
        assert!(analysis.notices[0]
            .detail
            .as_deref()
            .unwrap_or_default()
            .contains("aliases"));
        let few = "a: &a [x]\nb: *a\ndo: []\n";
        assert!(analyze_text(few, None).await.notices.is_empty());
    }

    #[tokio::test]
    async fn nesting_beyond_the_limit_is_noticed() {
        // Each level runs the next with another input, so no level repeats a read.
        let definition = r#"
do:
  - again:
      run:
        workflow:
          workflowData: |
            do:
              - again:
                  run:
                    workflow:
                      workflowData: |
                        do:
                          - again:
                              run:
                                workflow:
                                  workflowData: |
                                    do:
                                      - again:
                                          run:
                                            workflow: { workflowData: "do: []", input: { d: 4 } }
                                  input: { d: 3 }
                      input: { d: 2 }
          input: { d: 1 }
"#;
        let analysis = analyze_text(definition, None).await;
        assert!(analysis.notices.iter().any(|n| n
            .detail
            .as_deref()
            .unwrap_or_default()
            .contains("nested more than 3")));
    }

    #[tokio::test]
    async fn an_object_input_of_a_workflow_runner_call_is_resolved() {
        let definition = r#"
do:
  - call:
      run:
        runner:
          name: WORKFLOW
          arguments:
            workflowData: "do: [ { a: { run: { worker: { name: '${ \"w-\" + $workflow.input.k }', arguments: {} } } } } ]"
            input: { k: '${ $workflow.input.kind }' }
"#;
        let analysis = analyze_text(definition, Some(json!({"kind": "z"}))).await;
        assert!(needs(&analysis)
            .iter()
            .any(|(need, _)| *need == Need::Worker("w-z".into())));
    }

    #[tokio::test]
    async fn a_nested_workflow_reads_its_own_input_not_the_parents() {
        let definition = r#"
do:
  - child:
      run:
        workflow:
          workflowData: |
            do:
              - inner:
                  run:
                    worker: { name: '${ "w-" + $workflow.input.kind }', arguments: {} }
          input: { kind: '${ $workflow.input.child_kind }' }
  - unknownChild:
      run:
        workflow:
          workflowData: |
            do:
              - inner:
                  run:
                    worker: { name: '${ "w-" + $workflow.input.kind }', arguments: {} }
          input: { kind: '${ $task.x }' }
"#;
        let analysis = analyze_text(
            definition,
            Some(json!({"kind": "parent", "child_kind": "child"})),
        )
        .await;
        let needs = needs(&analysis);
        assert!(needs.contains(&(
            Need::Worker("w-child".into()),
            "do[0].child > do[0].inner".to_string()
        )));
        assert!(!needs
            .iter()
            .any(|(need, _)| *need == Need::Worker("w-parent".into())));
        assert!(needs.contains(&(Need::Runner("WORKFLOW".into()), "do[0].child".to_string())));
        assert!(analysis
            .unresolved
            .iter()
            .any(|u| u.task_path == "do[1].unknownChild > do[0].inner"));
    }

    fn required_workers(analysis: &Analysis) -> Vec<String> {
        needs(analysis)
            .into_iter()
            .filter_map(|(need, _)| match need {
                Need::Worker(name) => Some(name),
                _ => None,
            })
            .collect()
    }

    fn rejections(analysis: &Analysis) -> Vec<String> {
        analysis
            .notices
            .iter()
            .filter(|n| n.code == NoticeCode::WorkflowSourceRejected)
            .map(|n| n.detail.clone().unwrap_or_default())
            .collect()
    }

    #[test]
    fn the_source_is_chosen_as_jobworkerp_chooses_it() {
        use SourceChoice::*;
        for allow in [false, true] {
            assert_eq!(choose_source(true, false, allow), Settings);
            assert_eq!(choose_source(false, true, allow), Arguments);
            assert_eq!(choose_source(false, false, allow), Missing);
        }
        assert_eq!(choose_source(true, true, false), Rejected);
        assert_eq!(choose_source(true, true, true), Arguments);
    }

    #[test]
    fn only_a_true_flag_in_either_spelling_allows_the_override() {
        for (settings, allowed) in [
            (json!({"allowWorkflowSourceOverride": true}), true),
            (json!({"allow_workflow_source_override": true}), true),
            (json!({"allowWorkflowSourceOverride": false}), false),
            (json!({"allowWorkflowSourceOverride": "true"}), false),
            (json!({}), false),
        ] {
            assert_eq!(
                allows_source_override(Some(&settings)),
                allowed,
                "{settings}"
            );
        }
        assert!(!allows_source_override(None));
    }

    #[test]
    fn a_literal_source_is_taken_as_written() {
        let cases = [
            (
                json!({"workflowData": "do: []"}),
                Some(Source::Text("do: []".to_string())),
            ),
            (
                json!({"workflow_data": {"do": []}}),
                Some(Source::Parsed(json!({"do": []}))),
            ),
            (
                json!({"workflowUrl": "https://x/w.yaml"}),
                Some(Source::Url("https://x/w.yaml".to_string())),
            ),
            (
                json!({"workflow_url": "https://x/w.yaml"}),
                Some(Source::Url("https://x/w.yaml".to_string())),
            ),
            // Data wins over a URL, as only one of the oneof can be set.
            (
                json!({"workflowData": "do: []", "workflowUrl": "https://x/w.yaml"}),
                Some(Source::Text("do: []".to_string())),
            ),
            // An empty URL is set but names nothing to fetch.
            (json!({"workflowUrl": ""}), None),
            (json!({"workflowUrl": null, "workflowData": null}), None),
            (
                json!({"workflowSource": {"workflowUrl": "https://x/w.yaml"}}),
                None,
            ),
            (json!({}), None),
        ];
        for (holder, expected) in cases {
            assert_eq!(literal_source(&holder), expected, "{holder}");
        }
    }

    #[test]
    fn a_definition_is_any_non_null_workflow_field() {
        for holder in [
            json!({"workflowData": "do: []"}),
            json!({"workflow_data": "do: []"}),
            json!({"workflowUrl": "https://x/w.yaml"}),
            json!({"workflow_url": ""}),
        ] {
            assert!(has_definition(Some(&holder)), "{holder}");
        }
        for holder in [
            json!({}),
            json!({"workflowData": null}),
            json!({"workflowContext": "{}"}),
            // The oneof's name is not a JSON field: the client drops it when encoding.
            json!({"workflowSource": {"workflowUrl": "https://x/w.yaml"}}),
            json!({"workflow_source": {"workflow_url": "https://x/w.yaml"}}),
        ] {
            assert!(!has_definition(Some(&holder)), "{holder}");
        }
        assert!(!has_definition(None));
    }

    #[tokio::test]
    async fn a_workflow_runner_call_follows_jobworkerps_source_rule() {
        let definition = r#"
do:
  - rejected:
      run:
        runner:
          name: WORKFLOW
          settings: { workflowData: "do: [ { s: { run: { worker: { name: from-settings-1, arguments: {} } } } } ]" }
          arguments:
            workflowData: "do: [ { a: { run: { worker: { name: from-args-1, arguments: {} } } } } ]"
            input: '{}'
  - rejectedByFalse:
      run:
        runner:
          name: WORKFLOW
          settings:
            workflowData: "do: [ { s: { run: { worker: { name: from-settings-2, arguments: {} } } } } ]"
            allowWorkflowSourceOverride: false
          arguments:
            workflowUrl: https://example.com/w.yaml
            input: '{}'
  - allowed:
      run:
        runner:
          name: WORKFLOW
          settings:
            workflowData: "do: [ { s: { run: { worker: { name: from-settings-3, arguments: {} } } } } ]"
            allow_workflow_source_override: true
          arguments:
            workflowData: "do: [ { a: { run: { worker: { name: '${ \"from-args-\" + $workflow.input.k }', arguments: {} } } } } ]"
            input: '{"k": "3"}'
  - settingsWithoutDefinition:
      run:
        runner:
          name: WORKFLOW
          settings: { workflowContext: "{}" }
          arguments:
            workflowData: "do: [ { a: { run: { worker: { name: from-args-4, arguments: {} } } } } ]"
            input: '{}'
  - withoutInput:
      run:
        runner:
          name: WORKFLOW
          settings: { workflowData: "do: [ { s: { run: { worker: { name: '${ \"from-settings-\" + $workflow.input.k }', arguments: {} } } } } ]" }
          arguments:
            workflowData: "do: [ { a: { run: { worker: { name: ignored, arguments: {} } } } } ]"
            k: "5"
"#;
        let analysis = analyze_text(definition, None).await;
        let workers = required_workers(&analysis);
        for absent in [
            "from-settings-1",
            "from-args-1",
            "from-settings-2",
            "from-settings-3",
            "ignored",
        ] {
            assert!(
                !workers.contains(&absent.to_string()),
                "{absent}: {workers:?}"
            );
        }
        for present in ["from-args-3", "from-args-4", "from-settings-5"] {
            assert!(
                workers.contains(&present.to_string()),
                "{present}: {workers:?}"
            );
        }
        // The rejected URL is not fetched: no notice says it could not be read.
        assert!(
            !analysis
                .notices
                .iter()
                .any(|n| n.code == NoticeCode::DefinitionUnavailable),
            "{:?}",
            analysis.notices
        );
        let rejected = rejections(&analysis);
        assert_eq!(rejected.len(), 2, "{rejected:?}");
        assert!(
            rejected.iter().any(|d| d.starts_with("do[0].rejected:")),
            "{rejected:?}"
        );
        assert!(
            rejected
                .iter()
                .any(|d| d.starts_with("do[1].rejectedByFalse:")),
            "{rejected:?}"
        );
        assert!(rejected
            .iter()
            .all(|d| d.contains("allow_workflow_source_override")));
    }

    #[tokio::test]
    async fn a_rejection_in_a_nested_workflow_names_its_task_path() {
        let definition = r#"
do:
  - outer:
      run:
        workflow:
          workflowData: |
            do:
              - inner:
                  run:
                    runner:
                      name: WORKFLOW
                      settings: { workflowUrl: https://example.com/s.yaml }
                      arguments: { workflowUrl: https://example.com/a.yaml, input: '{}' }
"#;
        let analysis = analyze_text(definition, None).await;
        let rejected = rejections(&analysis);
        assert_eq!(rejected.len(), 1, "{rejected:?}");
        assert!(
            rejected[0].starts_with("do[0].outer > do[0].inner:"),
            "{rejected:?}"
        );
    }

    #[tokio::test]
    async fn urls_are_fetched_once_and_nesting_is_bounded() {
        let looping = r#"
do:
  - again:
      run:
        workflow: { workflowUrl: SELF, input: {} }
  - w:
      run:
        worker: { name: in-fetched, arguments: {} }
"#;
        // The definition names its own URL, known only once the server is bound.
        let body_server = serve_self_referencing(looping).await;
        let analysis = analyze(
            Source::Url(body_server.0.clone()),
            Some(json!({})),
            &fetcher(),
        )
        .await;
        assert!(needs(&analysis)
            .iter()
            .any(|(need, _)| *need == Need::Worker("in-fetched".into())));
        assert_eq!(body_server.1.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    async fn serve_self_referencing(
        template: &str,
    ) -> (String, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/wf.yaml", listener.local_addr().unwrap());
        let body = template.replace("SELF", &url);
        let hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = hits.clone();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let mut request = [0u8; 4096];
                let _ = socket.read(&mut request).await;
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = socket.write_all(response.as_bytes()).await;
            }
        });
        (url, hits)
    }

    #[tokio::test]
    async fn unreadable_and_local_definitions_become_notices() {
        let broken = analyze_text("do: [ {", None).await;
        assert_eq!(broken.notices.len(), 1);
        assert_eq!(broken.notices[0].code, NoticeCode::DefinitionUnavailable);
        assert!(!broken.notices[0]
            .detail
            .as_deref()
            .unwrap_or_default()
            .contains("do: ["));

        let local = analyze(
            Source::Url("/srv/workflows/a.yaml".to_string()),
            None,
            &fetcher(),
        )
        .await;
        assert_eq!(local.notices[0].code, NoticeCode::LocalWorkflowPath);

        let unreachable = analyze(
            Source::Url("http://127.0.0.1:9/a.yaml".to_string()),
            None,
            &fetcher(),
        )
        .await;
        assert_eq!(
            unreachable.notices[0].code,
            NoticeCode::DefinitionUnavailable
        );
    }
}
