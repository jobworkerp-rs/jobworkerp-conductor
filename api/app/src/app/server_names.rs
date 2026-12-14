//! Servers named by callers that choose them by name (the MCP tools), resolved to their ids and
//! named again in the answer. Shared by every app with a by-name entry, so each refuses an
//! unknown, repeated or excess name the same way.

use crate::app::jobworkerp_server::{JobworkerpServerApp, JobworkerpServerAppImpl};
use crate::app::server_operation::{invalid_argument, not_registered};
use anyhow::{Context, Result};
use futures::future::try_join_all;
use proto::jobworkerp_conductor::data::JobworkerpServerId;
use shared::validation::MAX_CRON_SCHEDULER_SERVERS;
use std::collections::{HashMap, HashSet};

/// Checked by name, so the message names the server rather than its id.
pub(crate) fn distinct(names: &[String], field: &str) -> Result<()> {
    if names.len() > MAX_CRON_SCHEDULER_SERVERS {
        return Err(invalid_argument(format!(
            "at most {MAX_CRON_SCHEDULER_SERVERS} servers can be given in {field}"
        )));
    }
    let mut seen = HashSet::new();
    match names.iter().find(|name| !seen.insert(name.as_str())) {
        Some(name) => Err(invalid_argument(format!(
            "server '{name}' is given more than once in {field}"
        ))),
        None => Ok(()),
    }
}

/// Disabled servers are resolved too: each app decides what a disabled one means. One at a time
/// and in order, so the first unknown name is the one reported; the lookups are cached and few.
pub(crate) async fn resolve(
    servers: &JobworkerpServerAppImpl,
    names: Vec<&str>,
) -> Result<ServerNames> {
    let mut resolved = ServerNames::default();
    for name in names {
        if resolved.contains(name) {
            continue;
        }
        let server = servers
            .find_jobworkerp_server_by_name(name, None)
            .await?
            .ok_or_else(|| not_registered(name))?;
        let id = server.id.context("jobworkerp server id is missing")?;
        resolved.insert(name, id);
    }
    Ok(resolved)
}

/// The servers of `ids` by their current names, looked up together; a deleted server is left
/// out, so an answer names it by its id.
pub(crate) async fn name_ids(
    servers: &JobworkerpServerAppImpl,
    ids: &[JobworkerpServerId],
) -> Result<ServerNames> {
    let distinct: HashSet<JobworkerpServerId> = ids.iter().copied().collect();
    let found = try_join_all(distinct.into_iter().map(|id| async move {
        let server = servers.find_jobworkerp_server(&id, None).await?;
        Ok::<_, anyhow::Error>(server.and_then(|s| s.data).map(|data| (id, data.name)))
    }))
    .await?;
    let mut names = ServerNames::default();
    for (id, name) in found.into_iter().flatten() {
        names.insert(&name, id);
    }
    Ok(names)
}

/// The servers a request named, both ways.
#[derive(Debug, Default)]
pub(crate) struct ServerNames {
    ids: HashMap<String, JobworkerpServerId>,
    names: HashMap<JobworkerpServerId, String>,
}

impl ServerNames {
    pub(crate) fn insert(&mut self, name: &str, id: JobworkerpServerId) {
        self.ids.insert(name.to_string(), id);
        self.names.insert(id, name.to_string());
    }

    pub(crate) fn contains(&self, name: &str) -> bool {
        self.ids.contains_key(name)
    }

    pub(crate) fn id(&self, name: &str) -> Result<JobworkerpServerId> {
        self.ids
            .get(name)
            .copied()
            .ok_or_else(|| not_registered(name))
    }

    pub(crate) fn ids(&self, names: &[String]) -> Result<Vec<JobworkerpServerId>> {
        names.iter().map(|name| self.id(name)).collect()
    }

    /// Every server in an answer was named in its request; the id stands in otherwise.
    pub(crate) fn name(&self, id: JobworkerpServerId) -> String {
        self.names
            .get(&id)
            .cloned()
            .unwrap_or_else(|| id.value.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::server_operation::error_message;

    fn id(value: i64) -> JobworkerpServerId {
        JobworkerpServerId { value }
    }

    fn list(names: &[&str]) -> Vec<String> {
        names.iter().map(|n| n.to_string()).collect()
    }

    #[test]
    fn names_are_refused_when_repeated_or_too_many() {
        assert!(distinct(&list(&["a", "b"]), "servers").is_ok());
        assert_eq!(
            error_message(&distinct(&list(&["a", "b", "a"]), "servers").unwrap_err()),
            "server 'a' is given more than once in servers"
        );
        let most: Vec<String> = (0..MAX_CRON_SCHEDULER_SERVERS)
            .map(|i| format!("s{i}"))
            .collect();
        assert!(distinct(&most, "servers").is_ok());
        let many: Vec<String> = (0..=MAX_CRON_SCHEDULER_SERVERS)
            .map(|i| format!("s{i}"))
            .collect();
        let error = distinct(&many, "targets").unwrap_err();
        assert!(error_message(&error).contains("servers can be given in targets"));
    }

    #[test]
    fn a_name_maps_both_ways_and_an_unknown_one_is_not_registered() {
        let mut names = ServerNames::default();
        names.insert("a", id(1));
        assert!(names.contains("a") && !names.contains("b"));
        assert_eq!(names.ids(&list(&["a", "a"])).unwrap(), [id(1), id(1)]);
        assert_eq!(names.name(id(1)), "a");
        assert_eq!(names.name(id(2)), "2");
        assert_eq!(
            error_message(&names.ids(&list(&["a", "gone"])).unwrap_err()),
            "server 'gone' is not registered"
        );
    }
}
