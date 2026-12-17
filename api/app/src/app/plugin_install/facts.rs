//! What jobworkerp answers, turned into the facts the compatibility check reads.

use super::model::{
    AbiVersion, Capabilities, GpuFacts, HostFacts, InstalledFacts, InstalledState, ServerProbe,
    Unavailable,
};
use crate::app::server_operation::WorkerInstanceInfo;
use jobworkerp_client::client::plugin::PluginServiceError;
use jobworkerp_client::jobworkerp::data::{
    InstalledPlugin, InstalledPluginState, PluginInstallCapabilities,
    PluginInstallUnavailableReason,
};
use proto::jobworkerp_conductor::data::{ServerInstalledPlugin, ServerInstalledPluginState};

/// The answer of `PluginService.GetCapabilities`, or why there was none.
pub(crate) fn probe_of(
    answer: Result<PluginInstallCapabilities, PluginServiceError>,
) -> ServerProbe {
    let c = match answer {
        Ok(c) => c,
        Err(e) => {
            return match e.code() {
                Some(tonic::Code::Unauthenticated) => ServerProbe::AuthRequired,
                Some(tonic::Code::Unimplemented) => ServerProbe::Unsupported,
                _ => ServerProbe::Unreachable(e.to_string()),
            }
        }
    };
    // Without it nothing can be said about what the server loads; never the case in practice.
    let Some(abi) = c.abi else {
        return ServerProbe::Unreachable(
            "the server did not report the plugin ABI it loads".to_string(),
        );
    };
    let unavailable = (!c.enabled).then(|| {
        match c
            .unavailable_reason
            .map(PluginInstallUnavailableReason::try_from)
        {
            Some(Ok(PluginInstallUnavailableReason::Disabled)) => Unavailable::InstallDisabled,
            Some(Ok(PluginInstallUnavailableReason::Scalable)) => Unavailable::Scalable,
            Some(Ok(PluginInstallUnavailableReason::Unspecified)) | None => {
                Unavailable::Other("the server gave no reason".to_string())
            }
            Some(Err(_)) => Unavailable::Other(format!(
                "a reason this conductor does not know ({})",
                c.unavailable_reason.unwrap_or_default()
            )),
        }
    });
    ServerProbe::Capabilities(Capabilities {
        enabled: c.enabled,
        unavailable,
        target: c.target,
        abi: AbiVersion {
            major: abi.major,
            minor: abi.minor,
        },
        max_bytes: c.max_file_bytes,
        free_bytes: c.free_bytes,
        // Every x86_64 CPU is at level 1 or above: a 0 says nothing.
        x86_64_level: c.x86_64_level.filter(|level| *level > 0),
        cuda_libraries: c.cuda_libraries.map(|libraries| libraries.loadable),
    })
}

/// The hosts of the active worker instances taken together; None when none reports what it
/// runs on (no active instance, or a jobworkerp before 0.26.0). Right after a standalone
/// restart the old and new instance may both be active: their GPUs are counted together, and
/// one GPU that meets a requirement is enough.
pub(crate) fn host_facts(active: &[WorkerInstanceInfo]) -> Option<HostFacts> {
    let mut hosts = active
        .iter()
        .filter_map(|i| i.host_info.as_ref())
        .peekable();
    let first = hosts.peek()?;
    let (os_name, os_version) = (first.os_name.clone(), first.os_version.clone());
    let gpus = hosts
        .flat_map(|h| &h.gpus)
        .map(|g| GpuFacts {
            name: g.name.clone(),
            compute_capability: g.compute_capability.clone(),
            driver_version: g.driver_version.clone(),
        })
        .collect();
    Some(HostFacts {
        os_name,
        os_version,
        gpus,
    })
}

/// A state a newer jobworkerp added reads as not loaded: nothing is then taken as already in
/// place, and jobworkerp registers the plugin again on install.
pub(crate) fn installed_state(state: i32) -> InstalledState {
    match InstalledPluginState::try_from(state) {
        Ok(InstalledPluginState::Loaded) => InstalledState::Loaded,
        Ok(InstalledPluginState::LoadedFromOtherPath) => InstalledState::LoadedFromOtherPath,
        Ok(InstalledPluginState::FilesOnly) => InstalledState::FilesOnly,
        Ok(InstalledPluginState::NotLoaded | InstalledPluginState::Unspecified) | Err(_) => {
            InstalledState::NotLoaded
        }
    }
}

/// The runner names the name clash is judged by. Without the installed list the plugin's own
/// runner cannot be told from another's, and a name clash would be reported for a plugin that
/// only needs an update; jobworkerp's install still refuses a real clash.
pub(crate) fn runner_names_to_judge(
    installed: Option<&[InstalledPlugin]>,
    runner_names: Option<Vec<String>>,
) -> Option<Vec<String>> {
    installed.and(runner_names)
}

/// What the server has of the plugin. A runner is preferred to files left without one (with
/// several runner rows, jobworkerp lists each; any of them shows the plugin is there).
pub(crate) fn installed_entry<'a>(
    plugin_id: &str,
    installed: &'a [InstalledPlugin],
) -> Option<&'a InstalledPlugin> {
    let mut entries = installed.iter().filter(|p| p.plugin_id == plugin_id);
    entries
        .clone()
        .find(|p| installed_state(p.state) != InstalledState::FilesOnly)
        .or_else(|| entries.next())
}

pub(crate) fn installed_facts(entry: &InstalledPlugin) -> InstalledFacts {
    let artifact = entry.artifact.as_ref();
    InstalledFacts {
        runner_name: entry.runner_name.clone(),
        state: installed_state(entry.state),
        version: artifact.map(|a| a.version.clone()),
        variant: artifact.map(|a| a.variant.clone()),
        sha256: artifact.map(|a| a.sha256.clone()),
    }
}

/// The entry as the admin API shows it. Unlike the check, a state this conductor does not know
/// is shown as unknown.
pub(crate) fn installed_view(entry: &InstalledPlugin) -> ServerInstalledPlugin {
    let state = match InstalledPluginState::try_from(entry.state) {
        Ok(InstalledPluginState::Loaded) => ServerInstalledPluginState::Loaded,
        Ok(InstalledPluginState::NotLoaded) => ServerInstalledPluginState::NotLoaded,
        Ok(InstalledPluginState::LoadedFromOtherPath) => {
            ServerInstalledPluginState::LoadedFromOtherPath
        }
        Ok(InstalledPluginState::FilesOnly) => ServerInstalledPluginState::FilesOnly,
        Ok(InstalledPluginState::Unspecified) | Err(_) => ServerInstalledPluginState::Unspecified,
    };
    let artifact = entry.artifact.as_ref();
    ServerInstalledPlugin {
        plugin_id: entry.plugin_id.clone(),
        runner_name: entry.runner_name.clone(),
        state: state as i32,
        version: artifact.map(|a| a.version.clone()),
        variant: artifact.map(|a| a.variant.clone()),
        sha256: artifact.map(|a| a.sha256.clone()),
        runner_id: entry.runner_id.map(|id| id.value),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::server_operation::HostInfo;
    use jobworkerp_client::jobworkerp::data::{
        CudaLibraries, GpuInfo, PluginAbiVersion, PluginArtifact,
    };

    /// As a jobworkerp before 0.28.0 answers: no CPU level, no CUDA libraries.
    fn capabilities(enabled: bool, reason: Option<i32>) -> PluginInstallCapabilities {
        PluginInstallCapabilities {
            enabled,
            unavailable_reason: reason,
            target: "x86_64-unknown-linux-gnu".to_string(),
            abi: Some(PluginAbiVersion { major: 1, minor: 1 }),
            max_file_bytes: 1 << 30,
            free_bytes: Some(5 << 30),
            x86_64_level: None,
            cuda_libraries: None,
        }
    }

    fn probed(answer: PluginInstallCapabilities) -> Capabilities {
        match probe_of(Ok(answer)) {
            ServerProbe::Capabilities(c) => c,
            other => panic!("unexpected {other:?}"),
        }
    }

    fn unavailable(probe: ServerProbe) -> Option<Unavailable> {
        match probe {
            ServerProbe::Capabilities(c) => c.unavailable,
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn capabilities_are_read_as_reported() {
        assert_eq!(
            probe_of(Ok(capabilities(true, None))),
            ServerProbe::Capabilities(Capabilities {
                enabled: true,
                unavailable: None,
                target: "x86_64-unknown-linux-gnu".to_string(),
                abi: AbiVersion { major: 1, minor: 1 },
                max_bytes: 1 << 30,
                free_bytes: Some(5 << 30),
                x86_64_level: None,
                cuda_libraries: None,
            })
        );
    }

    #[test]
    fn the_cpu_level_and_the_cuda_libraries_are_read_when_reported() {
        let reported = probed(PluginInstallCapabilities {
            x86_64_level: Some(3),
            cuda_libraries: Some(CudaLibraries {
                loadable: vec!["libcudart.so.13".to_string()],
            }),
            ..capabilities(true, None)
        });
        assert_eq!(reported.x86_64_level, Some(3));
        assert_eq!(
            reported.cuda_libraries,
            Some(vec!["libcudart.so.13".to_string()])
        );
        // Probed and none found is not the same as not probed.
        let none_found = probed(PluginInstallCapabilities {
            cuda_libraries: Some(CudaLibraries { loadable: vec![] }),
            ..capabilities(true, None)
        });
        assert_eq!(none_found.cuda_libraries, Some(vec![]));
        // No x86_64 CPU is below level 1: a 0 is no report.
        let zero = probed(PluginInstallCapabilities {
            x86_64_level: Some(0),
            ..capabilities(true, None)
        });
        assert_eq!(zero.x86_64_level, None);
    }

    #[test]
    fn a_server_that_does_not_install_says_why() {
        let reason = |r: PluginInstallUnavailableReason| Some(r as i32);
        assert_eq!(
            unavailable(probe_of(Ok(capabilities(
                false,
                reason(PluginInstallUnavailableReason::Disabled)
            )))),
            Some(Unavailable::InstallDisabled)
        );
        assert_eq!(
            unavailable(probe_of(Ok(capabilities(
                false,
                reason(PluginInstallUnavailableReason::Scalable)
            )))),
            Some(Unavailable::Scalable)
        );
        assert!(matches!(
            unavailable(probe_of(Ok(capabilities(false, None)))),
            Some(Unavailable::Other(_))
        ));
        assert!(matches!(
            unavailable(probe_of(Ok(capabilities(false, Some(99))))),
            Some(Unavailable::Other(m)) if m.contains("99")
        ));
    }

    #[test]
    fn errors_tell_an_old_server_and_a_token_from_an_unreachable_one() {
        let probe = |s: tonic::Status| probe_of(Err(PluginServiceError::from_status(s)));
        assert_eq!(
            probe(tonic::Status::unimplemented("no such service")),
            ServerProbe::Unsupported
        );
        assert_eq!(
            probe(tonic::Status::unauthenticated("token")),
            ServerProbe::AuthRequired
        );
        assert!(matches!(
            probe(tonic::Status::unavailable("connection refused")),
            ServerProbe::Unreachable(m) if m.contains("connection refused")
        ));
        let mut no_abi = capabilities(true, None);
        no_abi.abi = None;
        assert!(matches!(probe_of(Ok(no_abi)), ServerProbe::Unreachable(_)));
    }

    fn instance(host: Option<HostInfo>) -> WorkerInstanceInfo {
        WorkerInstanceInfo {
            id: 1,
            ip_address: "10.0.0.1".to_string(),
            hostname: None,
            channels: vec![],
            registered_at: 0,
            last_heartbeat: 0,
            host_info: host,
            host_status: None,
        }
    }

    fn host(os_version: &str, gpus: &[(&str, Option<&str>)]) -> HostInfo {
        HostInfo {
            os_name: "linux".to_string(),
            os_version: os_version.to_string(),
            gpus: gpus
                .iter()
                .map(|(name, cc)| GpuInfo {
                    name: name.to_string(),
                    compute_capability: cc.map(str::to_string),
                    driver_version: Some("570.86.15".to_string()),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
    }

    #[test]
    fn the_gpus_of_all_active_instances_count_and_the_first_names_the_os() {
        let facts = host_facts(&[
            instance(None),
            instance(Some(host("24.04", &[("RTX 4090", Some("8.9"))]))),
            instance(Some(host("22.04", &[("A100", None)]))),
        ])
        .unwrap();
        assert_eq!(facts.os_name, "linux");
        assert_eq!(facts.os_version, "24.04");
        assert_eq!(
            facts.gpus,
            [
                GpuFacts {
                    name: "RTX 4090".to_string(),
                    compute_capability: Some("8.9".to_string()),
                    driver_version: Some("570.86.15".to_string()),
                },
                GpuFacts {
                    name: "A100".to_string(),
                    compute_capability: None,
                    driver_version: Some("570.86.15".to_string()),
                },
            ]
        );
    }

    #[test]
    fn without_a_reported_host_nothing_is_known() {
        assert_eq!(host_facts(&[]), None);
        assert_eq!(host_facts(&[instance(None)]), None);
    }

    fn installed(id: &str, state: InstalledPluginState, version: Option<&str>) -> InstalledPlugin {
        InstalledPlugin {
            plugin_id: id.to_string(),
            runner_id: None,
            runner_name: if state == InstalledPluginState::FilesOnly {
                String::new()
            } else {
                "whisper".to_string()
            },
            state: state as i32,
            artifact: version.map(|v| PluginArtifact {
                version: v.to_string(),
                variant: "cpu".to_string(),
                file_name: "libwhisper.so".to_string(),
                size: 1,
                sha256: "a".repeat(64),
                installed_at: 0,
            }),
            loaded_path: None,
        }
    }

    #[test]
    fn the_plugins_runner_is_preferred_to_files_left_behind() {
        let list = [
            installed("other", InstalledPluginState::Loaded, Some("9.0.0")),
            installed("whisper", InstalledPluginState::FilesOnly, Some("0.1.1")),
            installed("whisper", InstalledPluginState::Loaded, Some("0.1.2")),
        ];
        assert_eq!(
            installed_entry("whisper", &list).map(installed_facts),
            Some(InstalledFacts {
                runner_name: "whisper".to_string(),
                state: InstalledState::Loaded,
                version: Some("0.1.2".to_string()),
                variant: Some("cpu".to_string()),
                sha256: Some("a".repeat(64)),
            })
        );
        let files_only = installed_facts(installed_entry("whisper", &list[1..2]).unwrap());
        assert_eq!(files_only.state, InstalledState::FilesOnly);
        assert_eq!(installed_entry("absent", &list), None);
    }

    #[test]
    fn runner_names_are_judged_only_with_the_installed_list() {
        let names = || Some(vec!["whisper".to_string()]);
        let list = [installed(
            "whisper",
            InstalledPluginState::Loaded,
            Some("0.1.2"),
        )];
        assert_eq!(runner_names_to_judge(Some(&list), names()), names());
        assert_eq!(runner_names_to_judge(Some(&[]), names()), names());
        assert_eq!(runner_names_to_judge(None, names()), None);
        assert_eq!(runner_names_to_judge(Some(&list), None), None);
    }

    #[test]
    fn the_view_shows_the_runner_and_unknown_states_as_unknown() {
        let mut entry = installed("whisper", InstalledPluginState::Loaded, Some("0.1.2"));
        entry.runner_id = Some(jobworkerp_client::jobworkerp::data::RunnerId { value: 9 });
        let view = installed_view(&entry);
        assert_eq!(view.state, ServerInstalledPluginState::Loaded as i32);
        assert_eq!(
            (view.runner_id, view.version.as_deref()),
            (Some(9), Some("0.1.2"))
        );
        entry.state = 42;
        assert_eq!(
            installed_view(&entry).state,
            ServerInstalledPluginState::Unspecified as i32
        );
    }

    #[test]
    fn an_entry_without_its_record_has_no_version_and_unknown_states_are_not_loaded() {
        let facts = installed_facts(&installed("whisper", InstalledPluginState::NotLoaded, None));
        assert_eq!(
            (facts.version, facts.variant, facts.sha256),
            (None, None, None)
        );
        assert_eq!(installed_state(42), InstalledState::NotLoaded);
        assert_eq!(
            installed_state(InstalledPluginState::LoadedFromOtherPath as i32),
            InstalledState::LoadedFromOtherPath
        );
    }
}
