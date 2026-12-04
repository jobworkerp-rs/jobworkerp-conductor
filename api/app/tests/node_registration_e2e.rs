//! Integration tests of `NodeRegistrationAppImpl` over a real RDB: how
//! jobworkerp nodes register themselves, stay alive, and leave.

#[path = "support/test_rdb.rs"]
#[allow(dead_code)]
mod test_rdb;

use app::app::jobworkerp_server::{JobworkerpServerApp, JobworkerpServerAppImpl};
use app::app::node_registration::{
    NodeRegistrationApp, NodeRegistrationAppImpl, NodeRegistrationError, NodeRegistrationSettings,
};
use app::app::notification::ConfigChangeNotificationServiceImpl;
use infra::infra::jobworkerp_node::rdb::{JobworkerpNodeRepositoryImpl, MAX_KEY_CHARS};
use infra::infra::jobworkerp_server::rdb::JobworkerpServerRepositoryImpl;
use infra::infra::IdGeneratorWrapper;
use jobworkerp_client::jobworkerp_outbound::registry::v1::{
    NodeHeartbeatRequest, NodeKind, RegisterNodeRequest, UnregisterNodeRequest,
};
use memory_utils::cache::stretto::{new_memory_cache, MemoryCacheConfig};
use proto::jobworkerp_conductor::data::{JobworkerpServerData, JobworkerpServerId};
use shared::notification::service::{ConfigChangeEventReceiver, ConfigChangeNotificationService};
use std::sync::Arc;
use std::time::Duration;
use test_rdb::run;

const TOKEN: &str = "join-secret";

struct Harness {
    app: NodeRegistrationAppImpl,
    servers: Arc<JobworkerpServerAppImpl>,
    events: Box<dyn ConfigChangeEventReceiver>,
}

async fn setup(heartbeat_interval: Duration) -> Harness {
    let pool = test_rdb::setup_pool().await;
    test_rdb::clean_test_tables(pool).await;
    let notification = Arc::new(
        ConfigChangeNotificationServiceImpl::new_memory_default().expect("in-memory notification"),
    );
    let events = notification
        .subscribe()
        .await
        .expect("subscribe to changes");
    let servers = Arc::new(JobworkerpServerAppImpl::new(
        JobworkerpServerRepositoryImpl::new(IdGeneratorWrapper::new(), pool),
        new_memory_cache(&MemoryCacheConfig::default()),
        notification,
    ));
    let app = NodeRegistrationAppImpl::new(
        servers.clone(),
        JobworkerpNodeRepositoryImpl::new(pool),
        NodeRegistrationSettings {
            join_token: Some(TOKEN.to_string()),
            heartbeat_interval,
        },
    );
    Harness {
        app,
        servers,
        events,
    }
}

fn register(name: &str, url: &str, registrar_id: &str) -> RegisterNodeRequest {
    RegisterNodeRequest {
        name: name.to_string(),
        url: url.to_string(),
        kind: NodeKind::Standalone as i32,
        version: "0.26.0".to_string(),
        description: Some(format!("node {name}")),
        registrar_id: registrar_id.to_string(),
        join_token: TOKEN.to_string(),
    }
}

fn heartbeat(name: &str, registrar_id: &str) -> NodeHeartbeatRequest {
    NodeHeartbeatRequest {
        name: name.to_string(),
        registrar_id: registrar_id.to_string(),
        join_token: TOKEN.to_string(),
    }
}

fn unregister(name: &str, registrar_id: &str) -> UnregisterNodeRequest {
    UnregisterNodeRequest {
        name: name.to_string(),
        registrar_id: registrar_id.to_string(),
        join_token: TOKEN.to_string(),
    }
}

impl Harness {
    /// Change events sent so far, waiting briefly for the last one.
    async fn drain_events(&mut self) -> usize {
        let mut count = 0;
        while let Ok(Ok(Some(_))) =
            tokio::time::timeout(Duration::from_millis(200), self.events.receive()).await
        {
            count += 1;
        }
        count
    }

    async fn server(&self, name: &str) -> JobworkerpServerData {
        self.servers
            .find_jobworkerp_server_by_name(name, None)
            .await
            .unwrap()
            .and_then(|server| server.data)
            .unwrap_or_else(|| panic!("server {name} exists"))
    }

    async fn server_id(&self, name: &str) -> Option<JobworkerpServerId> {
        self.servers
            .find_jobworkerp_server_by_name(name, None)
            .await
            .unwrap()?
            .id
    }

    async fn live_registrars(&self, name: &str) -> Option<u32> {
        let id = self.server_id(name).await?;
        self.app
            .node_statuses()
            .await
            .unwrap()
            .get(&id)
            .map(|status| status.live_registrars)
    }
}

#[test]
fn a_new_node_becomes_a_server_and_announces_the_change() {
    run(async {
        let mut h = setup(Duration::from_secs(30)).await;
        let response = h
            .app
            .register(&register("host-a", "http://192.168.1.10:9000", "r1"))
            .await
            .unwrap();
        assert_eq!(response.heartbeat_interval_sec, 30);

        let server = h.server("host-a").await;
        assert_eq!(
            (
                server.host.as_str(),
                server.port.as_str(),
                server.ssl_enabled
            ),
            ("192.168.1.10", "9000", false)
        );
        assert!(server.enabled);
        assert_eq!(server.description.as_deref(), Some("node host-a"));
        assert_eq!(h.drain_events().await, 1);
        assert_eq!(h.live_registrars("host-a").await, Some(1));
    });
}

#[test]
fn more_registrars_of_the_same_node_change_nothing_others_see() {
    run(async {
        let mut h = setup(Duration::from_secs(30)).await;
        let url = "http://192.168.1.10:9000";
        h.app
            .register(&register("host-a", url, "r1"))
            .await
            .unwrap();
        h.drain_events().await;

        h.app
            .register(&register("host-a", url, "r2"))
            .await
            .unwrap();
        h.app
            .register(&register("host-a", url, "r1"))
            .await
            .unwrap();
        assert!(
            h.app
                .heartbeat(&heartbeat("host-a", "r1"))
                .await
                .unwrap()
                .registered
        );

        assert_eq!(h.drain_events().await, 0, "no handler reloads");
        assert_eq!(h.live_registrars("host-a").await, Some(2));

        h.app.unregister(&unregister("host-a", "r1")).await.unwrap();
        assert_eq!(h.live_registrars("host-a").await, Some(1));
        h.app.unregister(&unregister("host-a", "r2")).await.unwrap();
        h.app.unregister(&unregister("host-a", "r2")).await.unwrap();
        assert_eq!(
            h.live_registrars("host-a").await,
            Some(0),
            "the node is kept, with nobody alive"
        );
    });
}

#[test]
fn an_unknown_registrar_is_told_to_register_again() {
    run(async {
        let h = setup(Duration::from_secs(30)).await;
        assert!(
            !h.app
                .heartbeat(&heartbeat("nowhere", "r1"))
                .await
                .unwrap()
                .registered
        );
        h.app
            .register(&register("host-a", "http://192.168.1.10:9000", "r1"))
            .await
            .unwrap();
        assert!(
            !h.app
                .heartbeat(&heartbeat("host-a", "r2"))
                .await
                .unwrap()
                .registered
        );
    });
}

#[test]
fn a_server_added_by_hand_is_not_taken_over() {
    run(async {
        let h = setup(Duration::from_secs(30)).await;
        h.servers
            .create_jobworkerp_server(&JobworkerpServerData {
                name: "manual".to_string(),
                host: "10.0.0.1".to_string(),
                port: "9000".to_string(),
                ssl_enabled: false,
                description: Some("managed-by: conductor-main bootstrap".to_string()),
                enabled: true,
                created_at: 0,
                updated_at: 0,
            })
            .await
            .unwrap();

        let refused = h
            .app
            .register(&register("manual", "http://10.0.0.1:9000", "r1"))
            .await
            .unwrap_err();
        assert!(
            matches!(refused, NodeRegistrationError::Refused(_)),
            "{refused:?}"
        );
        assert_eq!(h.server("manual").await.host, "10.0.0.1");
        assert_eq!(h.live_registrars("manual").await, None);
    });
}

#[test]
fn a_node_moves_only_when_nobody_else_keeps_it_at_its_address() {
    run(async {
        let mut h = setup(Duration::from_secs(30)).await;
        h.app
            .register(&register("host-a", "http://192.168.1.10:9000", "r1"))
            .await
            .unwrap();
        h.drain_events().await;

        let refused = h
            .app
            .register(&register("host-a", "http://192.168.1.20:9000", "r2"))
            .await
            .unwrap_err();
        assert!(
            matches!(refused, NodeRegistrationError::Refused(_)),
            "{refused:?}"
        );
        assert_eq!(h.server("host-a").await.host, "192.168.1.10");

        h.app.unregister(&unregister("host-a", "r1")).await.unwrap();
        h.app
            .register(&register("host-a", "https://192.168.1.20:9443", "r2"))
            .await
            .unwrap();
        let moved = h.server("host-a").await;
        assert_eq!(
            (moved.host.as_str(), moved.port.as_str(), moved.ssl_enabled),
            ("192.168.1.20", "9443", true)
        );
        assert_eq!(
            h.drain_events().await,
            1,
            "handlers reload for the new address"
        );
    });
}

#[test]
fn a_registrar_whose_heartbeats_stopped_no_longer_holds_the_address() {
    run(async {
        // Live for three intervals: 3 seconds here.
        let h = setup(Duration::from_secs(1)).await;
        h.app
            .register(&register("host-a", "http://192.168.1.10:9000", "r1"))
            .await
            .unwrap();
        assert_eq!(h.live_registrars("host-a").await, Some(1));

        tokio::time::sleep(Duration::from_millis(3_200)).await;
        assert_eq!(h.live_registrars("host-a").await, Some(0));
        h.app
            .register(&register("host-a", "http://192.168.1.20:9000", "r2"))
            .await
            .unwrap();
        assert_eq!(h.server("host-a").await.host, "192.168.1.20");
    });
}

#[test]
fn registrars_of_one_node_arriving_together_all_join_it() {
    run(async {
        let h = setup(Duration::from_secs(30)).await;
        let url = "http://192.168.1.10:9000";
        let requests = ["r1", "r2", "r3"].map(|id| register("host-a", url, id));
        let results =
            futures::future::join_all(requests.iter().map(|request| h.app.register(request))).await;
        for result in results {
            result.expect("every replica joins the node");
        }
        assert_eq!(h.live_registrars("host-a").await, Some(3));
    });
}

#[test]
fn registrars_disagreeing_on_the_address_together_are_not_settled_by_the_last_writer() {
    run(async {
        let h = setup(Duration::from_secs(30)).await;
        let (at_10, at_20) = (
            register("host-a", "http://192.168.1.10:9000", "r1"),
            register("host-a", "http://192.168.1.20:9000", "r2"),
        );
        let (first, second) = tokio::join!(h.app.register(&at_10), h.app.register(&at_20));
        let host = match (first, second) {
            (Ok(_), Err(NodeRegistrationError::Refused(_))) => "192.168.1.10",
            (Err(NodeRegistrationError::Refused(_)), Ok(_)) => "192.168.1.20",
            other => panic!("one address wins and the other is refused: {other:?}"),
        };
        assert_eq!(h.server("host-a").await.host, host);
        assert_eq!(h.live_registrars("host-a").await, Some(1));
    });
}

#[test]
fn a_registrar_of_a_removed_server_is_told_to_register_again() {
    run(async {
        let h = setup(Duration::from_secs(30)).await;
        h.app
            .register(&register("host-a", "http://192.168.1.10:9000", "r1"))
            .await
            .unwrap();
        let id = h.server_id("host-a").await.expect("registered server");
        h.servers.delete_jobworkerp_server(&id).await.unwrap();

        assert!(
            !h.app
                .heartbeat(&heartbeat("host-a", "r1"))
                .await
                .unwrap()
                .registered
        );
    });
}

#[test]
fn values_at_their_length_limits_are_accepted() {
    run(async {
        let h = setup(Duration::from_secs(30)).await;
        let name = "n".repeat(MAX_KEY_CHARS);
        let request = RegisterNodeRequest {
            version: "1".repeat(64),
            description: Some("d".repeat(1024)),
            ..register(
                &name,
                "http://192.168.1.10:9000",
                &"r".repeat(MAX_KEY_CHARS),
            )
        };
        h.app.register(&request).await.unwrap();

        let server = h.server(&name).await;
        assert_eq!(server.description, request.description);
        assert_eq!(h.live_registrars(&name).await, Some(1));
    });
}

#[test]
fn a_wrong_join_token_or_a_bad_request_is_refused() {
    run(async {
        let h = setup(Duration::from_secs(30)).await;
        let mut wrong = register("host-a", "http://192.168.1.10:9000", "r1");
        wrong.join_token = "guess".to_string();
        assert!(matches!(
            h.app.register(&wrong).await.unwrap_err(),
            NodeRegistrationError::Unauthenticated
        ));
        let mut wrong_heartbeat = heartbeat("host-a", "r1");
        wrong_heartbeat.join_token = String::new();
        assert!(matches!(
            h.app.heartbeat(&wrong_heartbeat).await.unwrap_err(),
            NodeRegistrationError::Unauthenticated
        ));

        let too_long = "x".repeat(MAX_KEY_CHARS + 1);
        for bad in [
            register("", "http://192.168.1.10:9000", "r1"),
            register("host-a", "not a url", "r1"),
            register("host-a", "http://192.168.1.10:9000", ""),
            register(&too_long, "http://192.168.1.10:9000", "r1"),
            register("host-a", "http://192.168.1.10:9000", &too_long),
            RegisterNodeRequest {
                version: "1".repeat(65),
                ..register("host-a", "http://192.168.1.10:9000", "r1")
            },
            RegisterNodeRequest {
                description: Some("d".repeat(1025)),
                ..register("host-a", "http://192.168.1.10:9000", "r1")
            },
        ] {
            assert!(
                matches!(
                    h.app.register(&bad).await.unwrap_err(),
                    NodeRegistrationError::Invalid(_)
                ),
                "{bad:?}"
            );
        }
        assert!(h
            .servers
            .find_jobworkerp_server_by_name("host-a", None)
            .await
            .unwrap()
            .is_none());
    });
}
