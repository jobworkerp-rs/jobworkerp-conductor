//! jobworkerp nodes register themselves through the conductor's gRPC
//! listener, with the join token shared by the conductor and its nodes.

#[path = "support/conductor_process.rs"]
mod conductor_process;

use conductor_process::{find_server_by_name, ConductorProcess};
use jobworkerp_client::jobworkerp_outbound::registry::v1::{
    node_registration_service_client::NodeRegistrationServiceClient, NodeHeartbeatRequest,
    NodeKind, RegisterNodeRequest, UnregisterNodeRequest,
};
use tonic::transport::Channel;

const TOKEN: &str = "join-secret";

fn register(token: &str) -> RegisterNodeRequest {
    RegisterNodeRequest {
        name: "host-a".to_string(),
        url: "http://192.168.1.10:9000".to_string(),
        kind: NodeKind::Standalone as i32,
        version: "0.26.0".to_string(),
        description: None,
        registrar_id: "r1".to_string(),
        join_token: token.to_string(),
    }
}

fn heartbeat(registrar_id: &str) -> NodeHeartbeatRequest {
    NodeHeartbeatRequest {
        name: "host-a".to_string(),
        registrar_id: registrar_id.to_string(),
        join_token: TOKEN.to_string(),
    }
}

async fn registration_client(
    conductor: &mut ConductorProcess,
) -> NodeRegistrationServiceClient<Channel> {
    conductor.wait_until_ready();
    NodeRegistrationServiceClient::connect(conductor.url())
        .await
        .expect("connect to the conductor")
}

#[tokio::test]
async fn a_node_registers_through_the_conductor_grpc_listener() {
    let mut conductor = ConductorProcess::spawn_with_env(&[
        ("CONDUCTOR_JOIN_TOKEN", TOKEN),
        ("CONDUCTOR_NODE_HEARTBEAT_INTERVAL_SEC", "10"),
    ]);
    let mut client = registration_client(&mut conductor).await;

    let response = client.register(register(TOKEN)).await.unwrap().into_inner();
    assert_eq!(response.heartbeat_interval_sec, 10);
    let mut admin = conductor.admin_client().await;
    let server = find_server_by_name(&mut admin, "host-a")
        .await
        .and_then(|server| server.data)
        .expect("the node is a server now");
    assert_eq!(
        (server.host.as_str(), server.port.as_str()),
        ("192.168.1.10", "9000")
    );

    assert!(
        client
            .heartbeat(heartbeat("r1"))
            .await
            .unwrap()
            .into_inner()
            .registered
    );
    assert!(
        !client
            .heartbeat(heartbeat("r2"))
            .await
            .unwrap()
            .into_inner()
            .registered
    );
    client
        .unregister(UnregisterNodeRequest {
            name: "host-a".to_string(),
            registrar_id: "r1".to_string(),
            join_token: TOKEN.to_string(),
        })
        .await
        .unwrap();
    assert!(
        !client
            .heartbeat(heartbeat("r1"))
            .await
            .unwrap()
            .into_inner()
            .registered
    );
}

#[tokio::test]
async fn a_wrong_join_token_and_a_conflict_are_told_apart() {
    let mut conductor = ConductorProcess::spawn_with_env(&[("CONDUCTOR_JOIN_TOKEN", TOKEN)]);
    let mut client = registration_client(&mut conductor).await;

    let refused = client.register(register("guess")).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::Unauthenticated, "{refused:?}");

    let mut moved = register(TOKEN);
    client.register(moved.clone()).await.unwrap();
    moved.url = "http://192.168.1.20:9000".to_string();
    moved.registrar_id = "r2".to_string();
    let conflict = client.register(moved).await.unwrap_err();
    assert_eq!(
        conflict.code(),
        tonic::Code::FailedPrecondition,
        "{conflict:?}"
    );

    let mut bad = register(TOKEN);
    bad.url = "not a url".to_string();
    let invalid = client.register(bad).await.unwrap_err();
    assert_eq!(invalid.code(), tonic::Code::InvalidArgument, "{invalid:?}");
}

#[tokio::test]
async fn without_a_join_token_the_conductor_takes_no_registration() {
    let mut conductor = ConductorProcess::spawn();
    let mut client = registration_client(&mut conductor).await;

    let status = client.register(register(TOKEN)).await.unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unimplemented, "{status:?}");
}

#[test]
fn both_ways_of_giving_the_join_token_stop_the_start_up() {
    let mut conductor = ConductorProcess::spawn_with_env(&[
        ("CONDUCTOR_JOIN_TOKEN", TOKEN),
        ("CONDUCTOR_JOIN_TOKEN_FILE", "/nonexistent"),
    ]);
    let status = conductor
        .wait_for_exit(conductor_process::STOP_TIMEOUT)
        .unwrap_or_else(|| panic!("the conductor kept running:\n{}", conductor.log()));
    assert!(!status.success());
    assert!(conductor.log().contains("not both"), "{}", conductor.log());
}
