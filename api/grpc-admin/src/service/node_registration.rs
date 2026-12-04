//! The conductor side of `jobworkerp_outbound.registry.v1.NodeRegistrationService`,
//! through which jobworkerp nodes register themselves.

use app::app::node_registration::{
    NodeRegistrationApp, NodeRegistrationAppImpl, NodeRegistrationError, JOIN_TOKEN_ENV,
    JOIN_TOKEN_FILE_ENV,
};
use jobworkerp_client::jobworkerp_outbound::registry::v1::{
    node_registration_service_server::{NodeRegistrationService, NodeRegistrationServiceServer},
    NodeHeartbeatRequest, NodeHeartbeatResponse, RegisterNodeRequest, RegisterNodeResponse,
    UnregisterNodeRequest, UnregisterNodeResponse,
};
use std::sync::Arc;
use tonic::{Request, Response, Status};

pub struct NodeRegistrationGrpcImpl {
    app: Arc<NodeRegistrationAppImpl>,
}

impl NodeRegistrationGrpcImpl {
    /// The service to serve, or None when no join token is set: without one
    /// no node could be accepted, so callers get UNIMPLEMENTED instead. Which
    /// applies is logged, since a blank token in an env file is easy to miss
    /// and nodes only see UNIMPLEMENTED.
    pub fn server(
        app: Arc<NodeRegistrationAppImpl>,
    ) -> Option<NodeRegistrationServiceServer<Self>> {
        if app.accepts_nodes() {
            tracing::info!("node self-registration enabled");
            Some(NodeRegistrationServiceServer::new(Self { app }))
        } else {
            tracing::info!(
                "node self-registration disabled: neither {JOIN_TOKEN_ENV} nor \
                 {JOIN_TOKEN_FILE_ENV} is set"
            );
            None
        }
    }
}

/// The codes the registration contract defines: a node stops on
/// UNAUTHENTICATED and retries on anything else.
fn to_status(error: NodeRegistrationError) -> Status {
    match error {
        NodeRegistrationError::Unauthenticated => Status::unauthenticated(error.to_string()),
        NodeRegistrationError::Refused(message) => Status::failed_precondition(message),
        NodeRegistrationError::Invalid(message) => Status::invalid_argument(message),
        NodeRegistrationError::Internal(e) => {
            tracing::error!("node registration failed: {e:#}");
            Status::internal("the registration could not be processed")
        }
    }
}

#[tonic::async_trait]
impl NodeRegistrationService for NodeRegistrationGrpcImpl {
    async fn register(
        &self,
        request: Request<RegisterNodeRequest>,
    ) -> Result<Response<RegisterNodeResponse>, Status> {
        self.app
            .register(request.get_ref())
            .await
            .map(Response::new)
            .map_err(to_status)
    }

    async fn heartbeat(
        &self,
        request: Request<NodeHeartbeatRequest>,
    ) -> Result<Response<NodeHeartbeatResponse>, Status> {
        self.app
            .heartbeat(request.get_ref())
            .await
            .map(Response::new)
            .map_err(to_status)
    }

    async fn unregister(
        &self,
        request: Request<UnregisterNodeRequest>,
    ) -> Result<Response<UnregisterNodeResponse>, Status> {
        self.app
            .unregister(request.get_ref())
            .await
            .map(Response::new)
            .map_err(to_status)
    }
}
