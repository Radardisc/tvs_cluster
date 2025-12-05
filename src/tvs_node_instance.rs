use std::sync::Arc;
use tfs::tfs::node_id::NodeId;
use tokio::runtime::Runtime;
use tvs::webserver::TvsWebServerRunner;

use crate::vote_client::VoteClient;

/// Represents a single TVS node instance in a test cluster
///
/// Contains all the components needed for a running TVS node:
/// - Node identification
/// - Web server (optional for external Docker nodes)
/// - Vote client for interacting with the vote service
/// - Tokio runtime (optional for external Docker nodes)
/// - Base URL for the vote service
pub struct TvsNodeInstance {
    pub node_id: NodeId,
    pub web_server: Option<TvsWebServerRunner>, // Optional for external Docker nodes
    pub vote_client: VoteClient,
    pub runtime: Option<Arc<Runtime>>,
    pub base_url: String,
}

impl TvsNodeInstance {
    /// Create a new TVSNodeInstance
    pub fn new(
        node_id: NodeId,
        web_server: Option<TvsWebServerRunner>,
        vote_client: VoteClient,
        runtime: Option<Arc<Runtime>>,
        base_url: String,
    ) -> Self {
        Self {
            node_id,
            web_server,
            vote_client,
            runtime,
            base_url,
        }
    }

    /// Get the node ID for this instance
    pub fn node_id(&self) -> &NodeId {
        &self.node_id
    }

    /// Get a reference to the vote client
    pub fn vote_client(&self) -> &VoteClient {
        &self.vote_client
    }

    /// Get the shared runtime (if available)
    pub fn runtime(&self) -> Option<&Arc<Runtime>> {
        self.runtime.as_ref()
    }

    /// Get the base URL for this node's vote service
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Shutdown the server for this node
    pub async fn shutdown(mut self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        if let Some(runner) = self.web_server.take() {
            runner.run_until_shutdown().await
        } else {
            Ok(())
        }
    }
}
