use crate::tvs_cluster_state_trait::AMBTvsClusterState;
use tfs::tfs::node_id::NodeId;

/// Lightweight lookup struct for TVS cluster state
///
/// Provides convenient access to TVS cluster state for testing.
/// Unlike HttpClusterLookup, this doesn't provide node/app generators
/// since TVS runs on top of existing TFS nodes.
pub struct TvsClusterLookup {
    state: AMBTvsClusterState,
}

impl TvsClusterLookup {
    /// Create a new TvsClusterLookup
    pub fn new(state: AMBTvsClusterState) -> Self {
        TvsClusterLookup { state }
    }

    /// Get the vote service URL for a specific node
    pub fn get_vote_service_url(&self, node_id: &NodeId) -> Result<String, String> {
        let state = self.state.lock().unwrap();
        state.get_vote_service_url_for_node(node_id)
    }

    /// Get a reference to the cluster state
    pub fn state(&self) -> &AMBTvsClusterState {
        &self.state
    }
}
