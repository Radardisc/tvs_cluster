use std::{collections::HashMap, sync::{Arc, Mutex}};
use tfs::tfs::node_id::NodeId;

use crate::TvsNodeInstance;

/// Trait for managing TVS cluster state (both in-memory and Docker)
pub trait TvsClusterStateTrait {
    /// Get a reference to all node instances
    fn get_instances(&self) -> &HashMap<usize, TvsNodeInstance>;

    /// Get a mutable reference to all node instances
    fn get_instances_mut(&mut self) -> &mut HashMap<usize, TvsNodeInstance>;

    /// Get the vote service URL for a specific node
    fn get_vote_service_url_for_node(&self, node_id: &NodeId) -> Result<String, String>;

    /// Shutdown all nodes in the cluster
    fn shutdown(&mut self);
}

/// Arc-Mutex-Box type alias for TvsClusterStateTrait
pub type AMBTvsClusterState = Arc<Mutex<Box<dyn TvsClusterStateTrait + Send>>>;
