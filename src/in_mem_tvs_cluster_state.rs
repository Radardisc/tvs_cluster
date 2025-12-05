use std::collections::HashMap;
use std::sync::Arc;

use http::HeaderMap;
use reqwest::Client;
use tfs::tfs::node_id::NodeId;
use tokio::runtime::Runtime;
use uuid::Uuid;
use tvs::{
    services::vote_service::VoteTransactionResults,
    transactions::VoteSpecification,
    webserver::vote_service_handlers::VoteInfoResponse,
};

use crate::{
    tvs_cluster_state_trait::TvsClusterStateTrait,
    TvsNodeInstance,
    vote_client::{VoteClient, CastVoteResponse},
};

/// In-memory TVS cluster state for testing
///
/// Manages a collection of TVS node instances that are running in-process
/// (as opposed to external Docker containers).
pub struct InMemoryTvsClusterState {
    pub base_port: u16,
    pub instances: HashMap<usize, TvsNodeInstance>,
    pub shared_runtime: Arc<Runtime>,
}

impl InMemoryTvsClusterState {
    /// Create a new empty cluster with a specified base port
    pub fn new(base_port: u16) -> Self {
        let runtime = Runtime::new().expect("Failed to create Tokio runtime");
        Self {
            base_port,
            instances: HashMap::new(),
            shared_runtime: Arc::new(runtime),
        }
    }

    /// Create a new cluster with an existing runtime
    pub fn with_runtime(base_port: u16, runtime: Arc<Runtime>) -> Self {
        Self {
            base_port,
            instances: HashMap::new(),
            shared_runtime: runtime,
        }
    }

    /// Add a node instance to the cluster
    pub fn add_node(&mut self, index: usize, node_instance: TvsNodeInstance) {
        self.instances.insert(index, node_instance);
    }

    /// Get a reference to a node instance by index
    pub fn get_node(&self, index: usize) -> Option<&TvsNodeInstance> {
        self.instances.get(&index)
    }

    /// Get a mutable reference to a node instance by index
    pub fn get_node_mut(&mut self, index: usize) -> Option<&mut TvsNodeInstance> {
        self.instances.get_mut(&index)
    }

    /// Get a reference to a node instance by NodeId
    pub fn get_node_by_id(&self, node_id: &NodeId) -> Option<&TvsNodeInstance> {
        self.instances
            .values()
            .find(|instance| instance.node_id == *node_id)
    }

    /// Remove a node from the cluster
    pub fn remove_node(&mut self, index: usize) -> Option<TvsNodeInstance> {
        self.instances.remove(&index)
    }

    /// Get all node UUIDs in the cluster
    pub fn get_all_node_uuids(&self) -> Vec<Uuid> {
        self.instances
            .values()
            .map(|instance| instance.node_id.node_uuid)
            .collect()
    }

    /// Get all node IDs in the cluster
    pub fn get_all_node_ids(&self) -> Vec<NodeId> {
        self.instances
            .values()
            .map(|instance| instance.node_id.clone())
            .collect()
    }

    /// Get the number of nodes in the cluster
    pub fn node_count(&self) -> usize {
        self.instances.len()
    }

    /// Get a reference to the shared runtime
    pub fn runtime(&self) -> &Arc<Runtime> {
        &self.shared_runtime
    }

    /// Shutdown all nodes in the cluster
    pub async fn shutdown_all(mut self) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let mut handles = vec![];

        for (_, node_instance) in self.instances.drain() {
            if let Some(runner) = node_instance.web_server {
                handles.push(tokio::spawn(async move {
                    runner.run_until_shutdown().await
                }));
            }
        }

        for handle in handles {
            let _ = handle.await;
        }

        Ok(())
    }

    // Convenience API methods that delegate to the appropriate node's client

    /// Get active votes from a specific node
    pub fn get_active_votes(&self, node_id: &NodeId) -> Result<Vec<VoteInfoResponse>, String> {
        let node_instance = self.get_node_by_id(node_id)
            .ok_or_else(|| format!("Node not found: {}", node_id.name))?;

        self.shared_runtime.block_on(async {
            node_instance.vote_client.get_active_votes().await
                .map_err(|e| e.to_string())
        })
    }

    /// Get a specific vote from a node
    pub fn get_vote(&self, node_id: &NodeId, uuid: &Uuid) -> Result<VoteInfoResponse, String> {
        let node_instance = self.get_node_by_id(node_id)
            .ok_or_else(|| format!("Node not found: {}", node_id.name))?;

        self.shared_runtime.block_on(async {
            node_instance.vote_client.get_vote(uuid).await
                .map_err(|e| e.to_string())
        })
    }

    /// Get completed votes from a specific node
    pub fn get_completed_votes(&self, node_id: &NodeId) -> Result<Vec<VoteInfoResponse>, String> {
        let node_instance = self.get_node_by_id(node_id)
            .ok_or_else(|| format!("Node not found: {}", node_id.name))?;

        self.shared_runtime.block_on(async {
            node_instance.vote_client.get_completed_votes().await
                .map_err(|e| e.to_string())
        })
    }

    /// Get cancelled votes from a specific node
    pub fn get_cancelled_votes(&self, node_id: &NodeId) -> Result<Vec<VoteInfoResponse>, String> {
        let node_instance = self.get_node_by_id(node_id)
            .ok_or_else(|| format!("Node not found: {}", node_id.name))?;

        self.shared_runtime.block_on(async {
            node_instance.vote_client.get_cancelled_votes().await
                .map_err(|e| e.to_string())
        })
    }

    /// Start a vote on a specific node
    pub fn start_vote(&self, node_id: &NodeId, vote_specification: VoteSpecification) -> Result<Uuid, String> {
        let node_instance = self.get_node_by_id(node_id)
            .ok_or_else(|| format!("Node not found: {}", node_id.name))?;

        self.shared_runtime.block_on(async {
            node_instance.vote_client.start_vote(vote_specification).await
                .map_err(|e| e.to_string())
        })
    }

    /// Cancel a vote on a specific node
    pub fn cancel_vote(&self, node_id: &NodeId, vote_uuid: &Uuid) -> Result<(), String> {
        let node_instance = self.get_node_by_id(node_id)
            .ok_or_else(|| format!("Node not found: {}", node_id.name))?;

        self.shared_runtime.block_on(async {
            node_instance.vote_client.cancel_vote(vote_uuid).await
                .map_err(|e| e.to_string())
        })
    }

    /// Preempt a vote on a specific node
    pub fn preempt_vote(&self, node_id: &NodeId, vote_uuid: &Uuid) -> Result<(), String> {
        let node_instance = self.get_node_by_id(node_id)
            .ok_or_else(|| format!("Node not found: {}", node_id.name))?;

        self.shared_runtime.block_on(async {
            node_instance.vote_client.preempt_vote(vote_uuid).await
                .map_err(|e| e.to_string())
        })
    }

    /// Get results for a vote from a specific node
    pub fn get_results(&self, node_id: &NodeId, vote_uuid: &Uuid) -> Result<VoteTransactionResults, String> {
        let node_instance = self.get_node_by_id(node_id)
            .ok_or_else(|| format!("Node not found: {}", node_id.name))?;

        self.shared_runtime.block_on(async {
            node_instance.vote_client.get_results(vote_uuid).await
                .map_err(|e| e.to_string())
        })
    }

    /// Cast a vote on a specific node
    pub fn cast_vote(&self, node_id: &NodeId, vote_uuid: &Uuid, vote_data: &str, headers: &HeaderMap) -> Result<CastVoteResponse, String> {
        let node_instance = self.get_node_by_id(node_id)
            .ok_or_else(|| format!("Node not found: {}", node_id.name))?;

        self.shared_runtime.block_on(async {
            node_instance.vote_client.cast_vote(vote_uuid, vote_data, headers).await
                .map_err(|e| e.to_string())
        })
    }

    /// Cast a vote to a specific URL (useful for vote counter URLs)
    pub fn cast_vote_to_url(&self, url: &str, headers: &HeaderMap, vote_data: &str) -> Result<(), String> {
        let client = Client::new();

        self.shared_runtime.block_on(async {
            let mut request = client.post(url).body(vote_data.to_string());
            request = request.headers(headers.clone());

            let response = request.send().await
                .map_err(|e| e.to_string())?;

            if response.status().is_success() {
                Ok(())
            } else {
                Err(format!("Failed with status: {} : {:?}", response.status(), response.text().await.unwrap()))
            }
        })
    }
}

impl Default for InMemoryTvsClusterState {
    fn default() -> Self {
        Self::new(20000)
    }
}

// Implement the trait for InMemoryTvsClusterState
impl TvsClusterStateTrait for InMemoryTvsClusterState {
    fn get_instances(&self) -> &HashMap<usize, TvsNodeInstance> {
        &self.instances
    }

    fn get_instances_mut(&mut self) -> &mut HashMap<usize, TvsNodeInstance> {
        &mut self.instances
    }

    fn get_vote_service_url_for_node(&self, node_id: &NodeId) -> Result<String, String> {
        let instance = self
            .instances
            .values()
            .find(|instance| instance.node_id == *node_id);

        if let Some(instance) = instance {
            Ok(instance.base_url.clone())
        } else {
            Err("Node not found".to_string())
        }
    }

    fn shutdown(&mut self) {
        // In-memory shutdown: stop all runtimes
        for instance in self.instances.values_mut() {
            if let Some(rt) = instance.runtime.take() {
                // Runtime will be dropped and shut down when the Arc count reaches zero
                drop(rt);
            }
        }
        self.instances.clear();
    }
}

impl Drop for InMemoryTvsClusterState {
    fn drop(&mut self) {
        self.shutdown();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_cluster_creation() {
        let cluster = InMemoryTvsClusterState::new(20000);
        assert_eq!(cluster.node_count(), 0);
    }

    #[test]
    fn test_get_all_node_uuids_empty() {
        let cluster = InMemoryTvsClusterState::new(20000);
        assert_eq!(cluster.get_all_node_uuids().len(), 0);
    }
}
