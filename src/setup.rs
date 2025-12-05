use std::sync::{Arc, Mutex};
use tokio::runtime::Runtime;
use tfs_node_cluster::node_cluster::NodeCluster;
use tvs::{
    services::{
        ephemeral_vote_service::EphemeralVoteService,
        tfs_services_adapter::ActualTfsAppInterfaceAdapter,
        vote_service::VoteService,
        vote_url_service,
    },
    webserver::{TvsConfig, TvsWebServer},
};

use crate::{
    InMemoryTvsClusterState,
    TvsNodeInstance,
    vote_client::VoteClientBuilder,
};

/// Setup function to create InMemoryTvsClusterState from a NodeCluster
///
/// This creates TVS vote services on top of existing TFS nodes in the cluster.
/// Each node gets:
/// - A vote service (EphemeralVoteService)
/// - A TVS web server on a dedicated port
/// - A vote client for testing
///
/// # Arguments
/// * `node_cluster` - The TFS NodeCluster with nodes already set up
/// * `base_port` - The starting port for vote services (each node gets base_port + index)
///
/// # Returns
/// A configured InMemoryTvsClusterState ready for testing
pub fn setup_tvs_cluster_from_node_cluster(
    node_cluster: &NodeCluster,
    base_port: u16,
) -> Result<InMemoryTvsClusterState, Box<dyn std::error::Error>>
{
    let runtime = Arc::new(Runtime::new()?);
    let mut tvs_cluster = InMemoryTvsClusterState::with_runtime(base_port, runtime.clone());

    // Iterate through all nodes in the cluster
    for (index, node_id) in node_cluster.all_node_ids().iter().enumerate() {
        // Calculate port for this node
        let port = base_port + index as u16;
        let host = "127.0.0.1";
        let base_url = format!("http://{}:{}", host, port);

        // Configure the vote URL service
        vote_url_service::configure_ephemeral_vote_url_service(
            node_id,
            format!("{}/cast_vote", base_url)
        )?;

        // Get the TFS app interface for this node
        let tfs_app_interface = node_cluster
            .get_tfs_app_interface(node_id)
            .ok_or_else(|| format!("Failed to get TFS app interface for node {}", node_id.name))?;

        // Create the vote service
        let vote_service: Arc<Mutex<Box<dyn VoteService>>> = Arc::new(Mutex::new(Box::new(
            EphemeralVoteService::new(
                ActualTfsAppInterfaceAdapter::as_tfs_app_interface_adapter(
                    node_id,
                    tfs_app_interface.clone()
                )
            )
        )));

        // Create TVS config for this node
        let tvs_config = TvsConfig {
            vote_service_port: port,
            vote_service_host: host.to_string(),
        };

        // Start the vote server
        let server_runner = runtime.block_on(async {
            TvsWebServer::start_vote_server(
                vote_service,
                tfs_app_interface,
                tvs_config,
            ).await
        })?;

        // Create the vote client for this node
        let vote_client = VoteClientBuilder::new()
            .base_url(&base_url)
            .build();

        // Create the node instance
        let node_instance = TvsNodeInstance::new(
            node_id.clone(),
            Some(server_runner),
            vote_client,
            Some(runtime.clone()),
            base_url,
        );

        // Add to the TVS cluster
        tvs_cluster.add_node(index, node_instance);
    }

    Ok(tvs_cluster)
}
