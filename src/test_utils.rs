use tfs::transactions::select_nodes;
use tfs_node_cluster::{
    node_cluster::NodeCluster,
    node_connection_protocol::{
        simple_join_grid_node_connection_protocol::SimpleJoinGridProtocol,
        NodeConnectionProtocol
    }
};
use tvs::{
    services,
    transactions::{
        vote::v0_1_0::{vote_state_machine_type, VoteStateMachineConstructor},
        vote_request::v0_1_0::{vote_request_state_machine_type, VoteRequestConstructor},
        VoteSpecification,
    },
    core::vote_schema::VoteSchema,
};
use tfs::transactions::select_nodes::v0_1_0::NodeQuorum;
use chrono::Duration as ChronoDuration;

/// Setup a TFS cluster with TVS transaction support
///
/// This function:
/// 1. Starts the specified number of nodes
/// 2. Configures ephemeral vote URL service for each node
/// 3. Registers vote-related state machine constructors
/// 4. Connects all nodes using SimpleJoinGridProtocol
///
/// # Arguments
/// * `cluster` - The NodeCluster to set up
/// * `num_nodes` - Number of nodes to start
pub fn setup_cluster(cluster: &mut NodeCluster, num_nodes: usize) {
    cluster.start_nodes(num_nodes);

    cluster.all_node_ids().iter().for_each(|id| {
        services::vote_url_service::configure_ephemeral_vote_url_service(
            id,
            format!("{}/root_url", id.name)
        ).expect("Failed to create vote url service");
    });

    let mut protocol = SimpleJoinGridProtocol::new();
    protocol.tfs_config.add_custom_constructor(
        select_nodes::v0_1_0::state_machine_type(),
        select_nodes::v0_1_0::get_constructor
    );
    protocol.tfs_config.add_custom_constructor(
        vote_request_state_machine_type(),
        VoteRequestConstructor::constructor_gen()
    );
    protocol.tfs_config.add_custom_constructor(
        vote_state_machine_type(),
        VoteStateMachineConstructor::constructor_gen()
    );

    let join_grid_protocol: Box<dyn NodeConnectionProtocol> = Box::new(protocol);
    join_grid_protocol.setup_cluster(cluster);
    join_grid_protocol.connect_cluster(cluster, num_nodes);
}

/// Create a test vote specification with reasonable defaults
///
/// Returns a VoteSpecification with:
/// - Single choice vote type
/// - 3 desired nodes, 2 minimum for both selecting and transaction quorums
/// - 30 minute duration
/// - Generic auth scheme (needs to be customized for actual use)
pub fn create_test_vote_specification() -> VoteSpecification {
    let single_choice_path = "tests/schema_examples/single_choice.json";
    let schema = VoteSchema::from_file(single_choice_path).unwrap();
    VoteSpecification {
        selecting_node_quorum: NodeQuorum {
            desired: 3,
            minimum: 2,
        },
        transaction_node_quorum: NodeQuorum {
            desired: 3,
            minimum: 2,
        },
        vote_schema: schema,
        vote_duration: ChronoDuration::minutes(30),
        vote_auth_scheme: "vote_auth_scheme".into()
    }
}

/// Generate a random number for port allocation
pub fn random_num() -> u16 {
    rand::random::<u8>() as u16
}

/// Get a unique address and URL for a test server
///
/// Uses process ID and random number to avoid port conflicts
pub fn get_addr_and_url() -> (String, String) {
    let port = 8080 + (std::process::id() as u16 % 1000) + random_num();
    println!("Server using port {}", port);
    let addr = format!("127.0.0.1:{}", port);
    let server_url = format!("http://{}", addr);
    (addr, server_url)
}
