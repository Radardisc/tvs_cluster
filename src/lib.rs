#![allow(unused)]

//! TVS cluster utilities for testing TVS nodes
//!
//! This crate provides utilities for setting up and managing TVS-based
//! node clusters for integration testing. It includes:
//!
//! - `TvsNodeInstance`: Represents a single TVS node with vote service and client
//! - `TvsClusterStateTrait`: Trait for managing cluster state
//! - `InMemoryTvsClusterState`: In-memory cluster state implementation
//! - `TvsClusterLookup`: Integration with tfs_node_cluster
//! - `VoteClient`: HTTP client for vote service APIs

pub mod tvs_node_instance;
pub mod tvs_cluster_state_trait;
pub mod in_mem_tvs_cluster_state;
pub mod cluster_lookup;
pub mod setup;
pub mod test_utils;
pub mod vote_client;

// Re-export commonly used types
pub use tvs_node_instance::TvsNodeInstance;
pub use tvs_cluster_state_trait::AMBTvsClusterState;
pub use in_mem_tvs_cluster_state::InMemoryTvsClusterState;
pub use cluster_lookup::TvsClusterLookup;
pub use vote_client::{VoteClient, VoteClientBuilder, VoteClientConfig, VoteClientError, CastVoteResponse};
