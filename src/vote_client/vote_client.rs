use http::HeaderMap;
use reqwest::{Client, Error as ReqwestError, Response};
use serde::{Deserialize, Serialize};
use tvs::{services::vote_service::VoteTransactionResults, transactions::VoteSpecification, webserver::{vote_service_handlers::{StartVoteRequest, StartVoteResponse, VoteInfoResponse, VoteListResponse}, ErrorResponse}};
use std::collections::HashMap;
use uuid::Uuid;

#[derive(Debug)]
pub enum VoteClientError {
    Http(ReqwestError),
    Server { status: u16, message: String },
    Serialization(serde_json::Error),
}

impl From<ReqwestError> for VoteClientError {
    fn from(error: ReqwestError) -> Self {
        VoteClientError::Http(error)
    }
}

impl From<serde_json::Error> for VoteClientError {
    fn from(error: serde_json::Error) -> Self {
        VoteClientError::Serialization(error)
    }
}

impl std::fmt::Display for VoteClientError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            VoteClientError::Http(err) => write!(f, "HTTP error: {}", err),
            VoteClientError::Server { status, message } => {
                write!(f, "Server error {}: {}", status, message)
            }
            VoteClientError::Serialization(err) => write!(f, "Serialization error: {}", err),
        }
    }
}

impl std::error::Error for VoteClientError {}

#[derive(Debug, Serialize, Deserialize)]
pub struct CastVoteResponse {
    pub success: bool,
    pub message: Option<String>,
}

#[derive(Debug, Clone)]
pub struct KeycloakConfig {
    pub url: String,
    pub realm: String,
    pub client_id: String,
    pub username: String,
    pub password: String,
}

#[derive(Debug, Clone)]
pub struct VoteClientConfig {
    pub base_url: String,
    pub keycloak_config: Option<KeycloakConfig>,
    pub additional_headers: HashMap<String, String>,
}

impl Default for VoteClientConfig {
    fn default() -> Self {
        Self {
            base_url: "http://localhost:3000".to_string(),
            keycloak_config: None,
            additional_headers: HashMap::new(),
        }
    }
}

#[derive(Clone)]
pub struct VoteClient {
    client: Client,
    config: VoteClientConfig,
}

impl VoteClient {
    pub fn new(config: VoteClientConfig) -> Self {
        let client = Client::new();
        Self { client, config }
    }

    // Get authentication header - requests token from Keycloak if configured
    async fn get_auth_header(&self) -> Result<String, VoteClientError> {
        if let Some(keycloak_config) = &self.config.keycloak_config {
            // Request token from Keycloak using direct HTTP call
            let token = self.request_keycloak_token(keycloak_config).await?;
            Ok(format!("Bearer {}", token))
        } else {
            // Return a UUID bearer token for testing without Keycloak
            Ok(format!("Bearer {}", Uuid::new_v4()))
        }
    }

    // Request a token from Keycloak
    async fn request_keycloak_token(&self, config: &KeycloakConfig) -> Result<String, VoteClientError> {
        #[derive(Deserialize)]
        struct TokenResponse {
            access_token: String,
        }

        let token_url = format!(
            "{}/realms/{}/protocol/openid-connect/token",
            config.url, config.realm
        );

        let params = [
            ("client_id", config.client_id.as_str()),
            ("username", config.username.as_str()),
            ("password", config.password.as_str()),
            ("grant_type", "password"),
        ];

        let response = self
            .client
            .post(&token_url)
            .form(&params)
            .send()
            .await?;

        if !response.status().is_success() {
            let error_text = response.text().await?;
            return Err(VoteClientError::Server {
                status: 401,
                message: format!("Failed to get Keycloak token: {}", error_text),
            });
        }

        let token_response: TokenResponse = response.json().await?;
        Ok(token_response.access_token)
    }

    // Helper to add common headers to requests
    async fn add_headers(&self, mut request: reqwest::RequestBuilder) -> Result<reqwest::RequestBuilder, VoteClientError> {
        // Add authentication header
        let auth_header = self.get_auth_header().await?;
        request = request.header("Authorization", auth_header);

        // Add any additional headers
        for (key, value) in &self.config.additional_headers {
            request = request.header(key, value);
        }

        Ok(request)
    }

    // Helper to handle error responses
    pub async fn handle_response<T: for<'de> Deserialize<'de>>(
        response: Response,
    ) -> Result<T, VoteClientError> {
        let status = response.status().as_u16();

        if response.status().is_success() {
            let body = response.text().await?;
            let parsed: T = serde_json::from_str(&body)?;
            Ok(parsed)
        } else {
            let body = response.text().await?;
            let error_message = match serde_json::from_str::<ErrorResponse>(&body) {
                Ok(error_response) => error_response.error,
                Err(_) => body, // Use raw body if we can't parse error response
            };

            Err(VoteClientError::Server {
                status,
                message: error_message,
            })
        }
    }

    // API Methods
    pub async fn start_vote(
        &self,
        vote_specification: VoteSpecification,
    ) -> Result<Uuid, VoteClientError> {
        let url = format!("{}/start_vote", self.config.base_url);
        let request_body = StartVoteRequest { vote_specification, state_machine_type: Some("vote_request|0.1.0".into()) };

        let request = self.client.post(&url).json(&request_body);
        let request = self.add_headers(request).await?;

        let response = request.send().await?;
        let start_response: StartVoteResponse = Self::handle_response(response).await?;

        Ok(start_response.vote_uuid)
    }

    pub async fn cancel_vote(&self, vote_uuid: &Uuid) -> Result<(), VoteClientError> {
        let url = format!("{}/cancel_vote/{}", self.config.base_url, vote_uuid);

        let request = self.client.put(&url);
        let request = self.add_headers(request).await?;

        let response = request.send().await?;

        if response.status().is_success() {
            Ok(())
        } else {
            let status = response.status().as_u16();
            let body = response.text().await?;
            let error_message = match serde_json::from_str::<ErrorResponse>(&body) {
                Ok(error_response) => error_response.error,
                Err(_) => body,
            };

            Err(VoteClientError::Server {
                status,
                message: error_message,
            })
        }
    }

    pub async fn preempt_vote(&self, vote_uuid: &Uuid) -> Result<(), VoteClientError> {
        let url = format!("{}/preempt_vote/{}", self.config.base_url, vote_uuid);

        let request = self.client.put(&url);
        let request = self.add_headers(request).await?;

        let response = request.send().await?;

        if response.status().is_success() {
            Ok(())
        } else {
            let status = response.status().as_u16();
            let body = response.text().await?;
            let error_message = match serde_json::from_str::<ErrorResponse>(&body) {
                Ok(error_response) => error_response.error,
                Err(_) => body,
            };

            Err(VoteClientError::Server {
                status,
                message: error_message,
            })
        }
    }

    pub async fn get_results(&self, vote_uuid: &Uuid) -> Result<VoteTransactionResults, VoteClientError> {
        let url = format!("{}/results/{}", self.config.base_url, vote_uuid);

        let request = self.client.get(&url);
        let request = self.add_headers(request).await?;

        let response = request.send().await?;
        let results: VoteTransactionResults = Self::handle_response(response).await?;

        Ok(results)
    }

    pub async fn get_active_votes(&self) -> Result<Vec<VoteInfoResponse>, VoteClientError> {
        let url = format!("{}/votes/active", self.config.base_url);

        let request = self.client.get(&url);
        let request = self.add_headers(request).await?;

        let response = request.send().await?;
        let vote_list: VoteListResponse = Self::handle_response(response).await?;

        Ok(vote_list.votes)
    }

    pub async fn get_completed_votes(&self) -> Result<Vec<VoteInfoResponse>, VoteClientError> {
        let url = format!("{}/votes/completed", self.config.base_url);

        let request = self.client.get(&url);
        let request = self.add_headers(request).await?;

        let response = request.send().await?;
        let vote_list: VoteListResponse = Self::handle_response(response).await?;

        Ok(vote_list.votes)
    }

    pub async fn get_cancelled_votes(&self) -> Result<Vec<VoteInfoResponse>, VoteClientError> {
        let url = format!("{}/votes/cancelled", self.config.base_url);

        let request = self.client.get(&url);
        let request = self.add_headers(request).await?;

        let response = request.send().await?;
        let vote_list: VoteListResponse = Self::handle_response(response).await?;

        Ok(vote_list.votes)
    }

    pub async fn get_vote(&self, uuid: &Uuid) -> Result<VoteInfoResponse, VoteClientError> {
        let url = format!("{}/vote/{}", self.config.base_url, uuid);

        let request = self.client.get(&url);
        let request = self.add_headers(request).await?;

        let response = request.send().await?;
        let vote_info_response: VoteInfoResponse = Self::handle_response(response).await?;

        Ok(vote_info_response)
    }

    pub async fn cast_vote(
        &self,
        vote_uuid: &Uuid,
        vote_data: &str,
        headers: &HeaderMap
    ) -> Result<CastVoteResponse, VoteClientError> {
        let url = format!("{}/cast_vote/{}", self.config.base_url, vote_uuid);

        let mut request = self.client.post(&url).body(vote_data.to_string());

        request = request.headers(headers.clone());

        let response = request.send().await?;
        let cast_response: CastVoteResponse = Self::handle_response(response).await?;

        Ok(cast_response)
    }
}

// Builder pattern for easier client configuration
pub struct VoteClientBuilder {
    config: VoteClientConfig,
}

impl VoteClientBuilder {
    pub fn new() -> Self {
        Self {
            config: VoteClientConfig::default(),
        }
    }

    pub fn base_url<S: Into<String>>(mut self, url: S) -> Self {
        self.config.base_url = url.into();
        self
    }

    pub fn keycloak_config(mut self, keycloak_config: KeycloakConfig) -> Self {
        self.config.keycloak_config = Some(keycloak_config);
        self
    }

    pub fn add_header<K: Into<String>, V: Into<String>>(mut self, key: K, value: V) -> Self {
        self.config.additional_headers.insert(key.into(), value.into());
        self
    }

    pub fn build(self) -> VoteClient {
        VoteClient::new(self.config)
    }
}

impl Default for VoteClientBuilder {
    fn default() -> Self {
        Self::new()
    }
}
