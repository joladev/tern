use std::time::Duration;

use reqwest::{Client as HttpClient, StatusCode};
use serde::Deserialize;
use types::{Did, Status};

const REPO_STATUS_PATH: &str = "/xrpc/com.atproto.sync.getRepoStatus";
const HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const HTTP_TIMEOUT: Duration = Duration::from_secs(5);
// Bluesky relay sits behind a load balancer that closes connections at 15s.
const HTTP_IDLE_TIMEOUT: Duration = Duration::from_secs(14);

#[derive(Clone)]
pub struct Client {
    http: HttpClient,
    base_url: String,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("failed to reach Relay")]
    Request(#[source] reqwest::Error),
    #[error("Relay returned status {0}")]
    Status(StatusCode),
    #[error("failed to read Relay's response")]
    Body(#[source] reqwest::Error),
}

#[derive(Debug, Deserialize)]
pub struct RepoStatus {
    pub active: bool,
    pub status: Option<String>,
}

impl From<RepoStatus> for Status {
    fn from(repo_status: RepoStatus) -> Status {
        // We only care about three states: active, inactive, and deleted.
        if repo_status.active {
            Status::Active
        } else {
            match repo_status.status {
                Some(status) if status == "deleted" => Status::Deleted,
                _ => Status::Inactive,
            }
        }
    }
}

impl Client {
    pub fn new(user_agent: &str, base_url: String) -> Result<Client, reqwest::Error> {
        let http = reqwest::Client::builder()
            .user_agent(user_agent)
            .connect_timeout(HTTP_CONNECT_TIMEOUT)
            .timeout(HTTP_TIMEOUT)
            .pool_idle_timeout(HTTP_IDLE_TIMEOUT)
            .build()?;

        Ok(Client { http, base_url })
    }

    pub async fn repo_status(&self, did: &Did) -> Result<Option<Status>, Error> {
        let query = vec![("did", did.to_string())];
        let response = self
            .http
            .get(format!("{}{REPO_STATUS_PATH}", self.base_url))
            .query(&query)
            .send()
            .await
            .map_err(Error::Request)?;
        let status = response.status();
        if status == 404 {
            // The request succeeded but the account does not exist.
            // Avoids recording it as an error in metrics and logs.
            return Ok(None);
        }
        if !status.is_success() {
            return Err(Error::Status(status));
        }
        let result: Result<RepoStatus, Error> = response.json().await.map_err(Error::Body);
        result.map(Status::from).map(Some)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relay_handles_active_account() {
        let body = r#"{
          "active": true,
          "did": "did:plc:bvraa6gajy4tfr3eh2sisdkr",
          "rev": "3n4huk7ut7v22"
        }"#;
        let repo_status: RepoStatus = serde_json::from_str(body).unwrap();
        assert_eq!(Status::from(repo_status), Status::Active);
    }

    #[test]
    fn relay_handles_deleted_account() {
        let body = r#"{
          "active": false,
          "did": "did:plc:n22h3jetei7zuisu66wadtjw",
          "rev": "3n3fxsplmnw2q",
          "status": "deleted"
        }"#;
        let repo_status: RepoStatus = serde_json::from_str(body).unwrap();
        assert_eq!(Status::from(repo_status), Status::Deleted);
    }

    #[test]
    fn relay_handles_takendown_account() {
        let body = r#"{
          "active": false,
          "did": "did:plc:52ovcsm26dyqybeyftnz7svi",
          "rev": "3myvaumx5q42a",
          "status": "takendown"
        }"#;
        let repo_status: RepoStatus = serde_json::from_str(body).unwrap();
        assert_eq!(Status::from(repo_status), Status::Inactive);
    }
}
