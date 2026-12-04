use reqwest::{Client as HttpClient, StatusCode};
use serde::Deserialize;
use types::{Did, MiniDoc, Profile, ProfileRecord};

const RESOLVE_PATH: &str = "/xrpc/com.bad-example.identity.resolveMiniDoc";
const GET_RECORD_PATH: &str = "/xrpc/com.atproto.repo.getRecord";
const PROFILE_COLLECTION: &str = "app.bsky.actor.profile";
const PROFILE_RKEY: &str = "self";
const RECORD_NOT_FOUND: &str = "RecordNotFound";
const REPO_NOT_FOUND: &str = "Could not find repo";

#[derive(Clone)]
pub struct Client {
    http: HttpClient,
    base_url: String,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("failed to reach Slingshot")]
    Request(#[source] reqwest::Error),
    #[error("Slingshot returned status {0}")]
    Status(StatusCode),
    #[error("failed to read Slingshot's response")]
    Body(#[source] reqwest::Error),
}

#[derive(Deserialize)]
struct Record {
    cid: Option<String>,
    value: ProfileRecord,
}

#[derive(Deserialize)]
struct Failure {
    error: String,
    message: String,
}

impl Client {
    pub fn new(http: HttpClient, base_url: String) -> Client {
        Client { http, base_url }
    }

    pub async fn resolve_mini_doc(
        &self,
        did: &Did,
        force_resolve: bool,
    ) -> Result<Option<MiniDoc>, Error> {
        let query = [
            ("identifier", did.as_str()),
            ("force_resolve", &force_resolve.to_string()),
        ];

        let response = self
            .http
            .get(format!("{}{RESOLVE_PATH}", self.base_url))
            .query(&query)
            .send()
            .await
            .map_err(Error::Request)?;

        match response.status() {
            StatusCode::OK => {}
            StatusCode::BAD_REQUEST => return Ok(None),
            status => return Err(Error::Status(status)),
        }

        let doc: MiniDoc = response.json().await.map_err(Error::Body)?;
        Ok(Some(doc))
    }

    pub async fn profile(&self, did: &Did) -> Result<Option<Profile>, Error> {
        let response = self
            .http
            .get(format!("{}{GET_RECORD_PATH}", self.base_url))
            .query(&[
                ("repo", did.as_str()),
                ("collection", PROFILE_COLLECTION),
                ("rkey", PROFILE_RKEY),
            ])
            .send()
            .await
            .map_err(Error::Request)?;

        match response.status() {
            StatusCode::OK => {
                let record: Record = response.json().await.map_err(Error::Body)?;
                Ok(Some(Profile::from_record(record.value, record.cid)))
            }
            StatusCode::BAD_REQUEST => {
                let failure: Failure = response.json().await.map_err(Error::Body)?;
                handle_error(&failure)
            }
            status => Err(Error::Status(status)),
        }
    }
}

fn handle_error(failure: &Failure) -> Result<Option<Profile>, Error> {
    if failure.error == RECORD_NOT_FOUND {
        // If the error is specifically record not found, it means
        // we're confident the profile doesn't exist, in which
        // case we should wipe our own version of it if we have one.
        return Ok(Some(Profile::default()));
    }
    if failure.message.contains(REPO_NOT_FOUND) {
        return Ok(None);
    }
    Err(Error::Status(StatusCode::BAD_REQUEST))
}

#[cfg(test)]
mod tests {
    use super::*;
    use types::Profile;

    #[test]
    fn reads_the_profile_from_a_record() {
        let body = r#"{
            "uri": "at://did:plc:x/app.bsky.actor.profile/self",
            "cid": "bafyrei",
            "value": {
                "$type": "app.bsky.actor.profile",
                "displayName": "Alice",
                "avatar": {"$type": "blob", "ref": {"$link": "bafkrei"}, "size": 1}
            }
        }"#;
        let record: Record = serde_json::from_str(body).unwrap();

        let profile = Profile {
            display_name: Some("Alice".to_owned()),
            avatar_cid: Some("bafkrei".to_owned()),
            self_labels: None,
        };
        assert_eq!(Profile::from_record(record.value, record.cid), profile);
    }

    #[test]
    fn an_account_without_a_profile_record_has_an_empty_profile() {
        let missing = Failure {
            error: RECORD_NOT_FOUND.to_owned(),
            message: "Upstream bad request: Could not locate record: at://did:plc:6vnmgl2ldl3vzyytm2i3c4ss/app.bsky.actor.profile/self".to_owned(),
        };
        assert_eq!(handle_error(&missing).unwrap(), Some(Profile::default()));

        let other = Failure {
            error: "InvalidRequest".to_owned(),
            message: "Something went wrong".to_owned(),
        };
        assert!(handle_error(&other).is_err());
    }
}
