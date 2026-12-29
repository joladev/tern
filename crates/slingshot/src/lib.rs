use std::time::Duration;

use reqwest::{Client as HttpClient, StatusCode};
use serde::Deserialize;
use types::{Did, MiniDoc, Profile, ProfileRecord};

const RESOLVE_PATH: &str = "/xrpc/com.bad-example.identity.resolveMiniDoc";
const GET_RECORD_PATH: &str = "/xrpc/com.atproto.repo.getRecord";
const PROFILE_COLLECTION: &str = "app.bsky.actor.profile";
const PROFILE_RKEY: &str = "self";
const RECORD_NOT_FOUND: &str = "RecordNotFound";
// The Slingshot fork has a 5 second request timeout.
const HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const HTTP_TIMEOUT: Duration = Duration::from_secs(6);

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
}

/// While miniDoc is a simple Option<MiniDoc>, profile needs to
/// be able to express three states:
///
/// * The profile record was found.
/// * The profile record was not found.
/// * The profile record _does not exist_.
///
/// The second state covers cases where the account doesn't exist
/// or is not in cache, or Slingshot is unable to fetch it, but the
/// third state means that the use explicitly does not have a profile
/// record. We care about this since if the user deleted their profile
/// record we should delete our copy too. Tern picks up deletion events
/// on the Jetstream, but if for some reason we miss one, this lets
/// us self-repair.
#[derive(Debug, PartialEq)]
pub enum ProfileResult {
    Found(Profile),
    NoRecord,
    NoData,
}

impl Client {
    pub fn new(user_agent: &str, base_url: String) -> Result<Client, reqwest::Error> {
        let http = reqwest::Client::builder()
            .user_agent(user_agent)
            .connect_timeout(HTTP_CONNECT_TIMEOUT)
            .timeout(HTTP_TIMEOUT)
            .build()?;

        Ok(Client { http, base_url })
    }

    pub async fn resolve_mini_doc(
        &self,
        did: &Did,
        force_resolve: bool,
    ) -> Result<Option<MiniDoc>, Error> {
        let identifier = did.to_string();
        let query = [
            ("identifier", identifier.as_str()),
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

    pub async fn profile(&self, did: &Did) -> Result<ProfileResult, Error> {
        let response = self
            .http
            .get(format!("{}{GET_RECORD_PATH}", self.base_url))
            .query(&[
                ("repo", did.to_string().as_str()),
                ("collection", PROFILE_COLLECTION),
                ("rkey", PROFILE_RKEY),
            ])
            .send()
            .await
            .map_err(Error::Request)?;

        match response.status() {
            StatusCode::OK => {
                let record: Record = response.json().await.map_err(Error::Body)?;
                Ok(ProfileResult::Found(Profile::from_record(
                    record.value,
                    record.cid,
                )))
            }
            StatusCode::BAD_REQUEST => {
                let failure: Failure = response.json().await.map_err(Error::Body)?;
                Ok(handle_error(&failure))
            }
            status => Err(Error::Status(status)),
        }
    }
}

fn handle_error(failure: &Failure) -> ProfileResult {
    if failure.error == RECORD_NOT_FOUND {
        // If the error is specifically record not found, it means
        // we're confident the profile doesn't exist, in which
        // case we should wipe our own version of it if we have one.
        return ProfileResult::NoRecord;
    }
    ProfileResult::NoData
}

#[cfg(test)]
mod tests {
    use super::*;
    use types::Profile;

    #[test]
    fn reads_the_profile_from_a_record() {
        let body = r#"{
            "uri": "at://did:plc:aliceaaaaaaaaaaaaaaaaaaa/app.bsky.actor.profile/self",
            "cid": "bafkreibl3adms7yoacxruh6dgkh2oy5je2lshsg3r6we7e5pohnrq3losa",
            "value": {
                "$type": "app.bsky.actor.profile",
                "displayName": "Alice",
                "avatar": {"$type": "blob", "ref": {"$link": "bafkreibl3adms7yoacxruh6dgkh2oy5je2lshsg3r6we7e5pohnrq3losa"}, "size": 1}
            }
        }"#;
        let record: Record = serde_json::from_str(body).unwrap();

        let profile = Profile {
            display_name: Some("Alice".to_owned()),
            avatar_cid: "bafkreibl3adms7yoacxruh6dgkh2oy5je2lshsg3r6we7e5pohnrq3losa"
                .parse()
                .ok(),
            self_labels: None,
        };
        assert_eq!(Profile::from_record(record.value, record.cid), profile);
    }

    #[test]
    fn an_account_without_a_profile_record_has_an_empty_profile() {
        let missing = Failure {
            error: RECORD_NOT_FOUND.to_owned(),
        };
        assert_eq!(handle_error(&missing), ProfileResult::NoRecord);

        let other = Failure {
            error: "InvalidRequest".to_owned(),
        };
        assert_eq!(handle_error(&other), ProfileResult::NoData);
    }
}
