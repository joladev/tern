use std::time::Duration;

use reqwest::{Client as HttpClient, StatusCode};
use serde::Deserialize;
use types::{
    AppviewVerification, AvatarCid, Datetime, Did, Enrichment, Handle, Profile, Verification,
    VerificationState,
};

const GET_PROFILES_PATH: &str = "/xrpc/app.bsky.actor.getProfiles";
const HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);
const HTTP_TIMEOUT: Duration = Duration::from_secs(5);
pub const MAX_ACCOUNTS_PER_CALL: usize = 25;

#[derive(Clone)]
pub struct Client {
    http: HttpClient,
    base_url: String,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("failed to reach the AppView")]
    Request(#[source] reqwest::Error),
    #[error("the AppView returned status {0}")]
    Status(StatusCode),
    #[error("failed to read the AppView's response")]
    Body(#[source] reqwest::Error),
}

#[derive(Clone, Debug, PartialEq)]
pub struct ProfileView {
    pub did: Did,
    pub handle: Option<Handle>,
    pub profile: Profile,
    pub enrichment: Enrichment,
    pub verification: Option<AppviewVerification>,
}

#[derive(Deserialize)]
struct Profiles {
    profiles: Vec<RawProfile>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawProfile {
    did: Did,
    handle: String,
    display_name: Option<String>,
    avatar: Option<String>,
    created_at: Option<String>,
    #[serde(default)]
    followers_count: i64,
    verification: Option<RawVerificationState>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawVerificationState {
    verifications: Vec<RawVerification>,
    verified_status: String,
    trusted_verifier_status: String,
}

impl RawVerificationState {
    fn into_state(self) -> VerificationState {
        VerificationState {
            verifications: self
                .verifications
                .into_iter()
                .filter_map(RawVerification::into_verification)
                .collect(),
            verified_status: self.verified_status,
            trusted_verifier_status: self.trusted_verifier_status,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawVerification {
    issuer: String,
    issuer_display_name: Option<String>,
    issuer_handle: Option<String>,
    uri: String,
    is_valid: bool,
    created_at: String,
}

impl RawVerification {
    fn into_verification(self) -> Option<Verification> {
        Some(Verification {
            issuer: Did::try_from(self.issuer).ok()?,
            issuer_display_name: self.issuer_display_name,
            issuer_handle: self
                .issuer_handle
                .and_then(|handle| Handle::try_from(handle).ok()),
            uri: self.uri,
            is_valid: self.is_valid,
            created_at: Datetime::try_from(self.created_at).ok()?,
        })
    }
}

impl From<RawProfile> for ProfileView {
    fn from(raw: RawProfile) -> ProfileView {
        let profile = Profile {
            display_name: types::display_name(raw.display_name),
            avatar_cid: raw.avatar.as_deref().and_then(avatar_cid),
            self_labels: None,
        };
        let enrichment = Enrichment {
            followers: count(raw.followers_count),
            created_at: raw
                .created_at
                .and_then(|time| Datetime::try_from(time).ok()),
        };
        let handle = Handle::try_from(raw.handle).ok();
        let verification = raw.verification.map(|state| AppviewVerification {
            handle: handle.clone(),
            display_name: profile.display_name.clone(),
            state: state.into_state(),
        });
        ProfileView {
            did: raw.did,
            handle,
            profile,
            enrichment,
            verification,
        }
    }
}

fn count(value: i64) -> u64 {
    u64::try_from(value).unwrap_or(0)
}

fn avatar_cid(url: &str) -> Option<AvatarCid> {
    let name = url.rsplit('/').next()?;
    let cid = name.split('@').next()?;
    cid.parse().ok()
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

    pub async fn profiles(&self, dids: &[Did]) -> Result<Vec<ProfileView>, Error> {
        let actors: Vec<_> = dids.iter().map(|did| ("actors", did.to_string())).collect();

        let response = self
            .http
            .get(format!("{}{GET_PROFILES_PATH}", self.base_url))
            .query(&actors)
            .send()
            .await
            .map_err(Error::Request)?;

        let status = response.status();
        if !status.is_success() {
            return Err(Error::Status(status));
        }

        let body: Profiles = response.json().await.map_err(Error::Body)?;
        Ok(body.profiles.into_iter().map(ProfileView::from).collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verification_includes_handle_and_display_name_from_profile() {
        let profile = r#"{
            "did": "did:plc:aliceaaaaaaaaaaaaaaaaaaa",
            "handle": "x.test",
            "displayName": "X",
            "verification": {
                "verifications": [{
                    "issuer": "did:plc:z72i7hdynmk6r22z27h6tvur",
                    "issuerHandle": "bsky.app",
                    "uri": "at://did:plc:z72i7hdynmk6r22z27h6tvur/app.bsky.graph.verification/3l",
                    "isValid": true,
                    "createdAt": "2025-07-20T22:36:31.691Z"
                }],
                "verifiedStatus": "valid",
                "trustedVerifierStatus": "none"
            }
        }"#;
        let raw: RawProfile = serde_json::from_str(profile).unwrap();

        let view = ProfileView::from(raw);

        let verification = Verification {
            issuer: "did:plc:z72i7hdynmk6r22z27h6tvur".parse().unwrap(),
            issuer_display_name: None,
            issuer_handle: "bsky.app".parse().ok(),
            uri: "at://did:plc:z72i7hdynmk6r22z27h6tvur/app.bsky.graph.verification/3l".to_owned(),
            is_valid: true,
            created_at: "2025-07-20T22:36:31.691Z".parse().unwrap(),
        };
        let expected = AppviewVerification {
            handle: "x.test".parse().ok(),
            display_name: Some("X".to_owned()),
            state: VerificationState {
                verifications: vec![verification],
                verified_status: "valid".to_owned(),
                trusted_verifier_status: "none".to_owned(),
            },
        };
        assert_eq!(view.verification, Some(expected));
    }

    #[test]
    fn reads_the_cid_from_an_avatar_url() {
        let url = "https://cdn.bsky.app/img/avatar/plain/did:plc:aliceaaaaaaaaaaaaaaaaaaa/bafkreibl3adms7yoacxruh6dgkh2oy5je2lshsg3r6we7e5pohnrq3losa@jpeg";
        assert_eq!(
            avatar_cid(url),
            "bafkreibl3adms7yoacxruh6dgkh2oy5je2lshsg3r6we7e5pohnrq3losa"
                .parse()
                .ok()
        );
        let plain = "https://cdn.bsky.app/img/avatar/plain/did:plc:aliceaaaaaaaaaaaaaaaaaaa/bafkreibl3adms7yoacxruh6dgkh2oy5je2lshsg3r6we7e5pohnrq3losa";
        assert_eq!(
            avatar_cid(plain),
            "bafkreibl3adms7yoacxruh6dgkh2oy5je2lshsg3r6we7e5pohnrq3losa"
                .parse()
                .ok()
        );
    }
}
