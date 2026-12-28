use std::fmt;

use crate::slurs;
use crate::{
    Account, Datetime, Did, Facts, Handle, JobKind, Label, ParseError, PdsUrl, ProfileChange,
    SelfLabels, VerificationState,
};

const AT_SCHEME: &str = "at://";
const PROFILE_PATH: &str = "/app.bsky.actor.profile/self";
const EPOCH: &str = "1970-01-01T00:00:00.000Z";

impl Did {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::str::FromStr for Did {
    type Err = ParseError;

    fn from_str(text: &str) -> Result<Did, ParseError> {
        Did::try_from(text.to_owned())
    }
}

impl fmt::Display for Did {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Handle {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::str::FromStr for Handle {
    type Err = ParseError;

    fn from_str(text: &str) -> Result<Handle, ParseError> {
        Handle::try_from(text.to_owned())
    }
}

impl fmt::Display for Handle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Datetime {
    pub fn as_str(&self) -> &str {
        &self.text
    }

    pub fn timestamp(&self) -> jiff::Timestamp {
        self.timestamp
    }
}

impl std::str::FromStr for Datetime {
    type Err = ParseError;

    fn from_str(text: &str) -> Result<Datetime, ParseError> {
        Datetime::try_from(text.to_owned())
    }
}

impl PdsUrl {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::str::FromStr for PdsUrl {
    type Err = ParseError;

    fn from_str(text: &str) -> Result<PdsUrl, ParseError> {
        PdsUrl::try_from(text.to_owned())
    }
}

impl Default for Account {
    fn default() -> Account {
        Account {
            handle: None,
            profile: None,
            active: true,
            verification: None,
            pds_url: None,
            signing_key: None,
        }
    }
}

impl Account {
    pub fn searchable_handle(&self) -> Option<&Handle> {
        self.handle.as_ref().filter(|handle| {
            self.active && (self.is_verified() || !slurs::contains_slur(handle.as_str()))
        })
    }

    pub fn display_name(&self) -> Option<&str> {
        self.profile.as_ref()?.display_name.as_deref()
    }

    pub fn current_verification(&self) -> Option<&VerificationState> {
        let verification = self.verification.as_ref()?;
        let unchanged = verification.handle == self.handle
            && verification.display_name.as_deref() == self.display_name();
        unchanged.then_some(&verification.state)
    }

    fn is_verified(&self) -> bool {
        self.current_verification()
            .is_some_and(VerificationState::is_verified)
    }
}

impl VerificationState {
    pub fn is_verified(&self) -> bool {
        self.verified_status == "valid"
    }
}

impl SelfLabels {
    pub fn labels(&self, did: &Did) -> Vec<Label> {
        // Self-labels don't have a timestamp, but the external label format expects it.
        // Bluesky handle this by setting it to the createdAt of the profile, and if it
        // doesn't exist, defaults to `1970-01-01`.
        let cts = self
            .created_at
            .clone()
            .unwrap_or_else(|| EPOCH.parse().expect("the epoch is a valid time"));
        let label = |val: &String| Label {
            src: did.clone(),
            uri: profile_uri(did),
            cid: self.cid.clone(),
            val: val.clone(),
            cts: cts.clone(),
            exp: None,
        };
        self.values.iter().map(label).collect()
    }
}

fn profile_uri(did: &Did) -> String {
    format!("{AT_SCHEME}{did}{PROFILE_PATH}")
}

impl Label {
    pub fn is_same_label(&self, other: &Label) -> bool {
        (&self.src, &self.uri, &self.cid, &self.val)
            == (&other.src, &other.uri, &other.cid, &other.val)
    }

    pub fn account(&self) -> Option<Did> {
        let profile = self.uri.strip_prefix(AT_SCHEME);
        let owner = profile.and_then(|rest| rest.strip_suffix(PROFILE_PATH));
        owner.unwrap_or(&self.uri).parse().ok()
    }
}

impl Facts {
    pub fn or(self, other: Facts) -> Facts {
        Facts {
            mini_doc: self.mini_doc.or(other.mini_doc),
            profile: self.profile.or(other.profile),
            status: self.status.or(other.status),
            enrichment: self.enrichment.or(other.enrichment),
            verification: self.verification.or(other.verification),
        }
    }
}

impl From<JobKind> for Facts {
    fn from(kind: JobKind) -> Facts {
        match kind {
            JobKind::Refresh => Facts::default(),
            JobKind::ProfileUpdate(profile) => Facts {
                profile: Some(ProfileChange::Found(profile)),
                ..Facts::default()
            },
            JobKind::AccountUpdate(status) => Facts {
                status: Some(status),
                ..Facts::default()
            },
            JobKind::IdentityUpdate => Facts::default(),
            JobKind::ProfileRemoved => Facts {
                profile: Some(ProfileChange::Removed),
                ..Facts::default()
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AppviewVerification, Profile};

    #[test]
    fn handles_are_normalized_to_lowercase() {
        let handle: Handle = "Alice.BSKY.social".parse().unwrap();
        assert_eq!(handle.as_str(), "alice.bsky.social");
    }

    #[test]
    fn the_invalid_handle_marker_is_rejected() {
        assert!("handle.invalid".parse::<Handle>().is_err());
    }

    #[test]
    fn self_labels_become_labels_issued_by_the_account() {
        let did = "did:plc:alice".parse().unwrap();
        let self_labels = SelfLabels {
            values: vec!["porn".to_owned()],
            cid: Some("bafyrei".to_owned()),
            created_at: None,
        };

        let labels = self_labels.labels(&did);

        assert_eq!(labels.len(), 1);
        assert_eq!(labels[0].src, did);
        assert_eq!(
            labels[0].uri,
            "at://did:plc:alice/app.bsky.actor.profile/self"
        );
        assert_eq!(labels[0].val, "porn");
        assert_eq!(labels[0].cts.as_str(), "1970-01-01T00:00:00.000Z");
    }

    #[test]
    fn a_label_on_an_account_or_its_profile_is_about_that_account() {
        let alice: Did = "did:plc:alice".parse().unwrap();
        let label = |uri: &str| Label {
            src: alice.clone(),
            uri: uri.to_owned(),
            cid: None,
            val: "spam".to_owned(),
            cts: EPOCH.parse().unwrap(),
            exp: None,
        };

        let on_account = label("did:plc:alice");
        let on_profile = label("at://did:plc:alice/app.bsky.actor.profile/self");
        let on_post = label("at://did:plc:alice/app.bsky.feed.post/3k");

        assert_eq!(on_account.account(), Some(alice.clone()));
        assert_eq!(on_profile.account(), Some(alice.clone()));
        assert_eq!(on_post.account(), None);
    }

    #[test]
    fn an_account_whose_handle_has_a_slur_is_not_searchable() {
        let account = Account {
            handle: Some("coon.example".parse().unwrap()),
            ..Account::default()
        };
        assert!(account.searchable_handle().is_none());
    }

    #[test]
    fn a_verified_account_is_searchable_until_its_identity_changes() {
        let handle: Handle = "coons.senate.gov".parse().unwrap();
        let verification = AppviewVerification {
            handle: Some(handle.clone()),
            display_name: None,
            state: VerificationState {
                verifications: Vec::new(),
                verified_status: "valid".to_owned(),
                trusted_verifier_status: "none".to_owned(),
            },
        };
        let mut account = Account {
            handle: Some(handle),
            verification: Some(verification),
            ..Account::default()
        };
        assert!(account.searchable_handle().is_some());

        account.profile = Some(Profile {
            display_name: Some("Someone Else".to_owned()),
            avatar_cid: None,
            self_labels: None,
        });

        assert!(account.current_verification().is_none());
        assert!(account.searchable_handle().is_none());
    }

    #[test]
    fn only_active_accounts_with_handles_are_searchable() {
        let handle = "alice.test".parse().unwrap();
        let mut account = Account {
            handle: Some(handle),
            ..Account::default()
        };
        assert!(account.searchable_handle().is_some());

        account.active = false;
        assert!(account.searchable_handle().is_none());
    }
}
