use serde::{Deserialize, Deserializer, Serialize, Serializer};

const INVALID_HANDLE: &str = "handle.invalid";

#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(try_from = "String")]
pub struct DidV1(pub(super) String);

impl TryFrom<String> for DidV1 {
    type Error = ParseError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        if value.starts_with("did:") && value.is_ascii() {
            return Ok(DidV1(value));
        }
        Err(ParseError::Did(value))
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(try_from = "String")]
pub struct HandleV1(pub(super) String);

impl TryFrom<String> for HandleV1 {
    type Error = ParseError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        let handle = value.to_ascii_lowercase();
        if handle.is_ascii() && handle.contains('.') && handle != INVALID_HANDLE {
            return Ok(HandleV1(handle));
        }
        Err(ParseError::Handle(value))
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(try_from = "String")]
pub struct DatetimeV1 {
    pub(super) text: String,
    pub(super) timestamp: jiff::Timestamp,
}

impl TryFrom<String> for DatetimeV1 {
    type Error = ParseError;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        match text.parse() {
            Ok(timestamp) => Ok(DatetimeV1 { text, timestamp }),
            Err(_) => Err(ParseError::Datetime(text)),
        }
    }
}

impl Serialize for DatetimeV1 {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.text)
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(try_from = "String")]
pub struct PdsUrlV1(pub(super) String);

impl TryFrom<String> for PdsUrlV1 {
    type Error = ParseError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        if (value.starts_with("https://") || value.starts_with("http://")) && value.is_ascii() {
            return Ok(PdsUrlV1(value));
        }
        Err(ParseError::PdsUrl(value))
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct SigningKeyV1(pub String);

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct MiniDocV1 {
    #[serde(
        serialize_with = "handle_or_invalid",
        deserialize_with = "handle_or_none"
    )]
    pub handle: Option<HandleV1>,
    pub pds: PdsUrlV1,
    pub signing_key: SigningKeyV1,
}

fn handle_or_none<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<HandleV1>, D::Error> {
    String::deserialize(deserializer).map(|handle| HandleV1::try_from(handle).ok())
}

fn handle_or_invalid<S: Serializer>(
    handle: &Option<HandleV1>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let handle = handle.as_ref().map_or(INVALID_HANDLE, HandleV1::as_str);
    serializer.serialize_str(handle)
}

#[derive(Debug, thiserror::Error)]
pub enum ParseError {
    #[error("invalid DID `{0}`")]
    Did(String),
    #[error("invalid handle `{0}`")]
    Handle(String),
    #[error("invalid date and time `{0}`")]
    Datetime(String),
    #[error("invalid PDS URL `{0}`")]
    PdsUrl(String),
}

#[derive(Serialize)]
pub struct AccountV1 {
    pub handle: Option<HandleV1>,
    pub profile: ProfileV1,
    pub active: bool,
    pub verification: Option<AppviewVerificationV1>,
}

#[derive(Default, Deserialize, Serialize)]
pub struct AccountV2 {
    pub handle: Option<HandleV1>,
    pub profile: ProfileV1,
    pub active: bool,
    pub verification: Option<AppviewVerificationV1>,
    pub pds_url: Option<PdsUrlV1>,
    pub signing_key: Option<SigningKeyV1>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct AccountV3 {
    pub handle: Option<HandleV1>,
    pub profile: Option<ProfileV1>,
    pub active: bool,
    pub verification: Option<AppviewVerificationV1>,
    pub pds_url: Option<PdsUrlV1>,
    pub signing_key: Option<SigningKeyV1>,
}

/// A verification is for one handle and one display name. If the account changes either,
/// the verification no longer applies. We store that handle and name next to the
/// verification, and only show it while the account still has both.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct AppviewVerificationV1 {
    pub handle: Option<HandleV1>,
    pub display_name: Option<String>,
    pub state: VerificationStateV1,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct VerificationStateV1 {
    pub verifications: Vec<VerificationV1>,
    pub verified_status: String,
    pub trusted_verifier_status: String,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct VerificationV1 {
    pub issuer: DidV1,
    pub issuer_display_name: Option<String>,
    pub issuer_handle: Option<String>,
    pub uri: String,
    pub is_valid: bool,
    pub created_at: DatetimeV1,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct ProfileV1 {
    pub display_name: Option<String>,
    pub avatar_cid: Option<String>,
    pub self_labels: Option<SelfLabelsV1>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct SelfLabelsV1 {
    pub values: Vec<String>,
    pub cid: Option<String>,
    pub created_at: Option<DatetimeV1>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct LabelV1 {
    pub src: DidV1,
    pub uri: String,
    pub cid: Option<String>,
    pub val: String,
    pub cts: DatetimeV1,
    pub exp: Option<DatetimeV1>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct LabelRecordV1 {
    pub label: LabelV1,
    pub withdrawn: bool,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct LabelJobV1 {
    pub did: DidV1,
    pub records: Vec<LabelRecordV1>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct EnrichmentV1 {
    pub followers: u64,
    pub created_at: Option<DatetimeV1>,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
pub enum StatusV1 {
    Active,
    Inactive,
    Deleted,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub enum ProfileChangeV1 {
    Found(ProfileV1),
    Removed,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub enum VerificationChangeV1 {
    Found(AppviewVerificationV1),
    Removed,
}

#[derive(Default, Deserialize, Serialize)]
pub struct FactsV1 {
    pub mini_doc: Option<MiniDocV1>,
    pub profile: Option<ProfileV1>,
    pub status: Option<StatusV1>,
    pub enrichment: Option<EnrichmentV1>,
    pub verification: Option<Option<AppviewVerificationV1>>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct FactsV2 {
    pub mini_doc: Option<MiniDocV1>,
    pub profile: Option<ProfileChangeV1>,
    pub status: Option<StatusV1>,
    pub enrichment: Option<EnrichmentV1>,
    pub verification: Option<VerificationChangeV1>,
}

#[derive(Deserialize, Serialize)]
pub struct JobV1 {
    pub did: DidV1,
    pub seen: FactsV1,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct JobV2 {
    pub did: DidV1,
    pub kind: JobKindV1,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize, Default)]
pub enum JobKindV1 {
    #[default]
    Refresh,
    ProfileUpdate(ProfileV1),
    AccountUpdate(StatusV1),
    IdentityUpdate,
    ProfileRemoved,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
pub struct JobKeyV1(pub [u8; 9]);

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub enum ChangeKindV1 {
    Facts {
        facts: Box<FactsV2>,
        fetched_at: i64,
    },
    Labels(Vec<LabelRecordV1>),
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct ChangeV1 {
    pub key: JobKeyV1,
    pub kind: ChangeKindV1,
    pub did: DidV1,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct BackfillProgressV1 {
    pub cursor: Option<String>,
    pub finished: bool,
}

#[derive(Deserialize, Serialize)]
pub struct EnrichmentRowV1 {
    pub enrichment: EnrichmentV1,
    pub fetched_at: i64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_a_mini_doc_with_handle() {
        let body = r#"{
                "did": "did:plc:bvraa6gajy4tfr3eh2sisdkr",
                "handle": "jola.dev",
                "pds": "https://pds.cove.town",
                "signing_key": "zQ3shpq1g134o7HGDb86CtQFxnHqzx5pZWknrVX2Waum3fF6j"
            }"#;

        let result: MiniDocV1 = serde_json::from_str(body).unwrap();
        let mini_doc = MiniDocV1 {
            handle: "jola.dev".parse().ok(),
            pds: "https://pds.cove.town".parse().unwrap(),
            signing_key: SigningKeyV1(
                "zQ3shpq1g134o7HGDb86CtQFxnHqzx5pZWknrVX2Waum3fF6j".to_owned(),
            ),
        };
        assert_eq!(result, mini_doc);
    }

    #[test]
    fn reads_a_mini_doc_without_handle() {
        let body = r#"{
                "did": "did:plc:bvraa6gajy4tfr3eh2sisdkr",
                "handle": "handle.invalid",
                "pds": "https://pds.cove.town",
                "signing_key": "zQ3shpq1g134o7HGDb86CtQFxnHqzx5pZWknrVX2Waum3fF6j"
            }"#;

        let result: MiniDocV1 = serde_json::from_str(body).unwrap();
        let mini_doc = MiniDocV1 {
            handle: None,
            pds: "https://pds.cove.town".parse().unwrap(),
            signing_key: SigningKeyV1(
                "zQ3shpq1g134o7HGDb86CtQFxnHqzx5pZWknrVX2Waum3fF6j".to_owned(),
            ),
        };
        assert_eq!(result, mini_doc);
    }
}
