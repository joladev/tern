use core::fmt;

use serde::de::{EnumAccess, Error, SeqAccess, VariantAccess, Visitor};
use serde::ser::SerializeTuple;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::ParseError;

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

impl DidV1 {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::str::FromStr for DidV1 {
    type Err = ParseError;

    fn from_str(text: &str) -> Result<DidV1, ParseError> {
        DidV1::try_from(text.to_owned())
    }
}

impl fmt::Display for DidV1 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

const DID_PLC_BYTE_LENGTH: usize = 15;
const DID_PLC_CHARACTER_LENGTH: usize = 24;

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub enum DidV2 {
    Plc([u8; DID_PLC_BYTE_LENGTH]),
    Other(String),
}

impl std::str::FromStr for DidV2 {
    type Err = ParseError;

    fn from_str(text: &str) -> Result<DidV2, ParseError> {
        DidV2::try_from(text.to_owned())
    }
}

impl TryFrom<String> for DidV2 {
    type Error = ParseError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        if value.is_ascii() && value.starts_with("did:") {
            if let Some(rest) = value.strip_prefix("did:plc:") {
                if let Some(decoded) =
                    base32::decode(base32::Alphabet::Rfc4648Lower { padding: false }, rest)
                    && rest.len() == DID_PLC_CHARACTER_LENGTH
                    && let Ok(bytes) = decoded.try_into()
                {
                    return Ok(DidV2::Plc(bytes));
                } else {
                    return Err(ParseError::Did(value));
                }
            }
            return Ok(DidV2::Other(value));
        }
        Err(ParseError::Did(value))
    }
}

impl TryFrom<DidV1> for DidV2 {
    type Error = ParseError;

    fn try_from(value: DidV1) -> Result<Self, Self::Error> {
        value.0.parse()
    }
}

impl fmt::Display for DidV2 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DidV2::Plc(bytes) => {
                let encoded =
                    base32::encode(base32::Alphabet::Rfc4648Lower { padding: false }, bytes);
                f.write_str(&format!("did:plc:{encoded}"))
            }
            DidV2::Other(text) => f.write_str(text),
        }
    }
}

impl Serialize for DidV2 {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if serializer.is_human_readable() {
            self.to_string().serialize(serializer)
        } else {
            match self {
                DidV2::Plc(bytes) => serializer.serialize_newtype_variant("DidV2", 0, "Plc", bytes),
                DidV2::Other(text) => {
                    serializer.serialize_newtype_variant("DidV2", 1, "Other", text)
                }
            }
        }
    }
}

impl<'de> Deserialize<'de> for DidV2 {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        if deserializer.is_human_readable() {
            let text = String::deserialize(deserializer)?;
            DidV2::try_from(text).map_err(D::Error::custom)
        } else {
            read_did(deserializer)
        }
    }
}

const INVALID_HANDLE: &str = "handle.invalid";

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

const SIGNING_KEY_BYTES: usize = 35;

#[derive(Clone, Debug, PartialEq)]
pub struct SigningKeyV2(pub [u8; SIGNING_KEY_BYTES]);

// Human readable formatting of signing keys, base 58 encoded, for use
// eg when writing JSON responses for the API.
impl fmt::Display for SigningKeyV2 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let encoded = bs58::encode(self.0).into_string();
        f.write_str(&format!("z{encoded}"))
    }
}

impl std::str::FromStr for SigningKeyV2 {
    type Err = ParseError;

    fn from_str(text: &str) -> Result<SigningKeyV2, ParseError> {
        let stripped = text
            .strip_prefix("z")
            .ok_or(ParseError::SigningKey("missing z prefix".to_owned()))?;
        let bytes = bs58::decode(stripped)
            .into_vec()
            .map_err(|e| ParseError::SigningKey(e.to_string()))?;
        let array: [u8; SIGNING_KEY_BYTES] = bytes
            .try_into()
            .map_err(|_| ParseError::SigningKey(text.to_owned()))?;
        Ok(SigningKeyV2(array))
    }
}

impl TryFrom<SigningKeyV1> for SigningKeyV2 {
    type Error = ParseError;

    fn try_from(value: SigningKeyV1) -> Result<Self, Self::Error> {
        value.0.parse()
    }
}

impl Serialize for SigningKeyV2 {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if serializer.is_human_readable() {
            self.to_string().serialize(serializer)
        } else {
            let mut tuple = serializer.serialize_tuple(SIGNING_KEY_BYTES)?;
            for item in &self.0 {
                tuple.serialize_element(item)?;
            }
            tuple.end()
        }
    }
}

impl<'de> Deserialize<'de> for SigningKeyV2 {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        if deserializer.is_human_readable() {
            let text = String::deserialize(deserializer)?;
            text.parse().map_err(D::Error::custom)
        } else {
            let bytes = read_byte_array(deserializer)?;
            Ok(SigningKeyV2(bytes))
        }
    }
}

const AVATAR_CID_BYTES: usize = 36;

#[derive(Clone, Debug, PartialEq)]
pub struct AvatarCidV1(pub [u8; AVATAR_CID_BYTES]);

// Human readable formatting of avatar CIDs, for use
// eg when writing JSON responses for the API.
impl fmt::Display for AvatarCidV1 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let encoded = base32::encode(base32::Alphabet::Rfc4648Lower { padding: false }, &self.0);
        f.write_str(&format!("b{encoded}"))
    }
}

impl std::str::FromStr for AvatarCidV1 {
    type Err = ParseError;

    fn from_str(text: &str) -> Result<AvatarCidV1, ParseError> {
        let stripped = text
            .strip_prefix("b")
            .ok_or(ParseError::AvatarCid("missing b prefix".to_owned()))?;
        let bytes = base32::decode(base32::Alphabet::Rfc4648Lower { padding: false }, stripped)
            .ok_or(ParseError::AvatarCid("failed to parse base32".to_owned()))?;
        let array: [u8; AVATAR_CID_BYTES] = bytes
            .try_into()
            .map_err(|_| ParseError::AvatarCid(text.to_owned()))?;
        Ok(AvatarCidV1(array))
    }
}

impl Serialize for AvatarCidV1 {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if serializer.is_human_readable() {
            self.to_string().serialize(serializer)
        } else {
            let mut tuple = serializer.serialize_tuple(AVATAR_CID_BYTES)?;
            for item in &self.0 {
                tuple.serialize_element(item)?;
            }
            tuple.end()
        }
    }
}

impl<'de> Deserialize<'de> for AvatarCidV1 {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        if deserializer.is_human_readable() {
            let text = String::deserialize(deserializer)?;
            text.parse().map_err(D::Error::custom)
        } else {
            let bytes = read_byte_array(deserializer)?;
            Ok(AvatarCidV1(bytes))
        }
    }
}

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

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct MiniDocV2 {
    #[serde(
        serialize_with = "handle_or_invalid",
        deserialize_with = "handle_or_none"
    )]
    pub handle: Option<HandleV1>,
    pub pds: PdsUrlV1,
    pub signing_key: SigningKeyV2,
}

impl TryFrom<MiniDocV1> for MiniDocV2 {
    type Error = ParseError;

    fn try_from(value: MiniDocV1) -> Result<Self, Self::Error> {
        Ok(MiniDocV2 {
            handle: value.handle,
            pds: value.pds,
            signing_key: SigningKeyV2::try_from(value.signing_key)?,
        })
    }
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

impl TryFrom<AccountV1> for AccountV2 {
    type Error = ParseError;

    fn try_from(value: AccountV1) -> Result<Self, Self::Error> {
        Ok(AccountV2 {
            handle: value.handle,
            profile: value.profile,
            active: value.active,
            verification: value.verification,
            pds_url: None,
            signing_key: None,
        })
    }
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

impl TryFrom<AccountV2> for AccountV3 {
    type Error = ParseError;

    fn try_from(value: AccountV2) -> Result<Self, Self::Error> {
        let profile = if value.profile.avatar_cid.is_none()
            && value.profile.display_name.is_none()
            && value.profile.self_labels.is_none()
        {
            None
        } else {
            Some(value.profile)
        };
        Ok(AccountV3 {
            handle: value.handle,
            profile,
            active: value.active,
            verification: value.verification,
            pds_url: value.pds_url,
            signing_key: value.signing_key,
        })
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct AccountV4 {
    pub handle: Option<HandleV1>,
    pub profile: Option<ProfileV2>,
    pub active: bool,
    pub verification: Option<AppviewVerificationV2>,
    pub pds_url: Option<PdsUrlV1>,
    pub signing_key: Option<SigningKeyV2>,
}

impl TryFrom<AccountV3> for AccountV4 {
    type Error = ParseError;

    fn try_from(value: AccountV3) -> Result<Self, Self::Error> {
        Ok(AccountV4 {
            handle: value.handle,
            profile: value.profile.map(ProfileV2::try_from).transpose()?,
            active: value.active,
            verification: value
                .verification
                .map(AppviewVerificationV2::try_from)
                .transpose()?,
            pds_url: value.pds_url,
            signing_key: value.signing_key.map(SigningKeyV2::try_from).transpose()?,
        })
    }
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
pub struct AppviewVerificationV2 {
    pub handle: Option<HandleV1>,
    pub display_name: Option<String>,
    pub state: VerificationStateV2,
}

impl TryFrom<AppviewVerificationV1> for AppviewVerificationV2 {
    type Error = ParseError;

    fn try_from(value: AppviewVerificationV1) -> Result<Self, Self::Error> {
        Ok(AppviewVerificationV2 {
            handle: value.handle,
            display_name: value.display_name,
            state: VerificationStateV2::try_from(value.state)?,
        })
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct VerificationStateV1 {
    pub verifications: Vec<VerificationV1>,
    pub verified_status: String,
    pub trusted_verifier_status: String,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct VerificationStateV2 {
    pub verifications: Vec<VerificationV2>,
    pub verified_status: String,
    pub trusted_verifier_status: String,
}

impl TryFrom<VerificationStateV1> for VerificationStateV2 {
    type Error = ParseError;

    fn try_from(value: VerificationStateV1) -> Result<Self, Self::Error> {
        let verifications = value
            .verifications
            .into_iter()
            .map(VerificationV2::try_from)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(VerificationStateV2 {
            verifications,
            verified_status: value.verified_status,
            trusted_verifier_status: value.trusted_verifier_status,
        })
    }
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

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct VerificationV2 {
    pub issuer: DidV2,
    pub issuer_display_name: Option<String>,
    pub issuer_handle: Option<HandleV1>,
    pub uri: String,
    pub is_valid: bool,
    pub created_at: DatetimeV1,
}

impl TryFrom<VerificationV1> for VerificationV2 {
    type Error = ParseError;

    fn try_from(value: VerificationV1) -> Result<Self, Self::Error> {
        Ok(VerificationV2 {
            issuer: DidV2::try_from(value.issuer)?,
            issuer_display_name: value.issuer_display_name,
            issuer_handle: value
                .issuer_handle
                .and_then(|handle| HandleV1::try_from(handle).ok()),
            uri: value.uri,
            is_valid: value.is_valid,
            created_at: value.created_at,
        })
    }
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct ProfileV1 {
    pub display_name: Option<String>,
    pub avatar_cid: Option<String>,
    pub self_labels: Option<SelfLabelsV1>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct ProfileV2 {
    pub display_name: Option<String>,
    pub avatar_cid: Option<AvatarCidV1>,
    pub self_labels: Option<SelfLabelsV2>,
}

impl TryFrom<ProfileV1> for ProfileV2 {
    type Error = ParseError;

    fn try_from(value: ProfileV1) -> Result<Self, Self::Error> {
        Ok(ProfileV2 {
            display_name: value.display_name,
            avatar_cid: value.avatar_cid.map(|cid| cid.parse()).transpose()?,
            self_labels: value.self_labels.map(SelfLabelsV2::try_from).transpose()?,
        })
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct SelfLabelsV1 {
    pub values: Vec<String>,
    pub cid: Option<String>,
    pub created_at: Option<DatetimeV1>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct SelfLabelsV2 {
    pub values: Vec<String>,
    pub cid: Option<CidV1>,
    pub created_at: Option<DatetimeV1>,
}

impl TryFrom<SelfLabelsV1> for SelfLabelsV2 {
    type Error = ParseError;

    fn try_from(value: SelfLabelsV1) -> Result<Self, Self::Error> {
        Ok(SelfLabelsV2 {
            values: value.values,
            cid: value.cid.map(|cid| cid.parse()).transpose()?,
            created_at: value.created_at,
        })
    }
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
pub struct LabelV2 {
    pub src: DidV2,
    pub uri: String,
    pub cid: Option<CidV1>,
    pub val: String,
    pub cts: DatetimeV1,
    pub exp: Option<DatetimeV1>,
}

impl TryFrom<LabelV1> for LabelV2 {
    type Error = ParseError;

    fn try_from(value: LabelV1) -> Result<Self, Self::Error> {
        Ok(LabelV2 {
            src: DidV2::try_from(value.src)?,
            uri: value.uri,
            cid: value.cid.map(|cid| cid.parse()).transpose()?,
            val: value.val,
            cts: value.cts,
            exp: value.exp,
        })
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct LabelRecordV1 {
    pub label: LabelV1,
    pub withdrawn: bool,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct LabelRecordV2 {
    pub label: LabelV2,
    pub withdrawn: bool,
}

impl TryFrom<LabelRecordV1> for LabelRecordV2 {
    type Error = ParseError;

    fn try_from(value: LabelRecordV1) -> Result<Self, Self::Error> {
        Ok(LabelRecordV2 {
            label: LabelV2::try_from(value.label)?,
            withdrawn: value.withdrawn,
        })
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct LabelJobV1 {
    pub did: DidV1,
    pub records: Vec<LabelRecordV1>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct LabelJobV2 {
    pub did: DidV2,
    pub records: Vec<LabelRecordV2>,
}

impl TryFrom<LabelJobV1> for LabelJobV2 {
    type Error = ParseError;

    fn try_from(value: LabelJobV1) -> Result<Self, Self::Error> {
        let records = value
            .records
            .into_iter()
            .map(LabelRecordV2::try_from)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(LabelJobV2 {
            did: DidV2::try_from(value.did)?,
            records,
        })
    }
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
pub enum ProfileChangeV2 {
    Found(ProfileV2),
    Removed,
}

impl TryFrom<ProfileChangeV1> for ProfileChangeV2 {
    type Error = ParseError;

    fn try_from(value: ProfileChangeV1) -> Result<Self, Self::Error> {
        match value {
            ProfileChangeV1::Found(profile) => {
                Ok(ProfileChangeV2::Found(ProfileV2::try_from(profile)?))
            }
            ProfileChangeV1::Removed => Ok(ProfileChangeV2::Removed),
        }
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub enum VerificationChangeV1 {
    Found(AppviewVerificationV1),
    Removed,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub enum VerificationChangeV2 {
    Found(AppviewVerificationV2),
    Removed,
}

impl TryFrom<VerificationChangeV1> for VerificationChangeV2 {
    type Error = ParseError;

    fn try_from(value: VerificationChangeV1) -> Result<Self, Self::Error> {
        match value {
            VerificationChangeV1::Found(verification) => Ok(VerificationChangeV2::Found(
                AppviewVerificationV2::try_from(verification)?,
            )),
            VerificationChangeV1::Removed => Ok(VerificationChangeV2::Removed),
        }
    }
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

impl TryFrom<FactsV1> for FactsV2 {
    type Error = ParseError;

    fn try_from(value: FactsV1) -> Result<Self, Self::Error> {
        Ok(FactsV2 {
            mini_doc: value.mini_doc,
            profile: value.profile.map(ProfileChangeV1::Found),
            status: value.status,
            enrichment: value.enrichment,
            verification: value.verification.map(|verification| match verification {
                Some(verification) => VerificationChangeV1::Found(verification),
                None => VerificationChangeV1::Removed,
            }),
        })
    }
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct FactsV3 {
    pub mini_doc: Option<MiniDocV2>,
    pub profile: Option<ProfileChangeV2>,
    pub status: Option<StatusV1>,
    pub enrichment: Option<EnrichmentV1>,
    pub verification: Option<VerificationChangeV2>,
}

impl TryFrom<FactsV2> for FactsV3 {
    type Error = ParseError;

    fn try_from(value: FactsV2) -> Result<Self, Self::Error> {
        Ok(FactsV3 {
            mini_doc: value.mini_doc.map(MiniDocV2::try_from).transpose()?,
            profile: value.profile.map(ProfileChangeV2::try_from).transpose()?,
            status: value.status,
            enrichment: value.enrichment,
            verification: value
                .verification
                .map(VerificationChangeV2::try_from)
                .transpose()?,
        })
    }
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

impl TryFrom<JobV1> for JobV2 {
    type Error = ParseError;

    fn try_from(value: JobV1) -> Result<Self, Self::Error> {
        let kind = if let Some(profile) = value.seen.profile {
            JobKindV1::ProfileUpdate(profile)
        } else if let Some(status) = value.seen.status {
            JobKindV1::AccountUpdate(status)
        } else {
            JobKindV1::Refresh
        };
        Ok(JobV2 {
            did: value.did,
            kind,
        })
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct JobV3 {
    pub did: DidV2,
    pub kind: JobKindV2,
}

impl TryFrom<JobV2> for JobV3 {
    type Error = ParseError;

    fn try_from(value: JobV2) -> Result<Self, Self::Error> {
        Ok(JobV3 {
            did: DidV2::try_from(value.did)?,
            kind: JobKindV2::try_from(value.kind)?,
        })
    }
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

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize, Default)]
pub enum JobKindV2 {
    #[default]
    Refresh,
    ProfileUpdate(ProfileV2),
    AccountUpdate(StatusV1),
    IdentityUpdate,
    ProfileRemoved,
}

impl TryFrom<JobKindV1> for JobKindV2 {
    type Error = ParseError;

    fn try_from(value: JobKindV1) -> Result<Self, Self::Error> {
        match value {
            JobKindV1::Refresh => Ok(JobKindV2::Refresh),
            JobKindV1::ProfileUpdate(profile) => {
                Ok(JobKindV2::ProfileUpdate(ProfileV2::try_from(profile)?))
            }
            JobKindV1::AccountUpdate(status) => Ok(JobKindV2::AccountUpdate(status)),
            JobKindV1::IdentityUpdate => Ok(JobKindV2::IdentityUpdate),
            JobKindV1::ProfileRemoved => Ok(JobKindV2::ProfileRemoved),
        }
    }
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
pub enum ChangeKindV2 {
    Facts {
        facts: Box<FactsV3>,
        fetched_at: i64,
    },
    Labels(Vec<LabelRecordV2>),
}

impl TryFrom<ChangeKindV1> for ChangeKindV2 {
    type Error = ParseError;

    fn try_from(value: ChangeKindV1) -> Result<Self, Self::Error> {
        match value {
            ChangeKindV1::Facts { facts, fetched_at } => Ok(ChangeKindV2::Facts {
                facts: Box::new(FactsV3::try_from(*facts)?),
                fetched_at,
            }),
            ChangeKindV1::Labels(records) => {
                let records = records
                    .into_iter()
                    .map(LabelRecordV2::try_from)
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(ChangeKindV2::Labels(records))
            }
        }
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct ChangeV1 {
    pub key: JobKeyV1,
    pub kind: ChangeKindV1,
    pub did: DidV1,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
pub struct ChangeV2 {
    pub key: JobKeyV1,
    pub kind: ChangeKindV2,
    pub did: DidV2,
}

impl TryFrom<ChangeV1> for ChangeV2 {
    type Error = ParseError;

    fn try_from(value: ChangeV1) -> Result<Self, Self::Error> {
        Ok(ChangeV2 {
            key: value.key,
            kind: ChangeKindV2::try_from(value.kind)?,
            did: DidV2::try_from(value.did)?,
        })
    }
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

#[derive(Clone, Debug, PartialEq)]
pub struct CidV1(pub Vec<u8>);

impl std::str::FromStr for CidV1 {
    type Err = ParseError;

    fn from_str(text: &str) -> Result<CidV1, ParseError> {
        let stripped = text
            .strip_prefix("b")
            .ok_or(ParseError::AvatarCid("missing b prefix".to_owned()))?;
        let bytes = base32::decode(base32::Alphabet::Rfc4648Lower { padding: false }, stripped)
            .ok_or(ParseError::AvatarCid("failed to parse base32".to_owned()))?;
        Ok(CidV1(bytes))
    }
}

impl fmt::Display for CidV1 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let encoded = base32::encode(base32::Alphabet::Rfc4648Lower { padding: false }, &self.0);
        f.write_str(&format!("b{encoded}"))
    }
}

impl Serialize for CidV1 {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if serializer.is_human_readable() {
            self.to_string().serialize(serializer)
        } else {
            self.0.serialize(serializer)
        }
    }
}

impl<'de> Deserialize<'de> for CidV1 {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        if deserializer.is_human_readable() {
            let text = String::deserialize(deserializer)?;
            text.parse().map_err(D::Error::custom)
        } else {
            Ok(CidV1(Vec::deserialize(deserializer)?))
        }
    }
}

// Helper inspired by https://github.com/oxidecomputer/byte-wrapper/blob/main/src/hex_array.rs#L289
// to solve the problem of reading byte arrays larger than 32 bytes with serde.
fn read_byte_array<'de, D: Deserializer<'de>, const N: usize>(
    deserializer: D,
) -> Result<[u8; N], D::Error> {
    struct ByteArrayVisitor<const N: usize>;

    impl<'de, const N: usize> Visitor<'de> for ByteArrayVisitor<N> {
        type Value = [u8; N];

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(formatter, "{N} bytes")
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<[u8; N], A::Error> {
            let mut bytes = [0; N];
            for (index, byte) in bytes.iter_mut().enumerate() {
                *byte = seq
                    .next_element()?
                    .ok_or_else(|| A::Error::invalid_length(index, &self))?;
            }
            Ok(bytes)
        }
    }

    deserializer.deserialize_tuple(N, ByteArrayVisitor::<N>)
}

fn read_did<'de, D: Deserializer<'de>>(deserializer: D) -> Result<DidV2, D::Error> {
    struct DidV2Visitor;

    impl<'de> Visitor<'de> for DidV2Visitor {
        type Value = DidV2;

        fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(formatter, "a DID")
        }

        fn visit_enum<A: EnumAccess<'de>>(self, data: A) -> Result<DidV2, A::Error> {
            let (index, variant): (u32, _) = data.variant()?;
            match index {
                0 => variant.newtype_variant().map(DidV2::Plc),
                1 => variant.newtype_variant().map(DidV2::Other),
                other => Err(A::Error::custom(format!("unknown DID variant {other}"))),
            }
        }
    }

    deserializer.deserialize_enum("DidV2", &["Plc", "Other"], DidV2Visitor)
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

    #[test]
    fn round_trips_signing_key_v2() {
        let raw = "zQ3shpq1g134o7HGDb86CtQFxnHqzx5pZWknrVX2Waum3fF6j";
        let signing_key: SigningKeyV2 = raw.parse().unwrap();

        assert_eq!(signing_key.to_string(), raw);
    }

    #[test]
    fn round_trips_avatar_cid_v1() {
        let raw = "bafkreibl3adms7yoacxruh6dgkh2oy5je2lshsg3r6we7e5pohnrq3losa";
        let avatar_cid: AvatarCidV1 = raw.parse().unwrap();

        assert_eq!(avatar_cid.to_string(), raw);
    }

    #[test]
    fn incorrect_length_plc_dids_are_rejected() {
        let too_long: ParseError = "did:plc:ewvi7nxzyoun6zhxrhs64oiza"
            .parse::<DidV2>()
            .unwrap_err();
        assert!(matches!(too_long, ParseError::Did(_)));
    }
}
