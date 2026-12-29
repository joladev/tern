mod slurs;
pub mod stored;

use std::collections::HashMap;
use std::error::Error;
use std::iter;

use serde::Deserialize;

pub use stored::versions::{
    AccountV1, AccountV2, AccountV3, AccountV4, AppviewVerificationV2, ChangeV1, ChangeV2, DidV1,
    DidV2, FactsV1, JobKindV1, JobV1, JobV2, JobV3, LabelJobV1, LabelJobV2, LabelRecordV1,
    LabelRecordV2, LabelV1, ProfileV1, ProfileV2, VerificationStateV2, VerificationV2,
};
pub use stored::versions::{
    AccountV4 as Account, AppviewVerificationV2 as AppviewVerification, AvatarCidV1 as AvatarCid,
    BackfillProgressV1 as BackfillProgress, ChangeKindV2 as ChangeKind, ChangeV2 as Change,
    CidV1 as Cid, DatetimeV1 as Datetime, DidV2 as Did, EnrichmentRowV1 as EnrichmentRow,
    EnrichmentV1 as Enrichment, FactsV3 as Facts, HandleV1 as Handle, JobKeyV1 as JobKey,
    JobKindV2 as JobKind, JobV3 as Job, LabelJobV2 as LabelJob, LabelRecordV2 as LabelRecord,
    LabelV2 as Label, MiniDocV2 as MiniDoc, PdsUrlV1 as PdsUrl, ProfileChangeV2 as ProfileChange,
    ProfileV2 as Profile, SelfLabelsV2 as SelfLabels, SigningKeyV2 as SigningKey,
    StatusV1 as Status, VerificationChangeV2 as VerificationChange,
    VerificationStateV2 as VerificationState, VerificationV2 as Verification,
};

use crate::stored::versions::AvatarCidV1;

const MAX_DISPLAY_NAME_BYTES: usize = 640;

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
    #[error("invalid signing key `{0}`")]
    SigningKey(String),
    #[error("invalid CID `{0}`")]
    AvatarCid(String),
}

#[derive(Debug, Default, PartialEq)]
pub struct Fetched {
    pub facts: HashMap<Did, Facts>,
    pub failed: Vec<Did>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Input {
    Primary(Change),
    Replica(u64, Change),
}

impl Input {
    pub fn change(&self) -> &Change {
        match self {
            Input::Primary(change) | Input::Replica(_, change) => change,
        }
    }
}

pub fn display_name(name: Option<String>) -> Option<String> {
    let mut name = name.filter(|name| !name.is_empty())?;
    name.truncate(name.floor_char_boundary(MAX_DISPLAY_NAME_BYTES));
    Some(name)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProfileRecord {
    display_name: Option<String>,
    avatar: Option<Blob>,
    labels: Option<RecordLabels>,
    created_at: Option<String>,
}

#[derive(Deserialize)]
struct RecordLabels {
    #[serde(default)]
    values: Vec<RecordLabel>,
}

#[derive(Deserialize)]
struct RecordLabel {
    val: String,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Blob {
    Current { r#ref: BlobRef },
    Legacy { cid: String },
}

impl Blob {
    fn into_cid(self) -> String {
        match self {
            Blob::Current { r#ref } => r#ref.link,
            Blob::Legacy { cid } => cid,
        }
    }

    fn into_avatar_cid(self) -> Option<AvatarCidV1> {
        self.into_cid().parse().ok()
    }
}

#[derive(Deserialize)]
struct BlobRef {
    #[serde(rename = "$link")]
    link: String,
}

impl Profile {
    pub fn from_record(record: ProfileRecord, cid: Option<String>) -> Profile {
        let labels = record.labels.map(|labels| labels.values);
        let values: Vec<String> = labels
            .unwrap_or_default()
            .into_iter()
            .map(|label| label.val)
            .collect();
        let created_at = record
            .created_at
            .and_then(|time| Datetime::try_from(time).ok());
        let self_labels = (!values.is_empty()).then_some(SelfLabels {
            values,
            cid: cid.and_then(|cid| cid.parse().ok()),
            created_at,
        });
        Profile {
            display_name: display_name(record.display_name),
            avatar_cid: record.avatar.and_then(Blob::into_avatar_cid),
            self_labels,
        }
    }
}

pub fn error_chain(error: &(dyn Error + 'static)) -> String {
    iter::successors(Some(error), |&error| error.source())
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(": ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn display_names_are_cut_to_the_lexicon_limit() {
        let name = display_name(Some("東".repeat(300))).unwrap();
        assert_eq!(name, "東".repeat(213));
        assert_eq!(display_name(Some(String::new())), None);
    }
}
