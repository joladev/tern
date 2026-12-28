mod slurs;
pub mod stored;

use std::collections::HashMap;
use std::error::Error;
use std::iter;

use serde::Deserialize;

pub use stored::versions::ParseError;
pub use stored::versions::{AccountV1, AccountV2, FactsV1, JobV1};
pub use stored::versions::{
    AccountV3 as Account, AppviewVerificationV1 as AppviewVerification,
    BackfillProgressV1 as BackfillProgress, ChangeKindV1 as ChangeKind, ChangeV1 as Change,
    DatetimeV1 as Datetime, DidV1 as Did, EnrichmentRowV1 as EnrichmentRow,
    EnrichmentV1 as Enrichment, FactsV2 as Facts, HandleV1 as Handle, JobKeyV1 as JobKey,
    JobKindV1 as JobKind, JobV2 as Job, LabelJobV1 as LabelJob, LabelRecordV1 as LabelRecord,
    LabelV1 as Label, MiniDocV1 as MiniDoc, PdsUrlV1 as PdsUrl, ProfileChangeV1 as ProfileChange,
    ProfileV1 as Profile, SelfLabelsV1 as SelfLabels, SigningKeyV1 as SigningKey,
    StatusV1 as Status, VerificationChangeV1 as VerificationChange,
    VerificationStateV1 as VerificationState, VerificationV1 as Verification,
};

const MAX_DISPLAY_NAME_BYTES: usize = 640;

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
            cid,
            created_at,
        });
        Profile {
            display_name: display_name(record.display_name),
            avatar_cid: record.avatar.map(Blob::into_cid),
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
