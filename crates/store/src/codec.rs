use std::{any::type_name, borrow::Cow};

use serde::Serialize;
use serde::de::DeserializeOwned;
use types::{
    Account, AccountV3, AccountV4, BackfillProgress, Change, ChangeV1, ChangeV2, Did, DidV1, DidV2,
    EnrichmentRow, Job, JobV3, LabelJob, LabelJobV1, LabelJobV2, LabelRecord, LabelRecordV1,
    LabelRecordV2,
};

use crate::Error;
use crate::snapshots::Snapshotted;

use types::{AccountV2, JobV1, JobV2};

pub trait Upgrade: Snapshotted + Serialize + DeserializeOwned {
    const VERSION: u8 = 1;

    fn from_version(version: u8, _row: &[u8]) -> Result<Vec<u8>, Error> {
        Err(unsupported::<Self>(version))
    }
}

impl Upgrade for Vec<LabelRecord> {
    const VERSION: u8 = 2;

    fn from_version(version: u8, row: &[u8]) -> Result<Vec<u8>, Error> {
        match version {
            1 => {
                let old: Vec<LabelRecordV1> = postcard::from_bytes(row)?;
                Ok(postcard::to_stdvec(
                    &old.into_iter()
                        .map(LabelRecordV2::try_from)
                        .collect::<Result<Vec<_>, _>>()?,
                )?)
            }
            _ => Err(unsupported::<Self>(version)),
        }
    }
}
impl Upgrade for Account {
    const VERSION: u8 = 4;

    fn from_version(version: u8, row: &[u8]) -> Result<Vec<u8>, Error> {
        match version {
            3 => {
                let old: AccountV3 = postcard::from_bytes(row)?;
                Ok(postcard::to_stdvec(&AccountV4::try_from(old)?)?)
            }
            2 => {
                let old: AccountV2 = postcard::from_bytes(row)?;
                Ok(postcard::to_stdvec(&AccountV3::try_from(old)?)?)
            }
            1 => Ok(add_fields(row, 2)),
            _ => Err(unsupported::<Self>(version)),
        }
    }
}
impl Upgrade for EnrichmentRow {}
impl Upgrade for Job {
    const VERSION: u8 = 3;

    fn from_version(version: u8, row: &[u8]) -> Result<Vec<u8>, Error> {
        match version {
            2 => {
                let old: JobV2 = postcard::from_bytes(row)?;
                Ok(postcard::to_stdvec(&JobV3::try_from(old)?)?)
            }
            1 => {
                let old: JobV1 = postcard::from_bytes(row)?;
                Ok(postcard::to_stdvec(&JobV2::try_from(old)?)?)
            }
            _ => Err(unsupported::<Self>(version)),
        }
    }
}
impl Upgrade for LabelJob {
    const VERSION: u8 = 2;

    fn from_version(version: u8, row: &[u8]) -> Result<Vec<u8>, Error> {
        match version {
            1 => {
                let old: LabelJobV1 = postcard::from_bytes(row)?;
                Ok(postcard::to_stdvec(&LabelJobV2::try_from(old)?)?)
            }
            _ => Err(unsupported::<Self>(version)),
        }
    }
}
impl Upgrade for BackfillProgress {}
impl Upgrade for Option<Did> {
    const VERSION: u8 = 2;

    fn from_version(version: u8, row: &[u8]) -> Result<Vec<u8>, Error> {
        match version {
            1 => {
                let old: Option<DidV1> = postcard::from_bytes(row)?;
                Ok(postcard::to_stdvec(&old.map(DidV2::try_from).transpose()?)?)
            }
            _ => Err(unsupported::<Self>(version)),
        }
    }
}
impl Upgrade for u64 {}
impl Upgrade for Change {
    const VERSION: u8 = 2;

    fn from_version(version: u8, row: &[u8]) -> Result<Vec<u8>, Error> {
        match version {
            1 => {
                let old: ChangeV1 = postcard::from_bytes(row)?;
                Ok(postcard::to_stdvec(&ChangeV2::try_from(old)?)?)
            }
            _ => Err(unsupported::<Self>(version)),
        }
    }
}

pub fn encode<T: Upgrade>(value: &T) -> Result<Vec<u8>, Error> {
    Ok(postcard::to_extend(value, vec![T::VERSION])?)
}

pub fn decode<T: Upgrade>(bytes: &[u8]) -> Result<T, Error> {
    let (&stored, row) = bytes
        .split_first()
        .ok_or(postcard::Error::DeserializeUnexpectedEnd)?;
    if stored > T::VERSION {
        return Err(unsupported::<T>(stored));
    }
    let mut row = Cow::Borrowed(row);
    for version in stored..T::VERSION {
        row = Cow::Owned(T::from_version(version, &row)?);
    }
    Ok(postcard::from_bytes(&row)?)
}

fn add_fields(row: &[u8], count: usize) -> Vec<u8> {
    [row, &vec![0; count]].concat()
}

fn unsupported<T>(version: u8) -> Error {
    Error::UnsupportedVersion {
        kind: type_name::<T>(),
        version,
    }
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;

    use super::*;
    use types::{AccountV1, FactsV1, Job, JobKind, LabelV1, Profile, ProfileV1, Status};

    #[derive(Debug, Deserialize, PartialEq, Serialize)]
    struct Before {
        name: String,
    }

    #[derive(Debug, Deserialize, PartialEq, Serialize)]
    struct After {
        name: String,
        nickname: Option<String>,
        hidden: bool,
    }

    impl Snapshotted for Before {
        const NAME: &'static str = "before";

        fn sample() -> Before {
            Before {
                name: "alice".to_owned(),
            }
        }
    }

    impl Snapshotted for After {
        const NAME: &'static str = "after";

        fn sample() -> After {
            After {
                name: "alice".to_owned(),
                nickname: None,
                hidden: false,
            }
        }
    }

    impl Upgrade for Before {}

    impl Upgrade for After {
        const VERSION: u8 = 2;

        fn from_version(version: u8, row: &[u8]) -> Result<Vec<u8>, Error> {
            match version {
                1 => Ok(add_fields(row, 2)),
                _ => Err(unsupported::<Self>(version)),
            }
        }
    }

    #[test]
    fn a_row_from_an_older_version_gets_its_new_fields_empty() {
        let name = "alice".to_owned();
        let row = encode(&Before { name: name.clone() }).unwrap();

        let after = After {
            name,
            nickname: None,
            hidden: false,
        };
        assert_eq!(decode::<After>(&row).unwrap(), after);
    }

    #[test]
    fn a_row_from_a_newer_version_is_refused() {
        let after = After {
            name: "alice".to_owned(),
            nickname: None,
            hidden: false,
        };
        let row = encode(&after).unwrap();

        let refused = decode::<Before>(&row).unwrap_err();
        assert!(matches!(
            refused,
            Error::UnsupportedVersion { version: 2, .. }
        ));
    }

    #[test]
    fn an_account_row_without_new_fields_can_be_read() {
        let handle = "alice.test".parse().ok();
        let old = AccountV1 {
            handle: handle.clone(),
            profile: ProfileV1::default(),
            active: true,
            verification: None,
        };
        let row = [vec![1], postcard::to_stdvec(&old).unwrap()].concat();

        let account = Account {
            handle,
            ..Account::default()
        };
        assert_eq!(decode::<Account>(&row).unwrap(), account);
    }

    fn old_job(seen: FactsV1) -> Vec<u8> {
        let did = "did:plc:aliceaaaaaaaaaaaaaaaaaaa".parse().unwrap();
        [vec![1], postcard::to_stdvec(&JobV1 { did, seen }).unwrap()].concat()
    }

    #[test]
    fn old_job_with_profile_becomes_profile_update() {
        let profile = ProfileV1 {
            display_name: Some("Alice".to_owned()),
            ..ProfileV1::default()
        };
        let row = old_job(FactsV1 {
            profile: Some(profile.clone()),
            ..FactsV1::default()
        });

        let job = decode::<Job>(&row).unwrap();
        let expected_profile = Profile {
            display_name: Some("Alice".to_owned()),
            ..Profile::default()
        };
        assert_eq!(job.kind, JobKind::ProfileUpdate(expected_profile));
    }

    #[test]
    fn old_job_with_status_becomes_account_update() {
        let row = old_job(FactsV1 {
            status: Some(Status::Inactive),
            ..FactsV1::default()
        });

        let job = decode::<Job>(&row).unwrap();
        assert_eq!(job.kind, JobKind::AccountUpdate(Status::Inactive));
    }

    #[test]
    fn old_labels_row_with_two_records_can_be_read() {
        let record = |val: &str| LabelRecordV1 {
            label: LabelV1 {
                src: "did:plc:labeleraaaaaaaaaaaaaaaaa".parse().unwrap(),
                uri: "did:plc:aliceaaaaaaaaaaaaaaaaaaa".to_owned(),
                cid: None,
                val: val.to_owned(),
                cts: "2026-01-01T00:00:00Z".parse().unwrap(),
                exp: None,
            },
            withdrawn: false,
        };
        let old = vec![record("spam"), record("porn")];
        let row = [vec![1], postcard::to_stdvec(&old).unwrap()].concat();

        let records = decode::<Vec<LabelRecord>>(&row).unwrap();
        let vals: Vec<_> = records
            .iter()
            .map(|record| record.label.val.as_str())
            .collect();
        assert_eq!(vals, ["spam", "porn"]);
    }
}
