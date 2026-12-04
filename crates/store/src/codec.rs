mod versions;
use std::{any::type_name, borrow::Cow};

use serde::Serialize;
use serde::de::DeserializeOwned;
use types::{Account, Did, Job, JobKind, LabelJob, LabelRecord};

use crate::snapshots::Snapshotted;
use crate::{BackfillProgress, EnrichmentRow, Error};

use versions::{AccountV2, JobV1};

pub(crate) trait Stored: Snapshotted + Serialize + DeserializeOwned {
    const VERSION: u8 = 1;

    fn from_version(version: u8, _row: &[u8]) -> Result<Vec<u8>, Error> {
        Err(unsupported::<Self>(version))
    }
}

impl Stored for Vec<LabelRecord> {}
impl Stored for Account {
    const VERSION: u8 = 3;

    fn from_version(version: u8, row: &[u8]) -> Result<Vec<u8>, Error> {
        match version {
            2 => {
                let old: AccountV2 = postcard::from_bytes(row)?;
                let profile = if old.profile.avatar_cid.is_none()
                    && old.profile.display_name.is_none()
                    && old.profile.self_labels.is_none()
                {
                    None
                } else {
                    Some(old.profile)
                };
                Ok(postcard::to_stdvec(&Account {
                    handle: old.handle,
                    active: old.active,
                    verification: old.verification,
                    pds_url: old.pds_url,
                    signing_key: old.signing_key,
                    profile,
                })?)
            }
            1 => Ok(add_fields(row, 2)),
            _ => Err(unsupported::<Self>(version)),
        }
    }
}
impl Stored for EnrichmentRow {}

impl Stored for Job {
    const VERSION: u8 = 2;

    fn from_version(version: u8, row: &[u8]) -> Result<Vec<u8>, Error> {
        match version {
            1 => {
                let old: JobV1 = postcard::from_bytes(row)?;
                let kind = if let Some(profile) = old.seen.profile {
                    JobKind::ProfileUpdate(profile)
                } else if let Some(status) = old.seen.status {
                    JobKind::AccountUpdate(status)
                } else {
                    JobKind::Refresh
                };
                Ok(postcard::to_stdvec(&Job { did: old.did, kind })?)
            }
            _ => Err(unsupported::<Self>(version)),
        }
    }
}
impl Stored for LabelJob {}
impl Stored for BackfillProgress {}
impl Stored for Option<Did> {}
impl Stored for u64 {}

pub(crate) fn encode<T: Stored>(value: &T) -> Result<Vec<u8>, Error> {
    Ok(postcard::to_extend(value, vec![T::VERSION])?)
}

pub(crate) fn decode<T: Stored>(bytes: &[u8]) -> Result<T, Error> {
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

    use super::versions::{AccountV1, FactsV1, JobV1};
    use super::*;
    use types::{Handle, JobKind, Profile, Status};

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

    impl Stored for Before {}

    impl Stored for After {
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
        let handle = Handle::try_from("alice.test".to_owned()).ok();
        let old = AccountV1 {
            handle: handle.clone(),
            profile: Profile::default(),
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
        let did = Did::try_from("did:plc:alice".to_owned()).unwrap();
        [vec![1], postcard::to_stdvec(&JobV1 { did, seen }).unwrap()].concat()
    }

    #[test]
    fn old_job_with_profile_becomes_profile_update() {
        let profile = Profile {
            display_name: Some("Alice".to_owned()),
            ..Profile::default()
        };
        let row = old_job(FactsV1 {
            profile: Some(profile.clone()),
            ..FactsV1::default()
        });

        let job = decode::<Job>(&row).unwrap();
        assert_eq!(job.kind, JobKind::ProfileUpdate(profile));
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
}
