use std::any::type_name;

use serde::Serialize;
use serde::de::DeserializeOwned;
use types::{Account, Did, Facts, Job, JobKind, LabelJob, LabelRecord};

use crate::{BackfillProgress, EnrichmentRow, Error};

pub(crate) trait Stored: Serialize + DeserializeOwned {
    const VERSION: u8 = 1;

    fn from_version(_version: u8, _row: &[u8]) -> Option<Result<Self, Error>> {
        None
    }
}

impl Stored for Account {
    const VERSION: u8 = 2;

    fn from_version(version: u8, row: &[u8]) -> Option<Result<Account, Error>> {
        match version {
            1 => Some(add_fields(row, 2)),
            _ => None,
        }
    }
}
impl Stored for EnrichmentRow {}
impl Stored for Vec<LabelRecord> {}
impl Stored for Job {
    const VERSION: u8 = 2;

    fn from_version(version: u8, row: &[u8]) -> Option<Result<Job, Error>> {
        match version {
            1 => Some(
                postcard::from_bytes::<(Did, Facts)>(row)
                    .map(|(did, facts)| {
                        let kind = if let Some(profile) = facts.profile {
                            JobKind::ProfileUpdate(profile)
                        } else if let Some(status) = facts.status {
                            JobKind::AccountUpdate(status)
                        } else {
                            JobKind::Refresh
                        };
                        Job { did, kind }
                    })
                    .map_err(Error::from),
            ),
            _ => None,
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
    let (&version, row) = bytes
        .split_first()
        .ok_or(postcard::Error::DeserializeUnexpectedEnd)?;
    if version == T::VERSION {
        return Ok(postcard::from_bytes(row)?);
    }
    T::from_version(version, row).ok_or(Error::UnsupportedVersion {
        kind: type_name::<T>(),
        version,
    })?
}

fn add_fields<T: Stored>(row: &[u8], count: usize) -> Result<T, Error> {
    let padded = [row, &vec![0; count]].concat();
    Ok(postcard::from_bytes(&padded)?)
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;

    use super::*;
    use types::{AppviewVerification, Handle, Profile, Status};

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

    impl Stored for Before {}

    impl Stored for After {
        const VERSION: u8 = 2;

        fn from_version(version: u8, row: &[u8]) -> Option<Result<After, Error>> {
            match version {
                1 => Some(add_fields(row, 2)),
                _ => None,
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
        let old = (
            &handle,
            Profile::default(),
            true,
            None::<AppviewVerification>,
        );
        let row = [vec![1], postcard::to_stdvec(&old).unwrap()].concat();

        let account = Account {
            handle,
            ..Account::default()
        };
        assert_eq!(decode::<Account>(&row).unwrap(), account);
    }

    fn old_job(facts: Facts) -> Vec<u8> {
        let did = Did::try_from("did:plc:alice".to_owned()).unwrap();
        [vec![1], postcard::to_stdvec(&(did, facts)).unwrap()].concat()
    }

    #[test]
    fn old_job_with_profile_becomes_profile_update() {
        let profile = Profile {
            display_name: Some("Alice".to_owned()),
            ..Profile::default()
        };
        let row = old_job(Facts {
            profile: Some(profile.clone()),
            ..Facts::default()
        });

        let job = decode::<Job>(&row).unwrap();
        assert_eq!(job.kind, JobKind::ProfileUpdate(profile));
    }

    #[test]
    fn old_job_with_status_becomes_account_update() {
        let row = old_job(Facts {
            status: Some(Status::Inactive),
            ..Facts::default()
        });

        let job = decode::<Job>(&row).unwrap();
        assert_eq!(job.kind, JobKind::AccountUpdate(Status::Inactive));
    }
}
