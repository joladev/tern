use std::any::type_name;

use serde::Serialize;
use serde::de::DeserializeOwned;
use types::{Account, Did, Job, LabelJob, LabelRecord};

use crate::{BackfillProgress, EnrichmentRow, Error};

pub(crate) trait Stored: Serialize + DeserializeOwned {
    const VERSION: u8 = 1;

    /// To handle additive changes each version change is associated
    /// with the count of new fields added, so they can be automatically
    /// padded when reading olds rows.
    fn number_of_fields_added_since(_version: u8) -> Option<usize> {
        None
    }
}

impl Stored for Account {
    const VERSION: u8 = 2;

    fn number_of_fields_added_since(version: u8) -> Option<usize> {
        match version {
            1 => Some(2),
            _ => None,
        }
    }
}
impl Stored for EnrichmentRow {}
impl Stored for Vec<LabelRecord> {}
impl Stored for Job {}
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
    let missing = T::number_of_fields_added_since(version).ok_or(Error::UnsupportedVersion {
        kind: type_name::<T>(),
        version,
    })?;
    let padded = [row, &vec![0; missing]].concat();
    Ok(postcard::from_bytes(&padded)?)
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;

    use super::*;
    use types::{AppviewVerification, Handle, Profile};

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

        fn number_of_fields_added_since(version: u8) -> Option<usize> {
            match version {
                1 => Some(2),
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
}
