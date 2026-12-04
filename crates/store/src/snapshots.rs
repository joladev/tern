use std::fs;
use std::path::PathBuf;

use types::{
    Account, AppviewVerification, Datetime, Did, Enrichment, Handle, Job, JobKind, Label, LabelJob,
    LabelRecord, PdsUrl, Profile, SelfLabels, SigningKey, Verification, VerificationState,
};

use crate::codec::{self, Stored};
use crate::{BackfillProgress, EnrichmentRow, Error};

const DIRECTORY: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/snapshots");
const TIME: &str = "2024-01-01T00:00:00Z";

pub(crate) trait Snapshotted {
    const NAME: &'static str;

    fn sample() -> Self;
}

macro_rules! snapshotted {
    ($($type:ty => $name:literal, $sample:expr;)*) => {
        $(impl Snapshotted for $type {
            const NAME: &'static str = $name;

            fn sample() -> $type {
                $sample
            }
        })*

        fn snapshots() -> Result<Vec<Snapshot>, Error> {
            Ok(vec![$(Snapshot::new::<$type>()?),*])
        }
    };
}

snapshotted! {
    Account => "account", account();
     Vec<LabelRecord> => "label_records", records();
     EnrichmentRow => "enrichment", enrichment();
     Job => "job", job();
     LabelJob => "label_job", label_job();
     BackfillProgress => "backfill_progress", backfill_progress();
     Option<Did> => "stale_position", Some(did("did:plc:alice"));
     u64 => "cursor", 300;
}

struct Snapshot {
    name: &'static str,
    version: u8,
    bytes: Vec<u8>,
    #[cfg(test)]
    decodes: fn(&[u8]) -> bool,
}

impl Snapshot {
    fn new<T: Stored>() -> Result<Snapshot, Error> {
        Ok(Snapshot {
            name: T::NAME,
            version: T::VERSION,
            bytes: codec::encode(&T::sample())?,
            #[cfg(test)]
            decodes: |bytes| {
                let Ok(row) = codec::decode::<T>(bytes) else {
                    return false;
                };
                let converted = codec::encode(&row).ok();
                let expected = codec::encode(&T::sample()).ok();
                converted == expected
            },
        })
    }

    fn path(&self, version: u8) -> PathBuf {
        PathBuf::from(DIRECTORY).join(format!("{}_v{version}", self.name))
    }
}

pub fn write_missing() -> Result<Vec<PathBuf>, Error> {
    fs::create_dir_all(DIRECTORY).map_err(Error::Snapshot)?;
    let mut created = Vec::new();
    for snapshot in snapshots()? {
        let path = snapshot.path(snapshot.version);
        if !path.exists() {
            fs::write(&path, &snapshot.bytes).map_err(Error::Snapshot)?;
            created.push(path);
        }
    }
    Ok(created)
}

fn time() -> Datetime {
    Datetime::try_from(TIME.to_owned()).expect("the sample time is valid")
}

fn did(text: &str) -> Did {
    Did::try_from(text.to_owned()).expect("the sample DID is valid")
}

fn profile() -> Profile {
    let self_labels = SelfLabels {
        values: vec!["porn".to_owned()],
        cid: Some("bafyrei".to_owned()),
        created_at: Some(time()),
    };
    Profile {
        display_name: Some("Alice".to_owned()),
        avatar_cid: Some("bafkrei".to_owned()),
        self_labels: Some(self_labels),
    }
}

fn account() -> Account {
    let handle = Handle::try_from("alice.test".to_owned()).expect("the sample handle is valid");
    let pds_url =
        PdsUrl::try_from("https://pds.test".to_owned()).expect("the sample PDS URL is valid");
    let verification = Verification {
        issuer: did("did:plc:issuer"),
        issuer_display_name: Some("Issuer".to_owned()),
        issuer_handle: Some("issuer.test".to_owned()),
        uri: "at://did:plc:issuer/app.bsky.graph.verification/1".to_owned(),
        is_valid: true,
        created_at: time(),
    };
    let state = VerificationState {
        verifications: vec![verification],
        verified_status: "valid".to_owned(),
        trusted_verifier_status: "none".to_owned(),
    };
    Account {
        handle: Some(handle.clone()),
        profile: Some(profile()),
        active: true,
        verification: Some(AppviewVerification {
            handle: Some(handle),
            display_name: Some("Alice".to_owned()),
            state,
        }),
        pds_url: Some(pds_url),
        signing_key: Some(SigningKey("zKey".to_owned())),
    }
}

fn records() -> Vec<LabelRecord> {
    let label = Label {
        src: did("did:plc:labeler"),
        uri: "did:plc:alice".to_owned(),
        cid: Some("bafyrei".to_owned()),
        val: "spam".to_owned(),
        cts: time(),
        exp: Some(time()),
    };
    vec![LabelRecord {
        label,
        withdrawn: true,
    }]
}

fn enrichment() -> EnrichmentRow {
    EnrichmentRow {
        enrichment: Enrichment {
            followers: 5,
            created_at: Some(time()),
        },
        fetched_at: 10,
    }
}

fn job() -> Job {
    Job {
        did: did("did:plc:alice"),
        kind: JobKind::ProfileUpdate(profile()),
    }
}

fn label_job() -> LabelJob {
    LabelJob {
        did: did("did:plc:alice"),
        records: records(),
    }
}

fn backfill_progress() -> BackfillProgress {
    BackfillProgress {
        cursor: Some("abc".to_owned()),
        finished: true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stored_layouts_match_their_snapshots() {
        for snapshot in snapshots().unwrap() {
            let (name, version) = (snapshot.name, snapshot.version);
            let path = snapshot.path(version);
            let saved = fs::read(&path)
                .unwrap_or_else(|_| panic!("{} is missing, run `just snapshot`", path.display()));
            assert!(
                saved == snapshot.bytes,
                "the layout of `{name}` changed and `VERSION` is still {version}"
            );

            for old in 1..version {
                if let Ok(saved) = fs::read(snapshot.path(old)) {
                    assert!(
                        (snapshot.decodes)(&saved),
                        "a version {old} `{name}` row no longer decodes"
                    );
                }
            }
        }
    }
}
