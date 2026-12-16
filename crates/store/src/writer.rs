use crate::codec;
use types::{
    Change, ChangeKind, Did, Facts, LabelRecord, ProfileChange, Status, VerificationChange,
};

use crate::{Error, Store};

impl Store {
    pub fn write(&self, change: Change) -> Result<(), Error> {
        match change.kind {
            ChangeKind::Facts { facts, fetched_at } => {
                self.write_facts(&change.did, *facts, fetched_at)
            }
            ChangeKind::Labels(labels) => self.write_labels(&change.did, &labels),
        }
    }

    fn write_facts(&self, did: &Did, facts: Facts, fetched_at: i64) -> Result<(), Error> {
        if facts.status == Some(Status::Deleted) {
            return self.blank_account(did);
        }
        let stored = self.account(did)?;
        let mut account = stored.clone().unwrap_or_default();
        if let Some(status) = facts.status {
            account.active = status == Status::Active;
        }
        // Live jobs run before background jobs, so if an account is deleted
        // just after it's scheduled for a weekly refresh, we would refresh
        // a deleted/inactive account. The Bluesky AppView is also cached
        // and can be behind, so it might return conflicting information.
        // This check protects us from accidentally reviving inactive accounts.
        if account.active {
            if let Some(doc) = facts.mini_doc {
                account.handle = doc.handle;
                account.pds_url = Some(doc.pds);
                account.signing_key = Some(doc.signing_key)
            }
            match facts.profile {
                Some(ProfileChange::Found(profile)) => {
                    account.profile = Some(profile);
                }
                Some(ProfileChange::Removed) => {
                    account.profile = None;
                }
                None => {}
            }
            match facts.verification {
                Some(VerificationChange::Found(verification)) => {
                    account.verification = Some(verification);
                }
                Some(VerificationChange::Removed) => {
                    account.verification = None;
                }
                None => {}
            }
            let enrichment = match facts.enrichment {
                Some(enrichment) => enrichment,
                None => self.enrichment(did)?,
            };
            self.put_enrichment(did, &enrichment, fetched_at)?;
        }
        if stored.as_ref() != Some(&account) {
            self.put_account(did, &account)?;
        }
        Ok(())
    }

    pub(crate) fn write_labels(&self, did: &Did, records: &[LabelRecord]) -> Result<(), Error> {
        let stored = self.label_records(did)?;
        let mut kept = stored.clone();
        for record in records {
            let same = kept
                .iter_mut()
                .find(|kept| kept.label.is_same_label(&record.label));
            match same {
                Some(kept) if record.label.cts.timestamp() > kept.label.cts.timestamp() => {
                    *kept = record.clone();
                }
                Some(_) => {}
                None => kept.push(record.clone()),
            }
        }
        if kept != stored {
            let value = codec::encode(&kept)?;
            self.labels.insert(did.as_str(), value)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use types::{Account, Change, Did, Handle, JobKey, Label, LabelRecord, MiniDoc, SigningKey};

    use super::*;

    fn open() -> (tempfile::TempDir, Store) {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        (dir, store)
    }

    fn did(name: &str) -> Did {
        Did::try_from(format!("did:plc:{name}")).unwrap()
    }

    fn mini_doc(handle: Option<Handle>) -> Facts {
        let signing_key = SigningKey("some_string".to_owned());
        let pds = "https://pds.cove.town".parse().unwrap();
        let doc = MiniDoc {
            handle,
            signing_key,
            pds,
        };
        Facts {
            mini_doc: Some(doc),
            ..Facts::default()
        }
    }

    fn change_for(did: Did, facts: Facts, fetched_at: i64) -> Change {
        Change {
            did,
            key: JobKey([0; 9]),
            kind: ChangeKind::Facts {
                facts: Box::new(facts),
                fetched_at,
            },
        }
    }

    fn label(val: &str) -> Label {
        Label {
            src: did("labeler"),
            uri: "did:plc:alice".to_owned(),
            cid: None,
            val: val.to_owned(),
            cts: "2026-01-01T00:00:00Z".parse().unwrap(),
            exp: None,
        }
    }

    fn issued(label: Label) -> LabelRecord {
        LabelRecord {
            label,
            withdrawn: false,
        }
    }

    fn withdrawn(label: Label) -> LabelRecord {
        let cts = "2026-02-01T00:00:00Z".parse().unwrap();
        LabelRecord {
            label: Label { cts, ..label },
            withdrawn: true,
        }
    }

    #[test]
    fn facts_stored_with_time() {
        let (_dir, store) = open();
        let handle: Option<Handle> = "alice.test".parse().ok();
        let facts = mini_doc(handle.clone());
        let did = did("alice");
        let fetched_at = 10;
        let change = change_for(did.clone(), facts, fetched_at);

        store.write(change).expect("minidoc can be written");

        let account = store
            .account(&did)
            .expect("can read from store")
            .expect("account exists");
        assert_eq!(&account.handle, &handle);
        let enrichment_row = store
            .enrichment_row(&did)
            .expect("can read from store")
            .expect("row exists");
        assert_eq!(enrichment_row.fetched_at, fetched_at);
    }

    #[test]
    fn deleted_account_stays_blank() {
        let (_dir, store) = open();
        let handle: Option<Handle> = "alice.test".parse().ok();
        let facts = mini_doc(handle.clone());
        let did = did("alice");
        let fetched_at = 10;
        let first_change = change_for(did.clone(), facts.clone(), fetched_at);
        let profile_removed = Facts {
            status: Some(Status::Deleted),
            ..Facts::default()
        };
        let second_change = change_for(did.clone(), profile_removed, fetched_at);
        let third_change = change_for(did.clone(), facts.clone(), fetched_at);

        store
            .write(first_change)
            .expect("first change can be written");
        store
            .write(second_change)
            .expect("second change can be written");
        store
            .write(third_change)
            .expect("third change can be written");

        let blank = Account {
            active: false,
            ..Account::default()
        };
        assert_eq!(store.account(&did).unwrap(), Some(blank));
    }

    #[test]
    fn labels_stored() {
        let (_dir, store) = open();
        let did = did("alice");
        let label = label("spam");
        let label_record = issued(label.clone());
        let change = Change {
            kind: ChangeKind::Labels(vec![label_record]),
            key: JobKey([0; 9]),
            did: did.clone(),
        };

        store.write(change).expect("labels can be written");

        assert_eq!(store.labels(&did).expect("labels exist"), vec![label]);
    }

    #[test]
    fn newer_label_record_replaces_older() {
        let (_dir, store) = open();
        let alice = did("alice");
        let spam = issued(label("spam"));

        store
            .write_labels(&alice, std::slice::from_ref(&spam))
            .unwrap();
        assert_eq!(store.labels(&alice).unwrap(), [label("spam")]);

        store
            .write_labels(&alice, &[withdrawn(label("spam")), spam])
            .unwrap();
        assert!(store.labels(&alice).unwrap().is_empty());
    }

    #[test]
    fn withdrawal_only_applies_to_same_version() {
        let (_dir, store) = open();
        let alice = did("alice");
        let version = |cid: &str| Label {
            cid: Some(cid.to_owned()),
            ..label("porn")
        };

        store
            .write_labels(&alice, &[issued(version("a")), withdrawn(version("b"))])
            .unwrap();

        assert_eq!(store.labels(&alice).unwrap(), [version("a")]);
    }
}
