use crate::{REPLICATION_LOG_POSITION, codec, replication};
use types::{
    Account, Change, ChangeKind, Did, EnrichmentRow, Facts, Input, LabelRecord, ProfileChange,
    Status, VerificationChange,
};

use crate::{Error, Store};

impl Store {
    pub fn write(&self, input: Input) -> Result<(), Error> {
        let mut batch = self.database.batch();
        let (position, change) = match input {
            Input::Primary(change) => {
                let next_sequence = self.write_log(&mut batch, &change)?;
                (next_sequence, change)
            }
            Input::Replica(position, change) => (position, change),
        };
        let value = codec::encode(&position)?;
        batch.insert(&self.meta, REPLICATION_LOG_POSITION, value);

        self.write_change(&mut batch, change)?;
        batch.commit()?;
        self.replication_log_position.send_replace(position);
        Ok(())
    }

    fn write_change(
        &self,
        batch: &mut fjall::OwnedWriteBatch,
        change: Change,
    ) -> Result<(), Error> {
        match change.kind {
            ChangeKind::Facts { facts, fetched_at } => {
                self.write_facts(batch, &change.did, *facts, fetched_at)
            }
            ChangeKind::Labels(labels) => self.write_labels(batch, &change.did, &labels),
        }
    }

    fn write_facts(
        &self,
        batch: &mut fjall::OwnedWriteBatch,
        did: &Did,
        facts: Facts,
        fetched_at: i64,
    ) -> Result<(), Error> {
        if facts.status == Some(Status::Deleted) {
            return self.blank_account(batch, did);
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

            let row = EnrichmentRow {
                enrichment: enrichment.clone(),
                fetched_at,
            };
            let value = codec::encode(&row)?;
            batch.insert(&self.enrichment, did.to_string(), value);
        }
        if stored.as_ref() != Some(&account) {
            let value = codec::encode(&account)?;
            batch.insert(&self.accounts, did.to_string(), value);
        }
        Ok(())
    }

    fn write_labels(
        &self,
        batch: &mut fjall::OwnedWriteBatch,
        did: &Did,
        records: &[LabelRecord],
    ) -> Result<(), Error> {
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
            batch.insert(&self.labels, did.to_string(), value);
        }
        Ok(())
    }

    fn write_log(&self, batch: &mut fjall::OwnedWriteBatch, change: &Change) -> Result<u64, Error> {
        let encoded = codec::encode(change)?;
        let next_sequence = *self.replication_log_position.borrow() + 1;
        let key = replication::key(next_sequence);

        batch.insert(&self.replication_log, key, encoded);
        Ok(next_sequence)
    }

    fn blank_account(&self, batch: &mut fjall::OwnedWriteBatch, did: &Did) -> Result<(), Error> {
        let blank = Account {
            active: false,
            ..Account::default()
        };
        batch.insert(&self.accounts, did.to_string(), codec::encode(&blank)?);
        batch.remove(&self.enrichment, did.to_string());
        Ok(())
    }

    pub fn replication_log_position(&self) -> u64 {
        *self.replication_log_position.borrow()
    }
}

#[cfg(test)]
mod tests {
    use types::{Account, Change, Did, Enrichment, Handle, JobKey, Label, LabelRecord, MiniDoc};

    use super::*;

    fn open() -> (tempfile::TempDir, Store) {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        (dir, store)
    }

    fn did_str(name: &str) -> String {
        format!("did:plc:{name:a<24}")
    }

    fn did(name: &str) -> Did {
        Did::try_from(did_str(name)).unwrap()
    }

    fn mini_doc(handle: Option<Handle>) -> Facts {
        let signing_key = "zQ3shpq1g134o7HGDb86CtQFxnHqzx5pZWknrVX2Waum3fF6j"
            .parse()
            .unwrap();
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
            uri: did_str("alice"),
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

    fn labels_change(did: Did, label_records: Vec<LabelRecord>) -> Change {
        Change {
            did,
            key: JobKey([0; 9]),
            kind: ChangeKind::Labels(label_records),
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
        let input = Input::Primary(change.clone());

        store.write(input).expect("minidoc can be written");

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
        let log = store
            .replication_log(replication::key(1u64))
            .expect("can read from store")
            .expect("log exists");
        assert_eq!(log, change);
    }

    #[test]
    fn replication_log_writes_are_propagated() {
        let (_dir, store) = open();
        let handle: Option<Handle> = "alice.test".parse().ok();
        let facts = mini_doc(handle.clone());
        let did = did("alice");
        let fetched_at = 10;
        let change = change_for(did.clone(), facts, fetched_at);

        let subscriber = store.replication_log_subscriber();
        let input = Input::Primary(change.clone());
        store.write(input).expect("minidoc can be written");

        assert_eq!(*subscriber.borrow(), 1u64);
    }

    #[test]
    fn deleted_account_stays_blank() {
        let (_dir, store) = open();
        let handle: Option<Handle> = "alice.test".parse().ok();
        let facts = mini_doc(handle.clone());
        let did = did("alice");
        let fetched_at = 10;
        let first_change = Input::Primary(change_for(did.clone(), facts.clone(), fetched_at));
        let profile_removed = Facts {
            status: Some(Status::Deleted),
            ..Facts::default()
        };
        let second_change = Input::Primary(change_for(did.clone(), profile_removed, fetched_at));
        let third_change = Input::Primary(change_for(did.clone(), facts.clone(), fetched_at));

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

        store
            .write(Input::Primary(change))
            .expect("labels can be written");

        assert_eq!(store.labels(&did).expect("labels exist"), vec![label]);
    }

    #[test]
    fn newer_label_record_replaces_older() {
        let (_dir, store) = open();
        let alice = did("alice");
        let spam = issued(label("spam"));

        store
            .write(Input::Primary(labels_change(
                alice.clone(),
                vec![spam.clone()],
            )))
            .unwrap();
        assert_eq!(store.labels(&alice).unwrap(), [label("spam")]);

        store
            .write(Input::Primary(labels_change(
                alice.clone(),
                vec![withdrawn(label("spam")), spam],
            )))
            .unwrap();
        assert!(store.labels(&alice).unwrap().is_empty());
    }

    #[test]
    fn withdrawal_only_applies_to_same_version() {
        let (_dir, store) = open();
        let alice = did("alice");
        let version = |cid: &str| Label {
            cid: cid.parse().ok(),
            ..label("porn")
        };

        store
            .write(Input::Primary(labels_change(
                alice.clone(),
                vec![issued(version("a")), withdrawn(version("b"))],
            )))
            .unwrap();

        assert_eq!(store.labels(&alice).unwrap(), [version("a")]);
    }

    #[test]
    fn blanking_an_account_keeps_an_inactive_row_and_labels_from_labelers() {
        let (_dir, store) = open();
        let alice = did("alice");
        let followed = Facts {
            enrichment: Some(Enrichment {
                followers: 5,
                created_at: None,
            }),
            ..mini_doc("alice.test".parse().ok())
        };
        store
            .write(Input::Primary(change_for(alice.clone(), followed, 10)))
            .unwrap();
        store
            .write(Input::Primary(labels_change(
                alice.clone(),
                vec![issued(label("spam"))],
            )))
            .unwrap();
        let deleted = Facts {
            status: Some(Status::Deleted),
            ..Facts::default()
        };

        store
            .write(Input::Primary(change_for(alice.clone(), deleted, 10)))
            .unwrap();
        let blank = Account {
            active: false,
            ..Account::default()
        };
        assert_eq!(store.account(&alice).unwrap(), Some(blank));
        assert_eq!(store.enrichment(&alice).unwrap(), Enrichment::default());
        assert_eq!(store.labels(&alice).unwrap(), [label("spam")]);
    }

    #[test]
    fn replicated_changes_are_written() {
        let (_dir, store) = open();
        let handle: Option<Handle> = "alice.test".parse().ok();
        let facts = mini_doc(handle.clone());
        let did = did("alice");
        let fetched_at = 10;
        let expected_replica_position = 7;
        let change = Input::Replica(
            expected_replica_position,
            change_for(did.clone(), facts, fetched_at),
        );

        store.write(change.clone()).expect("minidoc can be written");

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
        let log = store
            .replication_log(replication::key(1u64))
            .expect("can read from store");
        assert_eq!(log, None);
        let replication_position = store.replication_log_position();
        assert_eq!(replication_position, expected_replica_position);
    }
}
