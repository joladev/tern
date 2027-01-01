use std::ops::Bound;

use fjall::{Keyspace, PersistMode};
use types::{Account, BackfillProgress, Did, EnrichmentRow, Job, LabelJob, LabelRecord};

use crate::codec::{self, Upgrade};
use crate::queue::{self, BACKFILL_POSITION, STALE_POSITION};
use crate::{ENRICHMENT, Error, LABELS, Store};

const FORMAT: u32 = 7;
const FORMAT_KEY: &str = "format";
const UPGRADED: &str = "upgrade:";
const POSITIONS: &str = "position:";
const FIRST_VERSION: u8 = 1;
const ROWS_PER_BATCH: usize = 10_000;

impl Store {
    pub(crate) fn migrate(&self) -> Result<(), Error> {
        match self.format()? {
            FORMAT => Ok(()),
            0 if self.accounts.is_empty()? => self.set_format(),
            6 => self.add_versions(),
            format => Err(Error::UnsupportedFormat(format)),
        }
    }

    fn add_versions(&self) -> Result<(), Error> {
        self.add_versions_to(&self.accounts, "accounts", |_, row| {
            versioned::<Account>(row)
        })?;
        self.add_versions_to(&self.enrichment, ENRICHMENT, |_, row| {
            versioned::<EnrichmentRow>(row)
        })?;
        self.add_versions_to(&self.labels, LABELS, |_, row| {
            versioned::<Vec<LabelRecord>>(row)
        })?;
        self.add_versions_to(&self.queue, "queue", versioned_job)?;

        let mut batch = self.database.batch();
        for entry in self.meta.prefix(POSITIONS) {
            let (key, row) = entry.into_inner()?;
            let position = versioned_position(&key, &row)?;
            batch.insert(&self.meta, key, position);
        }
        for entry in self.meta.prefix(UPGRADED) {
            batch.remove(&self.meta, entry.key()?);
        }
        batch.insert(&self.meta, FORMAT_KEY, postcard::to_stdvec(&FORMAT)?);
        batch.commit()?;
        Ok(self.database.persist(PersistMode::SyncData)?)
    }

    fn add_versions_to(
        &self,
        keyspace: &Keyspace,
        name: &str,
        versioned: impl Fn(&[u8], &[u8]) -> Result<Vec<u8>, Error>,
    ) -> Result<(), Error> {
        let marker = format!("{UPGRADED}{name}");
        loop {
            let upgraded = self.meta.get(&marker)?;
            let start = match &upgraded {
                Some(last) => Bound::Excluded(&last[..]),
                None => Bound::Unbounded,
            };
            let mut batch = self.database.batch();
            let mut last = None;
            let rows = keyspace.range::<&[u8], _>((start, Bound::Unbounded));
            for entry in rows.take(ROWS_PER_BATCH) {
                let (key, row) = entry.into_inner()?;
                batch.insert(keyspace, key.clone(), versioned(&key, &row)?);
                last = Some(key);
            }
            let Some(last) = last else {
                return Ok(());
            };
            batch.insert(&self.meta, &marker, last);
            batch.commit()?;
        }
    }

    fn format(&self) -> Result<u32, Error> {
        let Some(bytes) = self.meta.get(FORMAT_KEY)? else {
            return Ok(0);
        };
        Ok(postcard::from_bytes(&bytes)?)
    }

    fn set_format(&self) -> Result<(), Error> {
        Ok(self
            .meta
            .insert(FORMAT_KEY, postcard::to_stdvec(&FORMAT)?)?)
    }
}

fn versioned<T: Upgrade>(row: &[u8]) -> Result<Vec<u8>, Error> {
    let versioned = [&[FIRST_VERSION], row].concat();
    codec::decode::<T>(&versioned)?;
    Ok(versioned)
}

fn versioned_job(key: &[u8], row: &[u8]) -> Result<Vec<u8>, Error> {
    if queue::in_feed_lane(key)? {
        versioned::<LabelJob>(row)
    } else {
        versioned::<Job>(row)
    }
}

fn versioned_position(key: &[u8], row: &[u8]) -> Result<Vec<u8>, Error> {
    if key == BACKFILL_POSITION.as_bytes() {
        versioned::<BackfillProgress>(row)
    } else if key == STALE_POSITION.as_bytes() {
        versioned::<Option<Did>>(row)
    } else {
        versioned::<u64>(row)
    }
}

#[cfg(test)]
mod tests {
    use types::{
        AppviewVerification, DidV1, Enrichment, FactsV1, Handle, JobKind, LabelJobV1, Profile,
    };

    use super::*;

    fn did_str(name: &str) -> String {
        format!("did:plc:{name:a<24}")
    }

    fn did(name: &str) -> Did {
        Did::try_from(did_str(name)).unwrap()
    }

    fn account(handle: &str) -> Account {
        Account {
            handle: handle.parse().ok(),
            ..Account::default()
        }
    }
    fn old_account(handle: &str) -> Vec<u8> {
        let handle: Option<Handle> = handle.parse().ok();
        let account = (
            handle,
            Profile::default(),
            true,
            None::<AppviewVerification>,
        );
        unversioned(&account)
    }

    fn unversioned<T: serde::Serialize>(value: &T) -> Vec<u8> {
        postcard::to_stdvec(value).unwrap()
    }

    fn format_6(dir: &tempfile::TempDir) -> Store {
        let store = Store::open(dir.path()).unwrap();
        store.meta.insert(FORMAT_KEY, unversioned(&6_u32)).unwrap();
        store
    }

    #[test]
    fn a_format_6_store_gets_a_version_on_every_row() {
        let dir = tempfile::tempdir().unwrap();
        let store = format_6(&dir);
        let alice = did("alice");
        let old_alice: DidV1 = did_str("alice").parse().unwrap();
        let enrichment = EnrichmentRow {
            enrichment: Enrichment {
                followers: 5,
                created_at: None,
            },
            fetched_at: 10,
        };
        let job = Job {
            did: alice.clone(),
            kind: JobKind::Refresh,
        };
        let label_job = LabelJob {
            did: alice.clone(),
            records: Vec::new(),
        };
        let old_label_job = LabelJobV1 {
            did: old_alice.clone(),
            records: Vec::new(),
        };
        let rows = [
            (&store.accounts, did_str("alice"), old_account("alice.test")),
            (
                &store.enrichment,
                did_str("alice"),
                unversioned(&enrichment),
            ),
            (
                &store.labels,
                did_str("alice"),
                unversioned(&Vec::<LabelRecord>::new()),
            ),
            (
                &store.meta,
                "position:jetstream".to_owned(),
                unversioned(&7_u64),
            ),
            (
                &store.meta,
                STALE_POSITION.to_owned(),
                unversioned(&Some(&old_alice)),
            ),
        ];
        for (keyspace, key, row) in rows {
            keyspace.insert(key, row).unwrap();
        }
        let old_job = unversioned(&(&old_alice, FactsV1::default()));
        store.queue.insert([0; 9], old_job).unwrap();
        let feed_key = [2, 0, 0, 0, 0, 0, 0, 0, 1];
        store
            .queue
            .insert(feed_key, unversioned(&old_label_job))
            .unwrap();
        store.persist().unwrap();
        drop(store);

        let store = Store::open(dir.path()).unwrap();

        assert_eq!(store.format().unwrap(), FORMAT);
        assert_eq!(store.account(&alice).unwrap(), Some(account("alice.test")));
        assert_eq!(store.enrichment(&alice).unwrap().followers, 5);
        assert!(store.labels(&alice).unwrap().is_empty());
        assert_eq!(store.next_jobs(1).unwrap()[0].job, job);
        assert_eq!(store.next_feed_jobs(1).unwrap()[0].job, label_job);
        assert_eq!(store.jetstream_position().unwrap(), Some(7));
        assert_eq!(store.stale_position().unwrap(), Some(alice));
    }

    #[test]
    fn an_upgrade_that_was_cut_short_continues_after_the_last_upgraded_row() {
        let dir = tempfile::tempdir().unwrap();
        let store = format_6(&dir);
        let upgraded = codec::encode(&account("alice.test")).unwrap();
        store.accounts.insert(did_str("alice"), upgraded).unwrap();
        store
            .meta
            .insert("upgrade:accounts", did_str("alice"))
            .unwrap();
        let old_bob = old_account("bob.test");
        store.accounts.insert(did_str("bob"), old_bob).unwrap();
        store.persist().unwrap();
        drop(store);

        let store = Store::open(dir.path()).unwrap();

        let alice = store.account(&did("alice")).unwrap();
        assert_eq!(alice, Some(account("alice.test")));
        let bob = store.account(&did("bob")).unwrap();
        assert_eq!(bob, Some(account("bob.test")));
        assert!(store.meta.get("upgrade:accounts").unwrap().is_none());
    }
}
