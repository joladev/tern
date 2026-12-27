pub mod codec;
mod migration;
mod queue;
mod replication;
pub mod snapshots;
mod writer;

use std::iter::Peekable;
use std::ops::Bound;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use fjall::config::{BlockSizePolicy, CompressionPolicy, FilterPolicy};
use fjall::{Database, Keyspace, KeyspaceCreateOptions, KvPair, PersistMode, Slice};
use serde::{Deserialize, Serialize};
use tokio::sync::watch::Sender;
use types::{Account, Change, Did, Enrichment, Label, LabelRecord};

use queue::QueueState;
pub use queue::{Lane, Position, Queued};

const ENRICHMENT: &str = "counts";
const LABELS: &str = "labels";
const GIB: u64 = 1024 * 1024 * 1024;
const LOG_LIMIT_BYTES: u64 = 24 * GIB;
const LOG_AGE_SECONDS: Option<u64> = Some(Duration::from_hours(7 * 24).as_secs());
const LOG_BLOCK_BYTES: u32 = 64 * 1024;
pub(crate) const REPLICATION_LOG_POSITION: &str = "position:log";

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("database operation failed")]
    Database(#[from] fjall::Error),
    #[error("failed to encode or decode a stored value")]
    Codec(#[from] postcard::Error),
    #[error("found a malformed DID in the store")]
    BadDid(#[source] types::ParseError),
    #[error("found a malformed key in the queue")]
    BadQueueKey,
    #[error("found a malformed key in the log")]
    BadLogKey,
    #[error("the store has format {0}, which this build does not support")]
    UnsupportedFormat(u32),
    #[error("found a stored `{kind}` with version {version}, which this build does not support")]
    UnsupportedVersion { kind: &'static str, version: u8 },
    #[error("failed to write a snapshot file")]
    Snapshot(#[source] std::io::Error),
}

pub struct StoredAccount {
    pub did: Did,
    pub account: Account,
    pub enrichment: Enrichment,
    pub labels: Vec<Label>,
}

pub struct Scan {
    pub stale: Vec<Did>,
    pub last: Option<Did>,
}

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
pub struct BackfillProgress {
    pub cursor: Option<String>,
    pub finished: bool,
}

#[derive(Deserialize, Serialize)]
pub struct EnrichmentRow {
    pub enrichment: Enrichment,
    pub fetched_at: i64,
}

pub struct Store {
    database: Database,
    accounts: Keyspace,
    enrichment: Keyspace,
    labels: Keyspace,
    meta: Keyspace,
    queue: Keyspace,
    queue_state: QueueState,
    replication_log: Keyspace,
    replication_log_position: Sender<u64>,
}

impl Store {
    pub fn open(path: &Path) -> Result<Store, Error> {
        let database = Database::builder(path).open()?;
        let accounts = database.keyspace("accounts", KeyspaceCreateOptions::default)?;
        let enrichment = database.keyspace(ENRICHMENT, KeyspaceCreateOptions::default)?;
        let labels = database.keyspace(LABELS, KeyspaceCreateOptions::default)?;
        let meta = database.keyspace("meta", KeyspaceCreateOptions::default)?;
        let queue = database.keyspace("queue", KeyspaceCreateOptions::default)?;
        let queue_state = QueueState::load(&queue)?;
        let replication_log = database.keyspace("replication_log", || {
            KeyspaceCreateOptions::default()
                .compaction_strategy(Arc::new(fjall::compaction::Fifo::new(
                    LOG_LIMIT_BYTES,
                    LOG_AGE_SECONDS,
                )))
                .data_block_compression_policy(CompressionPolicy::all(fjall::CompressionType::Lz4))
                .data_block_size_policy(BlockSizePolicy::all(LOG_BLOCK_BYTES))
                .filter_policy(FilterPolicy::disabled())
        })?;
        let replication_log_position = Sender::new(replication_log_position(&meta)?.unwrap_or(0));
        let store = Store {
            database,
            accounts,
            enrichment,
            labels,
            meta,
            queue,
            queue_state,
            replication_log,
            replication_log_position,
        };
        store.migrate()?;
        Ok(store)
    }

    pub fn disk_space(&self) -> Vec<(&'static str, u64)> {
        vec![
            ("accounts", self.accounts.disk_space()),
            ("enrichment", self.enrichment.disk_space()),
            ("labels", self.labels.disk_space()),
            ("meta", self.meta.disk_space()),
            ("queue", self.queue.disk_space()),
            ("replication_log", self.replication_log.disk_space()),
        ]
    }

    pub fn account(&self, did: &Did) -> Result<Option<Account>, Error> {
        let Some(bytes) = self.accounts.get(did.as_str())? else {
            return Ok(None);
        };
        Ok(Some(codec::decode(&bytes)?))
    }

    pub fn enrichment(&self, did: &Did) -> Result<Enrichment, Error> {
        let row = self.enrichment_row(did)?;
        Ok(row.map(|row| row.enrichment).unwrap_or_default())
    }

    pub fn labels(&self, did: &Did) -> Result<Vec<Label>, Error> {
        Ok(live(self.label_records(did)?))
    }

    fn label_records(&self, did: &Did) -> Result<Vec<LabelRecord>, Error> {
        let Some(bytes) = self.labels.get(did.as_str())? else {
            return Ok(Vec::new());
        };
        codec::decode(&bytes)
    }

    pub fn accounts_after(
        &self,
        after: Option<&Did>,
        limit: usize,
    ) -> Result<Vec<StoredAccount>, Error> {
        let rows = self.rows_after(after, limit)?;
        let mut labels = self
            .labels
            .range::<&str, _>(following(after))
            .map(|entry| entry.into_inner())
            .peekable();
        rows.into_iter()
            .map(|(did, account, row)| {
                let labels = value_for(&mut labels, did.as_str().as_bytes())?
                    .map(|bytes| codec::decode(&bytes))
                    .transpose()?
                    .map(live)
                    .unwrap_or_default();
                Ok(StoredAccount {
                    did,
                    account,
                    enrichment: row.map(|row| row.enrichment).unwrap_or_default(),
                    labels,
                })
            })
            .collect()
    }

    pub fn scan_stale(
        &self,
        after: Option<&Did>,
        cutoff: i64,
        limit: usize,
    ) -> Result<Scan, Error> {
        let rows = self.rows_after(after, limit)?;
        let last = rows.last().map(|(did, _, _)| did.clone());
        let stale = rows
            .into_iter()
            .filter(|(_, account, _)| account.active)
            .filter(|(_, _, row)| row.as_ref().is_none_or(|row| row.fetched_at < cutoff))
            .map(|(did, _, _)| did)
            .collect();
        Ok(Scan { stale, last })
    }

    pub fn has_account(&self, did: &Did) -> Result<bool, Error> {
        Ok(self.accounts.contains_key(did.as_str())?)
    }

    pub fn persist(&self) -> Result<(), Error> {
        Ok(self.database.persist(PersistMode::SyncData)?)
    }

    fn rows_after(
        &self,
        after: Option<&Did>,
        limit: usize,
    ) -> Result<Vec<(Did, Account, Option<EnrichmentRow>)>, Error> {
        let mut enrichment = self
            .enrichment
            .range::<&str, _>(following(after))
            .map(|entry| entry.into_inner())
            .peekable();
        let accounts = self.accounts.range::<&str, _>(following(after));
        let mut rows = Vec::with_capacity(limit);
        for entry in accounts.take(limit) {
            let (did, account) = entry.into_inner()?;
            let row = value_for(&mut enrichment, &did)?
                .map(|bytes| codec::decode(&bytes))
                .transpose()?;
            let account = codec::decode(&account)?;
            rows.push((did_from_bytes(&did)?, account, row));
        }
        Ok(rows)
    }

    pub fn enrichment_row(&self, did: &Did) -> Result<Option<EnrichmentRow>, Error> {
        let Some(bytes) = self.enrichment.get(did.as_str())? else {
            return Ok(None);
        };
        Ok(Some(codec::decode(&bytes)?))
    }

    pub fn replication_log(&self, position: [u8; 8]) -> Result<Option<Change>, Error> {
        let Some(bytes) = self.replication_log.get(position)? else {
            return Ok(None);
        };
        Ok(Some(codec::decode(&bytes)?))
    }
}

fn value_for(
    rows: &mut Peekable<impl Iterator<Item = fjall::Result<KvPair>>>,
    key: &[u8],
) -> Result<Option<Slice>, Error> {
    let before =
        |row: &fjall::Result<KvPair>| row.as_ref().map_or(true, |(row_key, _)| &**row_key < key);
    while let Some(row) = rows.next_if(before) {
        row?;
    }
    let found = rows.next_if(|row| row.as_ref().is_ok_and(|(row_key, _)| &**row_key == key));
    Ok(found.transpose()?.map(|(_, value)| value))
}

fn following(did: Option<&Did>) -> (Bound<&str>, Bound<&str>) {
    let start = did.map_or(Bound::Unbounded, |did| Bound::Excluded(did.as_str()));
    (start, Bound::Unbounded)
}

fn live(records: Vec<LabelRecord>) -> Vec<Label> {
    records
        .into_iter()
        .filter(|record| !record.withdrawn)
        .map(|record| record.label)
        .collect()
}

fn did_from_bytes(bytes: &[u8]) -> Result<Did, Error> {
    let did = String::from_utf8_lossy(bytes).into_owned();
    Did::try_from(did).map_err(Error::BadDid)
}

fn replication_log_position(meta: &Keyspace) -> Result<Option<u64>, Error> {
    let Some(bytes) = meta.get(REPLICATION_LOG_POSITION)? else {
        return Ok(None);
    };
    Ok(Some(codec::decode(&bytes)?))
}

#[cfg(test)]
mod tests {
    use super::*;

    use types::{Change, ChangeKind, Facts, Input, JobKey, Status};

    fn did(name: &str) -> Did {
        Did::try_from(format!("did:plc:{name}")).unwrap()
    }

    fn open() -> (tempfile::TempDir, Store) {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        (dir, store)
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

    fn labels_change(did: Did, label_records: Vec<LabelRecord>) -> Change {
        Change {
            did,
            key: JobKey([0; 9]),
            kind: ChangeKind::Labels(label_records),
        }
    }

    fn facts_change(did: Did, facts: Facts, fetched_at: i64) -> Change {
        Change {
            did,
            key: JobKey([0; 9]),
            kind: ChangeKind::Facts {
                facts: Box::new(facts),
                fetched_at,
            },
        }
    }

    fn add_account(store: &Store, name: &str, fetched_at: i64) {
        let change = facts_change(did(name), Facts::default(), fetched_at);
        store.write(Input::Primary(change)).unwrap();
    }

    #[test]
    fn listed_accounts_include_labels() {
        let (_dir, store) = open();
        for name in ["a", "b", "c"] {
            add_account(&store, name, 10);
        }
        let labelled = labels_change(did("b"), vec![issued(label("spam"))]);
        store.write(Input::Primary(labelled)).unwrap();
        let rows = store.accounts_after(Some(&did("a")), 10).unwrap();

        let found: Vec<_> = rows.into_iter().map(|row| (row.did, row.labels)).collect();
        assert_eq!(found, [(did("b"), vec![label("spam")]), (did("c"), vec![])]);
    }

    #[test]
    fn lists_accounts_with_their_enrichment_in_order_after_a_position() {
        let (_dir, store) = open();
        let enrichment = Enrichment {
            followers: 5,
            created_at: None,
        };
        for name in ["c", "a", "b"] {
            add_account(&store, name, 10);
        }
        let followed = Facts {
            enrichment: Some(enrichment.clone()),
            ..Facts::default()
        };
        store
            .write(Input::Primary(facts_change(did("a"), followed, 10)))
            .unwrap();

        let dids =
            |rows: Vec<StoredAccount>| rows.into_iter().map(|row| row.did).collect::<Vec<_>>();
        let first = store.accounts_after(None, 2).unwrap();
        assert_eq!(first[0].enrichment, enrichment);
        assert_eq!(dids(first), [did("a"), did("b")]);
        let rest = store.accounts_after(Some(&did("b")), 10).unwrap();
        assert_eq!(dids(rest), [did("c")]);
    }

    #[test]
    fn labels_without_an_account_are_skipped() {
        let (_dir, store) = open();
        for name in ["a", "c"] {
            add_account(&store, name, 10);
        }
        for (name, val) in [("a", "one"), ("b", "two"), ("c", "three")] {
            let change = labels_change(did(name), vec![issued(label(val))]);
            store.write(Input::Primary(change)).unwrap();
        }

        let rows = store.accounts_after(None, 10).unwrap();

        let found: Vec<_> = rows.into_iter().map(|row| (row.did, row.labels)).collect();
        let expected = [
            (did("a"), vec![label("one")]),
            (did("c"), vec![label("three")]),
        ];
        assert_eq!(found, expected);
    }

    #[test]
    fn a_scan_finds_accounts_fetched_before_the_cutoff() {
        let (_dir, store) = open();
        for (name, fetched_at) in [("a", 10), ("b", 50), ("c", 10), ("d", 10)] {
            add_account(&store, name, fetched_at);
        }

        let first = store.scan_stale(None, 20, 3).unwrap();
        assert_eq!(first.stale, [did("a"), did("c")]);
        assert_eq!(first.last, Some(did("c")));

        let rest = store.scan_stale(first.last.as_ref(), 20, 3).unwrap();
        assert_eq!(rest.stale, [did("d")]);
        let end = store.scan_stale(rest.last.as_ref(), 20, 3).unwrap();
        assert_eq!(end.last, None);
    }

    #[test]
    fn a_scan_skips_inactive_accounts() {
        let (_dir, store) = open();
        let inactive = Facts {
            status: Some(Status::Inactive),
            ..Facts::default()
        };
        store
            .write(Input::Primary(facts_change(did("a"), inactive, 10)))
            .unwrap();

        let scan = store.scan_stale(None, 20, 3).unwrap();

        assert!(scan.stale.is_empty());
        assert_eq!(scan.last, Some(did("a")));
    }

    #[test]
    fn replication_log_position_persists_across_restarts() {
        let (dir, store) = open();
        let inactive = Facts {
            status: Some(Status::Inactive),
            ..Facts::default()
        };
        store
            .write(Input::Primary(facts_change(did("a"), inactive, 10)))
            .unwrap();
        let first_write = replication_log_position(&store.meta).unwrap().unwrap();
        drop(store);
        let store = Store::open(dir.path()).unwrap();
        let reopen = replication_log_position(&store.meta).unwrap().unwrap();
        let inactive = Facts {
            status: Some(Status::Inactive),
            ..Facts::default()
        };
        store
            .write(Input::Primary(facts_change(did("a"), inactive, 10)))
            .unwrap();
        let second_write = replication_log_position(&store.meta).unwrap().unwrap();

        assert_eq!(first_write, 1);
        assert_eq!(reopen, 1);
        assert_eq!(second_write, 2);
    }
}
