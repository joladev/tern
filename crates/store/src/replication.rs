use std::ops::Bound;
use tokio::sync::watch::Receiver;

use crate::{Error, Store};

const REPLICATION_LOG_KEY_LEN: usize = 8;

impl Store {
    pub fn after_cursor(&self, cursor: u64, limit: usize) -> Result<Vec<(u64, Vec<u8>)>, Error> {
        let key = key(cursor);
        let range = (Bound::Excluded(key), Bound::Unbounded);
        self.replication_log
            .range(range)
            .take(limit)
            .map(|row| {
                let (key, value) = row.into_inner()?;
                Ok((parse_key(&key)?, value.to_vec()))
            })
            .collect()
    }

    pub fn too_old(&self, cursor: u64) -> Result<bool, Error> {
        match self.replication_log.first_key_value() {
            None => Ok(false),
            Some(row) => {
                let position = parse_key(row.key()?.as_slice())?;
                Ok(cursor + 1 < position)
            }
        }
    }

    pub fn replication_log_subscriber(&self) -> Receiver<u64> {
        self.replication_log_position.subscribe()
    }
}

pub fn key(position: u64) -> [u8; REPLICATION_LOG_KEY_LEN] {
    position.to_be_bytes()
}

pub fn parse_key(key: &[u8]) -> Result<u64, Error> {
    let array: [u8; REPLICATION_LOG_KEY_LEN] = key.try_into().map_err(|_| Error::BadLogKey)?;
    Ok(u64::from_be_bytes(array))
}

#[cfg(test)]
mod tests {
    use super::*;

    use types::{Change, ChangeKind, Did, Facts, JobKey};

    fn open() -> (tempfile::TempDir, Store) {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        (dir, store)
    }

    fn did(name: &str) -> Did {
        Did::try_from(format!("did:plc:{name}")).unwrap()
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
        store.write(change).unwrap();
    }

    #[test]
    fn after_cursor_returns_rows() {
        let (_dir, store) = open();

        add_account(&store, "one", 10);
        add_account(&store, "two", 10);
        add_account(&store, "three", 10);

        let after = store.after_cursor(1, 10).unwrap();
        assert_eq!(after.len(), 2);
        assert_eq!(after[0].0, 2);
        assert_eq!(after[1].0, 3);

        let after = store.after_cursor(0, 1).unwrap();
        assert_eq!(after.len(), 1);
        assert_eq!(after[0].0, 1);

        let after = store.after_cursor(3, 10).unwrap();
        assert_eq!(after.len(), 0);
    }

    #[test]
    fn cursor_is_too_old_when_older_than_oldest_row() {
        let (_dir, store) = open();

        add_account(&store, "one", 10);
        add_account(&store, "two", 10);
        add_account(&store, "three", 10);

        store.replication_log.remove(key(1)).unwrap();
        store.replication_log.remove(key(2)).unwrap();

        assert!(store.too_old(1).unwrap());
        assert!(!store.too_old(2).unwrap());
    }
}
