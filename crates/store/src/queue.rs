use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use fjall::Keyspace;
use types::{BackfillProgress, Did, Job, JobKey, LabelJob};

use crate::codec::{self, Upgrade};
use crate::{Error, Store};

const JETSTREAM_POSITION: &str = "position:jetstream";
pub(crate) const BACKFILL_POSITION: &str = "position:backfill";
pub(crate) const STALE_POSITION: &str = "position:stale";
const LABELER_POSITION: &str = "position:labeler:";
pub(crate) const KEY_LEN: usize = 9;
const FEED_LANE: usize = 2;
const LANES: usize = 3;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Lane {
    Live,
    Background,
}

impl Lane {
    const ALL: [Lane; 2] = [Lane::Live, Lane::Background];

    fn index(self) -> usize {
        match self {
            Lane::Live => 0,
            Lane::Background => 1,
        }
    }
}

pub enum Position {
    Jetstream(u64),
    Backfill(BackfillProgress),
    Stale(Option<Did>),
    Labeler { labeler: Did, seq: u64 },
}

#[derive(Debug, PartialEq)]
pub struct Queued<T = Job> {
    pub key: JobKey,
    pub job: T,
}

#[derive(Default)]
pub(crate) struct QueueState {
    next_sequence: AtomicU64,
    heads: [AtomicU64; LANES],
    depths: [AtomicUsize; LANES],
}

impl QueueState {
    pub(crate) fn load(queue: &Keyspace) -> Result<QueueState, Error> {
        let state = QueueState::default();
        for entry in queue.iter() {
            let key = parse_key(&entry.key()?)?;
            state.depths[lane_of(&key)].fetch_add(1, Ordering::Relaxed);
            state
                .next_sequence
                .fetch_max(sequence(&key) + 1, Ordering::Relaxed);
        }
        Ok(state)
    }
}

impl Store {
    pub fn enqueue(
        &self,
        lane: Lane,
        jobs: &[Job],
        position: Option<Position>,
    ) -> Result<(), Error> {
        self.add(lane.index(), jobs, position)
    }

    pub fn enqueue_feed(&self, jobs: &[LabelJob], position: Option<Position>) -> Result<(), Error> {
        self.add(FEED_LANE, jobs, position)
    }

    fn add<T: Upgrade>(
        &self,
        lane: usize,
        jobs: &[T],
        position: Option<Position>,
    ) -> Result<(), Error> {
        let mut batch = self.database.batch();
        for job in jobs {
            let value = codec::encode(job)?;
            batch.insert(&self.queue, self.next_key(lane), value);
        }
        match position {
            Some(Position::Jetstream(cursor)) => {
                let value = codec::encode(&cursor)?;
                batch.insert(&self.meta, JETSTREAM_POSITION, value);
            }
            Some(Position::Backfill(progress)) => {
                let value = codec::encode(&progress)?;
                batch.insert(&self.meta, BACKFILL_POSITION, value);
            }
            Some(Position::Stale(after)) => {
                let value = codec::encode(&after)?;
                batch.insert(&self.meta, STALE_POSITION, value);
            }
            Some(Position::Labeler { labeler, seq }) => {
                let value = codec::encode(&seq)?;
                batch.insert(&self.meta, labeler_position_key(&labeler), value);
            }
            None => {}
        }
        batch.commit()?;
        self.queue_state.depths[lane].fetch_add(jobs.len(), Ordering::Relaxed);
        Ok(())
    }

    pub fn next_jobs(&self, limit: usize) -> Result<Vec<Queued>, Error> {
        let mut jobs = Vec::with_capacity(limit);
        for lane in Lane::ALL {
            let remaining = limit - jobs.len();
            jobs.extend(self.take(lane.index(), remaining)?);
        }
        Ok(jobs)
    }

    pub fn next_feed_jobs(&self, limit: usize) -> Result<Vec<Queued<LabelJob>>, Error> {
        self.take(FEED_LANE, limit)
    }

    // Reading past tombstones is a classic issue with persisted job queues.
    // To avoid having to scan through the tombstones continuously, we instead find
    // the head of each lane at startup and then keep track of it. The downside to this
    // is that if a job is picked up and never finished, we wouldn't find out until the
    // next restart.
    fn take<T: Upgrade>(&self, lane: usize, limit: usize) -> Result<Vec<Queued<T>>, Error> {
        let head = &self.queue_state.heads[lane];
        let from = key(lane, head.load(Ordering::Relaxed));
        let mut jobs = Vec::new();
        for entry in self.queue.range(from..=key(lane, u64::MAX)).take(limit) {
            let (key, value) = entry.into_inner()?;
            let key = parse_key(&key)?;
            let job = codec::decode(&value)?;
            head.store(sequence(&key) + 1, Ordering::Relaxed);
            jobs.push(Queued { key, job });
        }
        Ok(jobs)
    }

    pub fn finish(&self, job_keys: &[JobKey]) -> Result<(), Error> {
        let mut batch = self.database.batch();
        for job_key in job_keys {
            batch.remove(&self.queue, job_key.0);
        }
        batch.commit()?;
        for job_key in job_keys {
            self.queue_state.depths[lane_of(job_key)].fetch_sub(1, Ordering::Relaxed);
        }
        Ok(())
    }

    pub fn queue_depth(&self, lane: Lane) -> usize {
        self.queue_state.depths[lane.index()].load(Ordering::Relaxed)
    }

    pub fn feed_depth(&self) -> usize {
        self.queue_state.depths[FEED_LANE].load(Ordering::Relaxed)
    }

    pub fn jetstream_position(&self) -> Result<Option<u64>, Error> {
        let Some(bytes) = self.meta.get(JETSTREAM_POSITION)? else {
            return Ok(None);
        };
        Ok(Some(codec::decode(&bytes)?))
    }

    pub fn backfill_position(&self) -> Result<BackfillProgress, Error> {
        let Some(bytes) = self.meta.get(BACKFILL_POSITION)? else {
            return Ok(BackfillProgress::default());
        };
        codec::decode(&bytes)
    }

    pub fn stale_position(&self) -> Result<Option<Did>, Error> {
        let Some(bytes) = self.meta.get(STALE_POSITION)? else {
            return Ok(None);
        };
        codec::decode(&bytes)
    }

    pub fn labeler_position(&self, labeler: &Did) -> Result<Option<u64>, Error> {
        let Some(bytes) = self.meta.get(labeler_position_key(labeler))? else {
            return Ok(None);
        };
        Ok(Some(codec::decode(&bytes)?))
    }

    fn next_key(&self, lane: usize) -> [u8; KEY_LEN] {
        let sequence = self
            .queue_state
            .next_sequence
            .fetch_add(1, Ordering::Relaxed);
        key(lane, sequence)
    }
}

fn labeler_position_key(labeler: &Did) -> String {
    format!("{LABELER_POSITION}{labeler}")
}

fn key(lane: usize, sequence: u64) -> [u8; KEY_LEN] {
    let mut key = [0; KEY_LEN];
    key[0] = lane as u8;
    key[1..].copy_from_slice(&sequence.to_be_bytes());
    key
}

fn parse_key(bytes: &[u8]) -> Result<JobKey, Error> {
    let array: [u8; KEY_LEN] = bytes.try_into().map_err(|_| Error::BadQueueKey)?;
    let key = JobKey(array);
    if lane_of(&key) >= LANES {
        return Err(Error::BadQueueKey);
    }
    Ok(key)
}

fn lane_of(key: &JobKey) -> usize {
    usize::from(key.0[0])
}

pub(crate) fn in_feed_lane(key: &[u8]) -> Result<bool, Error> {
    Ok(lane_of(&parse_key(key)?) == FEED_LANE)
}

fn sequence(key: &JobKey) -> u64 {
    let mut sequence = [0; 8];
    sequence.copy_from_slice(&key.0[1..]);
    u64::from_be_bytes(sequence)
}

#[cfg(test)]
mod tests {
    use types::{Did, JobKind};

    use super::*;

    fn open() -> (tempfile::TempDir, Store) {
        let dir = tempfile::tempdir().unwrap();
        let store = Store::open(dir.path()).unwrap();
        (dir, store)
    }

    fn did_str(name: &str) -> String {
        format!("did:plc:{name:a<24}")
    }

    fn job(name: &str) -> Job {
        Job {
            did: Did::try_from(did_str(name)).unwrap(),
            kind: JobKind::Refresh,
        }
    }

    fn names(jobs: &[Queued]) -> Vec<String> {
        jobs.iter()
            .map(|queued| queued.job.did.to_string())
            .collect()
    }

    #[test]
    fn jobs_come_back_in_the_order_they_were_added() {
        let (_dir, store) = open();

        store
            .enqueue(Lane::Live, &[job("a"), job("b")], None)
            .unwrap();
        store.enqueue(Lane::Live, &[job("c")], None).unwrap();

        let jobs = store.next_jobs(2).unwrap();
        assert_eq!(names(&jobs), [did_str("a"), did_str("b")]);
        assert_eq!(names(&store.next_jobs(2).unwrap()), [did_str("c")]);
    }

    #[test]
    fn live_jobs_come_before_background_jobs() {
        let (_dir, store) = open();

        store
            .enqueue(Lane::Background, &[job("old")], None)
            .unwrap();
        store.enqueue(Lane::Live, &[job("new")], None).unwrap();

        let jobs = store.next_jobs(10).unwrap();
        assert_eq!(names(&jobs), [did_str("new"), did_str("old")]);
    }

    #[test]
    fn the_feed_lane_contains_label_jobs_apart_from_jobs_to_refresh() {
        let (_dir, store) = open();
        let labels = LabelJob {
            did: job("labelled").did,
            records: Vec::new(),
        };

        let labeler = job("labeler").did;
        let position = Position::Labeler {
            labeler: labeler.clone(),
            seq: 7,
        };

        store
            .enqueue_feed(std::slice::from_ref(&labels), Some(position))
            .unwrap();
        store.enqueue(Lane::Live, &[job("new")], None).unwrap();

        assert_eq!(names(&store.next_jobs(10).unwrap()), [did_str("new")]);
        let fed = store.next_feed_jobs(10).unwrap();
        assert_eq!(fed[0].job, labels);
        assert_eq!(store.feed_depth(), 1);
        assert_eq!(store.labeler_position(&labeler).unwrap(), Some(7));
        assert_eq!(store.labeler_position(&job("other").did).unwrap(), None);
    }

    #[test]
    fn a_finished_job_is_gone_after_reopening() {
        let (dir, store) = open();
        store
            .enqueue(Lane::Live, &[job("a"), job("b")], None)
            .unwrap();
        let mut jobs = store.next_jobs(10).unwrap();
        let unfinished = jobs.split_off(1);

        let keys: Vec<JobKey> = jobs.iter().map(|job| job.key).collect();
        store.finish(&keys).unwrap();
        store.persist().unwrap();
        drop(store);
        let store = Store::open(dir.path()).unwrap();

        assert_eq!(store.next_jobs(10).unwrap(), unfinished);
    }

    #[test]
    fn jobs_are_saved_together_with_the_trigger_position() {
        let (dir, store) = open();
        let progress = BackfillProgress {
            cursor: Some("next".to_owned()),
            finished: false,
        };
        let scanned = job("c").did;

        store
            .enqueue(Lane::Live, &[job("a")], Some(Position::Jetstream(7)))
            .unwrap();
        store
            .enqueue(
                Lane::Background,
                &[job("b")],
                Some(Position::Backfill(progress.clone())),
            )
            .unwrap();
        let position = Position::Stale(Some(scanned.clone()));
        store
            .enqueue(Lane::Background, &Vec::new(), Some(position))
            .unwrap();
        store.persist().unwrap();
        drop(store);
        let store = Store::open(dir.path()).unwrap();

        assert_eq!(store.jetstream_position().unwrap(), Some(7));
        assert_eq!(store.stale_position().unwrap(), Some(scanned));
        let jobs = store.next_jobs(10).unwrap();
        assert_eq!(names(&jobs), [did_str("a"), did_str("b")]);
    }

    #[test]
    fn the_depth_counts_unfinished_jobs_in_each_lane() {
        let (dir, store) = open();
        store
            .enqueue(Lane::Live, &[job("a"), job("b")], None)
            .unwrap();
        store.enqueue(Lane::Background, &[job("c")], None).unwrap();
        let jobs = store.next_jobs(1).unwrap();
        let keys: Vec<JobKey> = jobs.iter().map(|job| job.key).collect();
        store.finish(&keys).unwrap();

        assert_eq!(store.queue_depth(Lane::Live), 1);
        assert_eq!(store.queue_depth(Lane::Background), 1);

        store.persist().unwrap();
        drop(store);
        let store = Store::open(dir.path()).unwrap();
        assert_eq!(store.queue_depth(Lane::Live), 1);
        assert_eq!(store.queue_depth(Lane::Background), 1);
    }
}
