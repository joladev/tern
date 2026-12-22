use std::sync::Arc;
use std::time::Duration;

use anyhow::Context as _;
use store::{Queued, Store};
use tokio::sync::mpsc;
use tokio::time::sleep;
use types::{Change, ChangeKind, LabelJob};

use crate::applier::Input;

const BATCH_SIZE: usize = 200;
const IDLE_PAUSE: Duration = Duration::from_millis(100);

pub struct Feed {
    pub store: Arc<Store>,
    pub batches: mpsc::Sender<Input>,
}

impl Feed {
    pub async fn run(self) -> anyhow::Result<()> {
        loop {
            let jobs = self.store.next_feed_jobs(BATCH_SIZE)?;
            let depth = self.store.feed_depth();
            metrics::gauge!("tern_queue_depth", "lane" => "feed").set(depth as f64);
            if jobs.is_empty() {
                sleep(IDLE_PAUSE).await;
                continue;
            }
            let batch = batch_from_label_job(jobs);

            let sent = self.batches.send(Input::Batch(batch)).await;
            sent.context("the applier stopped")?;
        }
    }
}

pub(crate) fn batch_from_label_job(jobs: Vec<Queued<LabelJob>>) -> Vec<Change> {
    jobs.into_iter()
        .map(|queued| Change {
            key: queued.key,
            kind: ChangeKind::Labels(queued.job.records),
            did: queued.job.did,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    use types::ChangeKind;

    #[tokio::test]
    async fn jobs_in_the_feed_lane_are_handed_directly_to_the_applier() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(dir.path()).unwrap());
        let (batches, mut outbox) = mpsc::channel(1);
        let job = LabelJob {
            did: "did:plc:a".parse().unwrap(),
            records: Vec::new(),
        };
        let change_kind = ChangeKind::Labels(Vec::new());
        store
            .enqueue_feed(std::slice::from_ref(&job), None)
            .unwrap();

        tokio::spawn(Feed { store, batches }.run());

        if let Input::Batch(batch) = outbox.recv().await.unwrap() {
            assert_eq!(batch[0].kind, change_kind);
        } else {
            panic!();
        }
    }
}
