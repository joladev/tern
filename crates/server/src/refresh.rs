use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Context as _;
use futures_util::future::join_all;
use store::{Lane, Queued, Store};
use tokio::sync::mpsc;
use tokio::time::sleep;
use types::{Change, ChangeKind, Facts, Fetched, Job};

use crate::applier::Input;
use crate::sources::Source;

const BATCH_SIZE: usize = 200;
const IDLE_PAUSE: Duration = Duration::from_millis(100);

pub struct Refresh {
    pub store: Arc<Store>,
    pub sources: Vec<Box<dyn Source>>,
    pub batches: mpsc::Sender<Input>,
}

impl Refresh {
    pub async fn run(self) -> anyhow::Result<()> {
        loop {
            let queued = self.store.next_jobs(BATCH_SIZE)?;
            self.record_depth();
            if queued.is_empty() {
                sleep(IDLE_PAUSE).await;
                continue;
            }

            let jobs: Vec<&Job> = queued.iter().map(|queued| &queued.job).collect();
            let asked = self
                .sources
                .iter()
                .map(|source| request(source.as_ref(), &jobs));
            let fetched = join_all(asked).await;

            let batch = batch_from_queued(queued, fetched);

            let sent = self.batches.send(Input::Batch(batch)).await;
            sent.context("the applier stopped")?;
        }
    }

    fn record_depth(&self) {
        for (lane, name) in [(Lane::Live, "live"), (Lane::Background, "background")] {
            let depth = self.store.queue_depth(lane);
            metrics::gauge!("tern_queue_depth", "lane" => name).set(depth as f64);
        }
    }
}

async fn request(source: &dyn Source, jobs: &[&Job]) -> Fetched {
    let start = Instant::now();
    let fetched = source.fetch(jobs).await;
    metrics::histogram!("tern_source_fetch_seconds", "source" => source.name())
        .record(start.elapsed());
    metrics::counter!("tern_source_failures_total", "source" => source.name())
        .increment(fetched.failed.len() as u64);
    fetched
}

pub(crate) fn batch_from_queued(queued: Vec<Queued>, fetched: Vec<Fetched>) -> Vec<Change> {
    queued
        .into_iter()
        .map(|mut queued| {
            let did = queued.job.did.clone();
            let kind = std::mem::take(&mut queued.job.kind);
            let fetched = fetched
                .iter()
                .filter_map(|fetched| fetched.facts.get(&did).cloned());
            let facts = fetched.fold(kind.into(), Facts::or);
            Change {
                key: queued.key,
                kind: ChangeKind::Facts {
                    facts: Box::new(facts),
                    fetched_at: now(),
                },
                did,
            }
        })
        .collect()
}

fn now() -> i64 {
    jiff::Timestamp::now().as_second()
}

#[cfg(test)]
mod tests {
    use futures_util::future::BoxFuture;
    use types::{Did, Facts, Job, JobKind, Profile, ProfileChange};

    use super::*;

    struct Naming(&'static str);

    impl Source for Naming {
        fn name(&self) -> &'static str {
            "naming"
        }

        fn fetch<'a>(&'a self, jobs: &'a [&Job]) -> BoxFuture<'a, Fetched> {
            let facts = Facts {
                profile: Some(ProfileChange::Found(Profile {
                    display_name: Some(self.0.to_owned()),
                    ..Profile::default()
                })),
                ..Facts::default()
            };
            let facts = jobs.iter().map(|job| (job.did.clone(), facts.clone()));
            let fetched = Fetched {
                facts: facts.collect(),
                failed: Vec::new(),
            };
            Box::pin(async move { fetched })
        }
    }

    fn did(name: &str) -> Did {
        Did::try_from(format!("did:plc:{name}")).unwrap()
    }

    #[tokio::test]
    async fn check_every_source() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::open(dir.path()).unwrap());
        let (batches, mut outbox) = mpsc::channel(1);
        let refresh = Refresh {
            store: Arc::clone(&store),
            sources: vec![Box::new(Naming("first")), Box::new(Naming("second"))],
            batches,
        };
        let job = |name| Job {
            did: did(name),
            kind: JobKind::Refresh,
        };
        let jobs = vec![job("a"), job("a"), job("b")];
        store.enqueue(Lane::Live, &jobs, None).unwrap();

        tokio::spawn(refresh.run());

        if let Input::Batch(result) = outbox.recv().await.expect("there is a result") {
            assert_eq!(result.len(), 3);
        } else {
            panic!();
        }
    }
}
