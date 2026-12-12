pub mod appview;
pub mod slingshot;

use std::time::Instant;

use futures_util::future::BoxFuture;
use types::{Did, Fetched, Job};

pub trait Source: Send + Sync {
    fn name(&self) -> &'static str;
    fn fetch<'a>(&'a self, jobs: &'a [&Job]) -> BoxFuture<'a, Fetched>;
}

pub fn distinct_dids(jobs: &[&Job]) -> Vec<Did> {
    let mut dids: Vec<Did> = jobs.iter().map(|job| job.did.clone()).collect();
    dids.sort();
    dids.dedup();
    dids
}

pub async fn timed<T, E>(
    service: &'static str,
    call: impl Future<Output = Result<T, E>>,
) -> Result<T, E> {
    let start = Instant::now();
    let result = call.await;
    let outcome = if result.is_ok() { "success" } else { "failure" };
    metrics::histogram!(format!("tern_{service}_lookup_seconds"), "outcome" => outcome)
        .record(start.elapsed());
    result
}
