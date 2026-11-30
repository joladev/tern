pub mod appview;
pub mod slingshot;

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
