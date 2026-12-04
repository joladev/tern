use std::collections::HashMap;
use std::time::Instant;

use futures_util::future::BoxFuture;
use futures_util::stream::{self, StreamExt};
use slingshot::{Client, Error, ProfileResult};
use types::{Did, Facts, Fetched, Job, JobKind, MiniDoc, ProfileChange};

use crate::sources::distinct_dids;

use super::Source;

pub struct SlingshotIdentity {
    pub client: Client,
    pub concurrency: usize,
}

impl Source for SlingshotIdentity {
    fn name(&self) -> &'static str {
        "slingshot_identity"
    }

    fn fetch<'a>(&'a self, jobs: &'a [&Job]) -> BoxFuture<'a, Fetched> {
        let dids = dids_to_resolve(jobs);
        let calls = dids.into_iter().map(|(did, force_resolve)| async move {
            let start = Instant::now();
            let mini_doc = self.client.resolve_mini_doc(&did, force_resolve).await;
            metrics::histogram!("tern_handle_lookup_seconds").record(start.elapsed());
            metrics::counter!("tern_handle_lookups_total", "outcome" => outcome(&mini_doc))
                .increment(1);
            (did, mini_doc.map(mini_doc_facts))
        });
        Box::pin(gather(calls.collect(), self.concurrency))
    }
}

pub fn dids_to_resolve(jobs: &[&Job]) -> HashMap<Did, bool> {
    jobs.iter().fold(HashMap::new(), |mut acc, job| {
        let force_resolve = matches!(job.kind, JobKind::IdentityUpdate);
        *acc.entry(job.did.clone()).or_default() |= force_resolve;
        acc
    })
}

pub struct SlingshotProfile {
    pub client: Client,
    pub concurrency: usize,
}

impl Source for SlingshotProfile {
    fn name(&self) -> &'static str {
        "slingshot_profile"
    }

    fn fetch<'a>(&'a self, jobs: &'a [&Job]) -> BoxFuture<'a, Fetched> {
        let dids = distinct_dids(jobs);
        let calls = dids.into_iter().map(|did| async move {
            let profile = self.client.profile(&did).await;
            (did, profile.map(profile_facts))
        });
        Box::pin(gather(calls.collect(), self.concurrency))
    }
}

async fn gather<Call>(calls: Vec<Call>, concurrency: usize) -> Fetched
where
    Call: Future<Output = (Did, Result<Facts, Error>)>,
{
    let mut calls = stream::iter(calls).buffer_unordered(concurrency);
    let mut fetched = Fetched::default();
    while let Some((did, result)) = calls.next().await {
        match result {
            Ok(facts) => {
                fetched.facts.insert(did, facts);
            }
            Err(err) => {
                let error = &err as &dyn std::error::Error;
                tracing::warn!(%did, error, "Slingshot call failed");
                fetched.failed.push(did);
            }
        }
    }
    fetched
}

fn outcome(result: &Result<Option<MiniDoc>, Error>) -> &'static str {
    match result {
        Ok(Some(_)) => "mini_doc",
        Ok(None) => "unknown",
        Err(_) => "error",
    }
}

fn mini_doc_facts(mini_doc: Option<MiniDoc>) -> Facts {
    Facts {
        mini_doc,
        ..Facts::default()
    }
}

fn profile_facts(profile_result: ProfileResult) -> Facts {
    let profile = match profile_result {
        ProfileResult::Found(profile) => Some(ProfileChange::Found(profile)),
        ProfileResult::NoRecord => Some(ProfileChange::Removed),
        ProfileResult::NoData => None,
    };

    Facts {
        profile,
        ..Facts::default()
    }
}

#[cfg(test)]
mod tests {
    use types::JobKind;

    use super::*;

    #[test]
    fn jobs_collapsed_correctly() {
        let first_did = Did::try_from("did:plc:a".to_owned()).unwrap();
        let second_did = Did::try_from("did:plc:b".to_owned()).unwrap();

        let jobs = [
            &Job {
                did: first_did.clone(),
                kind: JobKind::IdentityUpdate,
            },
            &Job {
                did: first_did.clone(),
                kind: JobKind::Refresh,
            },
            &Job {
                did: second_did.clone(),
                kind: JobKind::Refresh,
            },
        ];

        let result = dids_to_resolve(&jobs);

        assert_eq!(result.get(&first_did).unwrap(), &true);
        assert_eq!(result.get(&second_did).unwrap(), &false);
        assert_eq!(result.len(), 2);
    }
}
