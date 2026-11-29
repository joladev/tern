use std::time::Instant;

use futures_util::future::BoxFuture;
use futures_util::stream::{self, StreamExt};
use slingshot::{Client, Error};
use types::{Did, Facts, Fetched, MiniDoc, Profile};

use super::Source;

pub struct SlingshotIdentity {
    pub client: Client,
    pub concurrency: usize,
}

impl Source for SlingshotIdentity {
    fn name(&self) -> &'static str {
        "slingshot_identity"
    }

    fn fetch<'a>(&'a self, dids: &'a [Did]) -> BoxFuture<'a, Fetched> {
        let calls = dids.iter().map(|did| async move {
            let start = Instant::now();
            let mini_doc = self.client.resolve_mini_doc(did).await;
            metrics::histogram!("tern_handle_lookup_seconds").record(start.elapsed());
            metrics::counter!("tern_handle_lookups_total", "outcome" => outcome(&mini_doc))
                .increment(1);
            (did, mini_doc.map(mini_doc_facts))
        });
        Box::pin(gather(calls.collect(), self.concurrency))
    }
}

pub struct SlingshotProfile {
    pub client: Client,
    pub concurrency: usize,
}

impl Source for SlingshotProfile {
    fn name(&self) -> &'static str {
        "slingshot_profile"
    }

    fn fetch<'a>(&'a self, dids: &'a [Did]) -> BoxFuture<'a, Fetched> {
        let calls = dids.iter().map(|did| async move {
            let profile = self.client.profile(did).await;
            (did, profile.map(profile_facts))
        });
        Box::pin(gather(calls.collect(), self.concurrency))
    }
}

async fn gather<'a, Call>(calls: Vec<Call>, concurrency: usize) -> Fetched
where
    Call: Future<Output = (&'a Did, Result<Facts, Error>)>,
{
    let mut calls = stream::iter(calls).buffer_unordered(concurrency);
    let mut fetched = Fetched::default();
    while let Some((did, result)) = calls.next().await {
        match result {
            Ok(facts) => {
                fetched.facts.insert(did.clone(), facts);
            }
            Err(err) => {
                let error = &err as &dyn std::error::Error;
                tracing::warn!(%did, error, "Slingshot call failed");
                fetched.failed.push(did.clone());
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

fn profile_facts(profile: Profile) -> Facts {
    Facts {
        profile: Some(profile),
        ..Facts::default()
    }
}
