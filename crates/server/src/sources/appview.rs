use std::collections::HashMap;
use std::time::Instant;

use appview::{MAX_ACCOUNTS_PER_CALL, ProfileView};
use futures_util::future::BoxFuture;
use futures_util::stream::{self, StreamExt};
use types::{Did, Enrichment, Facts, Fetched, Job, VerificationChange};

use crate::sources::distinct_dids;

use super::Source;

pub struct Appview {
    pub appview_client: appview::Client,
    pub concurrency: usize,
    pub relay_client: relay::Client,
}

impl Source for Appview {
    fn name(&self) -> &'static str {
        "appview"
    }

    fn fetch<'a>(&'a self, jobs: &'a [&Job]) -> BoxFuture<'a, Fetched> {
        let dids = distinct_dids(jobs);
        Box::pin(async move { self.facts(&dids).await })
    }
}

impl Appview {
    async fn facts(&self, dids: &[Did]) -> Fetched {
        let calls: Vec<_> = dids
            .chunks(MAX_ACCOUNTS_PER_CALL)
            .map(|dids| async move { (dids, self.appview_client.profiles(dids).await) })
            .collect();
        let mut calls = stream::iter(calls).buffer_unordered(self.concurrency);
        let mut fetched = Fetched::default();
        let mut unknown_dids: Vec<Did> = Vec::new();
        while let Some((dids, result)) = calls.next().await {
            let outcome = if result.is_ok() { "success" } else { "failure" };
            metrics::counter!("tern_enrichment_calls_total", "outcome" => outcome).increment(1);
            match result {
                Ok(views) => {
                    let (fact_map, mut misses) = facts_for(dids, views);
                    unknown_dids.append(&mut misses);
                    fetched.facts.extend(fact_map)
                }
                Err(err) => {
                    let error = &err as &dyn std::error::Error;
                    tracing::warn!(error, "AppView call failed");
                    fetched.failed.extend_from_slice(dids);
                }
            }
        }

        let calls: Vec<_> = unknown_dids
            .iter()
            .map(|did| async move {
                let start = Instant::now();
                let result = self.relay_client.repo_status(did).await;
                let outcome = if result.is_ok() { "success" } else { "failure" };
                metrics::histogram!("tern_relay_lookup_seconds", "outcome" => outcome)
                    .record(start.elapsed());
                (did, result)
            })
            .collect();
        let mut calls = stream::iter(calls).buffer_unordered(self.concurrency);
        while let Some((did, result)) = calls.next().await {
            match result {
                Ok(status) => {
                    if let Some(fact) = fetched.facts.get_mut(did) {
                        fact.status = status
                    }
                }
                Err(err) => {
                    let error = &err as &dyn std::error::Error;
                    tracing::warn!(%did, error, "Relay call failed");
                    fetched.failed.push(did.clone());
                }
            };
        }
        fetched
    }
}

fn facts_for(dids: &[Did], views: Vec<ProfileView>) -> (HashMap<Did, Facts>, Vec<Did>) {
    let mut views: HashMap<_, _> = views
        .into_iter()
        .map(|view| (view.did.clone(), view))
        .collect();
    dids.iter().fold(
        (HashMap::new(), Vec::new()),
        |(mut fact_map, mut misses), did| {
            let facts = match views.remove(did) {
                Some(view) => {
                    let verification = match view.verification {
                        Some(verification) => VerificationChange::Found(verification),
                        None => VerificationChange::Removed,
                    };
                    Facts {
                        enrichment: Some(view.enrichment),
                        verification: Some(verification),
                        ..Facts::default()
                    }
                }
                None => {
                    misses.push(did.clone());
                    Facts {
                        enrichment: Some(Enrichment::default()),
                        ..Facts::default()
                    }
                }
            };
            fact_map.insert(did.clone(), facts);
            (fact_map, misses)
        },
    )
}

#[cfg(test)]
mod tests {
    use types::Profile;

    use super::*;

    #[test]
    fn an_account_the_appview_leaves_out_gets_empty_enrichment() {
        let did = |name: &str| Did::try_from(format!("did:plc:{name}")).unwrap();
        let known = ProfileView {
            did: did("known"),
            handle: None,
            profile: Profile::default(),
            enrichment: Enrichment {
                followers: 5,
                created_at: None,
            },
            verification: None,
        };

        let (facts, unknown_dids) = facts_for(&[did("known"), did("unknown")], vec![known.clone()]);

        let known_facts = Facts {
            enrichment: Some(known.enrichment),
            verification: Some(VerificationChange::Removed),
            ..Facts::default()
        };
        let unknown_facts = Facts {
            enrichment: Some(Enrichment::default()),
            ..Facts::default()
        };
        assert_eq!(facts[&did("known")], known_facts);
        assert_eq!(facts[&did("unknown")], unknown_facts);
        assert_eq!(unknown_dids, vec![did("unknown")]);
    }
}
