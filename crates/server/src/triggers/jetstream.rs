use std::sync::Arc;

use jetstream::{Event, EventKind, Subscription};
use jiff::Timestamp;
use store::{Lane, Position, Store};
use types::{Job, JobKind, ProfileChange, Status};

pub struct Jetstream {
    pub subscription: Subscription,
    pub store: Arc<Store>,
}

impl Jetstream {
    pub async fn run(mut self) -> anyhow::Result<()> {
        loop {
            let event = self.subscription.next().await?;
            record_event(&event);
            metrics::gauge!("tern_jetstream_queue_depth")
                .set(self.subscription.queue_depth() as f64);

            let position = Position::Jetstream(event.seq);
            let job = Job {
                did: event.did,
                kind: seen(event.kind),
            };
            self.store.enqueue(Lane::Live, vec![job], Some(position))?;
        }
    }
}

fn seen(kind: EventKind) -> JobKind {
    match kind {
        EventKind::Identity => JobKind::IdentityUpdate,
        EventKind::Profile(ProfileChange::Found(profile)) => JobKind::ProfileUpdate(profile),
        EventKind::Profile(ProfileChange::Removed) => JobKind::ProfileRemoved,
        EventKind::Status { active: true } => JobKind::AccountUpdate(Status::Active),
        EventKind::Status { active: false } => JobKind::AccountUpdate(Status::Inactive),
        EventKind::Deleted => JobKind::AccountUpdate(Status::Deleted),
    }
}

fn record_event(event: &Event) {
    let kind = match event.kind {
        EventKind::Identity => "identity",
        EventKind::Profile(_) => "profile",
        EventKind::Status { .. } => "status",
        EventKind::Deleted => "deleted",
    };
    metrics::counter!("tern_events_total", "kind" => kind).increment(1);
    metrics::gauge!("tern_jetstream_cursor").set(event.seq as f64);
    if let Some(time) = event.time {
        let lag = Timestamp::now().duration_since(time).as_secs_f64();
        metrics::gauge!("tern_jetstream_lag_seconds").set(lag);
    }
}

#[cfg(test)]
mod tests {
    use types::Profile;

    use super::*;

    #[test]
    fn jobs_contain_information_from_event() {
        let profile = Profile {
            display_name: Some("Alice".to_owned()),
            ..Profile::default()
        };

        assert_eq!(seen(EventKind::Identity), JobKind::IdentityUpdate);
        assert_eq!(
            seen(EventKind::Profile(ProfileChange::Found(profile.clone()))),
            JobKind::ProfileUpdate(profile)
        );
        assert_eq!(
            seen(EventKind::Status { active: false }),
            JobKind::AccountUpdate(Status::Inactive)
        );
        assert_eq!(
            seen(EventKind::Deleted),
            JobKind::AccountUpdate(Status::Deleted)
        );
    }
}
