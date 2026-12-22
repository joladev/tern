use tokio::sync::mpsc;

use types::Input;

pub struct Replica {
    pub subscription: replication::Subscription,
    pub changes: mpsc::Sender<Vec<Input>>,
}

impl Replica {
    pub async fn run(mut self) -> anyhow::Result<()> {
        loop {
            let inputs = self
                .subscription
                .next()
                .await?
                .into_iter()
                .map(|(position, change)| Input::Replica(position, change))
                .collect();
            metrics::gauge!("tern_replica_queue_depth").set(self.subscription.queue_depth() as f64);
            self.changes.send(inputs).await?;
        }
    }
}
