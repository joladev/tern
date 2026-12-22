use tokio::sync::mpsc;

use crate::applier::Input;

pub struct Replica {
    pub subscription: replication::Subscription,
    pub changes: mpsc::Sender<Input>,
}

impl Replica {
    pub async fn run(mut self) -> anyhow::Result<()> {
        loop {
            let (position, change) = self.subscription.next().await?;
            metrics::gauge!("tern_replica_queue_depth").set(self.subscription.queue_depth() as f64);
            self.changes
                .send(Input::Replicated { position, change })
                .await?;
        }
    }
}
