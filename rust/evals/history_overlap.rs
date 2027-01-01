use std::sync::atomic::{AtomicBool, Ordering};

// In-process rendezvous for exactly one armed execution on one disposable host.
static LOCKED: AtomicBool = AtomicBool::new(false);
static PEER: AtomicBool = AtomicBool::new(false);

pub(super) struct Probe {
    pub run: String,
    pub id: String,
    pub shard: i32,
    pub first: bool,
}

impl Probe {
    pub fn event(&self, stage: &str, winner: &str) {
        println!(
            "owner-probe {} {} {} {} {} {}",
            std::process::id(), self.shard, self.run, self.id, stage, winner
        );
    }

    async fn wait(flag: &AtomicBool) {
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !flag.load(Ordering::Acquire) {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("owner overlap deadline");
    }

    pub async fn enter(&self) {
        self.event("enter", "-");
        if !self.first {
            Self::wait(&LOCKED).await;
            self.event("acquiring", "-");
            PEER.store(true, Ordering::Release);
        }
    }

    pub async fn acquired(&self, winner: &str) {
        self.event("acquired", if winner.is_empty() { "-" } else { winner });
        if self.first {
            LOCKED.store(true, Ordering::Release);
            Self::wait(&PEER).await;
            self.event("mutating", "-");
        }
    }
}
