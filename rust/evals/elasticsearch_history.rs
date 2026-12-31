//! Seed durable tasks before the actual History service starts in a new process.
use super::super::workflow_tasks::Run;

#[tokio::test]
async fn seed_pending_visibility() {
    Run::postgres_run().await;
}
