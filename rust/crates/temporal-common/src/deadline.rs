//! When the caller of the current request stops waiting. Go keeps this in the context.
//!
//! Like the headers in [`crate::headers::scope`], it belongs to a Tokio task. Servers set it when a
//! request arrives, and [`crate::headers::scope::spawn`] passes it on.

use std::time::Duration;

use tokio::time::Instant;

tokio::task_local! {
    static CURRENT: Option<Instant>;
}

/// Runs `future` for a request that ends at `deadline`.
pub fn scope<F: Future>(deadline: Instant, future: F) -> impl Future<Output = F::Output> {
    CURRENT.scope(Some(deadline), future)
}

/// Gives `future` the deadline of this task, to run it in another one.
pub(crate) fn carry<F: Future>(future: F) -> impl Future<Output = F::Output> {
    CURRENT.scope(CURRENT.try_with(|at| *at).unwrap_or_default(), future)
}

/// How long the caller still waits. Zero if it has stopped, and nothing without a deadline.
pub fn remaining() -> Option<Duration> {
    let deadline = CURRENT.try_with(|at| *at).unwrap_or_default()?;
    Some(deadline.saturating_duration_since(Instant::now()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn follows_the_request_into_its_tasks() {
        assert_eq!(remaining(), None);
        let second = Duration::from_secs(1);
        scope(Instant::now() + second, async {
            tokio::time::sleep(second / 4).await;
            let spawned = crate::headers::scope::spawn(async { remaining() });
            assert_eq!(spawned.await.unwrap(), Some(second * 3 / 4));
            assert_eq!(tokio::spawn(async { remaining() }).await.unwrap(), None);
            tokio::time::sleep(second).await;
            assert_eq!(remaining(), Some(Duration::ZERO));
        })
        .await;
        assert_eq!(remaining(), None);
    }
}
