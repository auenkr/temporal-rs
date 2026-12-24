//! A value that is set once and that any number of tasks can wait for (`go/common/future`).

use tokio::sync::watch;

use super::abort::AbortError;

pub(super) struct Promise<T>(watch::Sender<Option<Result<T, AbortError>>>);

impl<T: Clone> Promise<T> {
    pub fn new() -> Self {
        Self(watch::Sender::new(None))
    }

    pub fn ready(value: Result<T, AbortError>) -> Self {
        Self(watch::Sender::new(Some(value)))
    }

    /// # Panics
    /// If the value is set already, like in Go: a waiter may have returned the first one.
    pub fn set(&self, value: Result<T, AbortError>) {
        let previous = self.0.send_replace(Some(value));
        assert!(previous.is_none(), "future has already been completed");
    }

    pub fn is_ready(&self) -> bool {
        self.0.borrow().is_some()
    }

    pub fn get(&self) -> Option<Result<T, AbortError>> {
        self.0.borrow().clone()
    }

    pub async fn wait(&self) -> Result<T, AbortError> {
        let mut receiver = self.0.subscribe();
        loop {
            if let Some(value) = receiver.borrow_and_update().clone() {
                return value;
            }
            // Fails only after the sender is dropped, which `self` holds.
            if receiver.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }
}
