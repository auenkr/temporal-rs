//! A local dispatch waits for a worker reply. Cancelled RPCs release their
//! registration and late replies cannot complete another namespace's request.
use crate::{
    call::CallContext,
    error::{Error, Result},
    lock,
};
use std::{collections::HashMap, sync::Mutex};
use tokio::sync::oneshot;

type Key = (String, String);
pub struct Pending<T>(Mutex<HashMap<Key, oneshot::Sender<Result<T>>>>);

impl<T> Default for Pending<T> {
    fn default() -> Self {
        Self(Mutex::default())
    }
}

pub struct Wait<'a, T> {
    pending: &'a Pending<T>,
    key: Key,
    rx: oneshot::Receiver<Result<T>>,
}

impl<T> Pending<T> {
    pub fn register(&self, namespace: &str) -> Wait<'_, T> {
        let key = (namespace.to_owned(), uuid::Uuid::new_v4().to_string());
        let (tx, rx) = oneshot::channel();
        lock(&self.0).insert(key.clone(), tx);
        Wait {
            pending: self,
            key,
            rx,
        }
    }
    pub fn deliver(&self, ns: &str, id: &str, result: Result<T>) -> Result<()> {
        let missing = || Error::not_found("task expired or already completed");
        let tx = lock(&self.0)
            .remove(&(ns.into(), id.into()))
            .ok_or_else(missing)?;
        tx.send(result).map_err(|_| missing())
    }
}

impl<T> Wait<'_, T> {
    pub fn id(&self) -> String {
        self.key.1.clone()
    }
    pub async fn receive(mut self, call: &CallContext) -> Result<T> {
        tokio::select! {
            result=&mut self.rx=>result.map_err(|_|Error::unavailable("dispatcher stopped"))?,
            e=call.ended()=>Err(e),
        }
    }
}
impl<T> Drop for Wait<'_, T> {
    fn drop(&mut self) {
        lock(&self.pending.0).remove(&self.key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn namespace_isolation_and_cancel_cleanup() {
        let pending = Pending::default();
        let wait = pending.register("ns");
        let id = wait.id();
        assert!(pending.deliver("other", &id, Ok(3)).is_err());
        pending.deliver("ns", &id, Ok(1)).unwrap();
        assert!(pending.deliver("ns", &id, Ok(2)).is_err());
        assert_eq!(
            wait.receive(&CallContext::new(None, Default::default()))
                .await
                .unwrap(),
            1
        );
        let wait = pending.register("ns");
        let id = wait.id();
        drop(wait);
        assert!(pending.deliver("ns", &id, Ok(4)).is_err());
    }
}
