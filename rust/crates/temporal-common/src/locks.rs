//! A semaphore with priorities. For other locks use those of `tokio::sync`.

use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use tokio::sync::oneshot;

use crate::error::ServiceError;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Priority {
    High,
    Low,
}

struct Waiter {
    id: u64,
    permits: usize,
    /// Closed if the request was given up.
    ready: oneshot::Sender<Permit>,
}

#[derive(Default)]
struct State {
    used: usize,
    next_id: u64,
    waiters: [VecDeque<Waiter>; 2],
}

/// Hands out a limited number of permits. Requests of high priority go first, and requests of
/// the same priority are served in order.
#[derive(Clone)]
pub struct PrioritySemaphore {
    size: usize,
    state: Arc<Mutex<State>>,
}

/// Permits of a [`PrioritySemaphore`], returned when this is dropped.
pub struct Permit {
    semaphore: PrioritySemaphore,
    permits: usize,
}

impl Drop for Permit {
    fn drop(&mut self) {
        self.semaphore.release(self.permits);
    }
}

/// Removes a waiter that gave up, which may let others proceed.
struct Waiting<'a> {
    semaphore: &'a PrioritySemaphore,
    priority: Priority,
    id: u64,
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        let mut state = self.semaphore.lock();
        let waiters = &mut state.waiters[self.priority as usize];
        let count = waiters.len();
        waiters.retain(|waiter| waiter.id != self.id);
        if waiters.len() < count {
            self.semaphore.wake(state);
        }
    }
}

impl PrioritySemaphore {
    pub fn new(size: usize) -> Self {
        Self {
            size,
            state: Arc::default(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn permit(&self, permits: usize) -> Permit {
        Permit {
            semaphore: self.clone(),
            permits,
        }
    }

    /// Whether the permits are free and nobody of the same or a higher priority waits for them.
    fn take(&self, state: &mut State, priority: Priority, permits: usize) -> bool {
        let waiting = state.waiters[..=priority as usize]
            .iter()
            .any(|waiters| !waiters.is_empty());
        let free = !waiting && self.size - state.used >= permits;
        if free {
            state.used += permits;
        }
        free
    }

    pub fn try_acquire(&self, priority: Priority, permits: usize) -> Option<Permit> {
        self.take(&mut self.lock(), priority, permits)
            .then(|| self.permit(permits))
    }

    /// Waits for permits. Fails if there can never be as many. Dropping the future gives up.
    pub async fn acquire(
        &self,
        priority: Priority,
        permits: usize,
    ) -> Result<Permit, ServiceError> {
        let (receiver, _waiting) = {
            let mut state = self.lock();
            if self.take(&mut state, priority, permits) {
                return Ok(self.permit(permits));
            }
            if permits > self.size {
                return Err(ServiceError::internal(
                    "request is larger than the size of semaphore",
                ));
            }
            let (ready, receiver) = oneshot::channel();
            let id = state.next_id;
            state.next_id += 1;
            state.waiters[priority as usize].push_back(Waiter { id, permits, ready });
            let waiting = Waiting {
                semaphore: self,
                priority,
                id,
            };
            (receiver, waiting)
        };
        // Waiters are only dropped by `wake`, which sends the permit, or by `Waiting`.
        receiver
            .await
            .map_err(|_| ServiceError::internal("semaphore dropped a waiting request"))
    }

    fn release(&self, permits: usize) {
        let mut state = self.lock();
        state.used -= permits;
        self.wake(state);
    }

    /// Serves waiters in order, up to the first that needs more than is free.
    fn wake(&self, mut state: MutexGuard<'_, State>) {
        let mut ready = Vec::new();
        'all: for priority in 0..state.waiters.len() {
            while let Some(waiter) = state.waiters[priority].front() {
                let permits = waiter.permits;
                if self.size - state.used < permits {
                    break 'all;
                }
                state.used += permits;
                ready.extend(state.waiters[priority].pop_front());
            }
        }
        // A permit that nobody receives is dropped, which locks the state again.
        drop(state);
        for waiter in ready {
            let _ = waiter.ready.send(self.permit(waiter.permits));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn high_priority_goes_first() {
        let semaphore = PrioritySemaphore::new(2);
        let held = semaphore.try_acquire(Priority::High, 2).unwrap();
        assert!(semaphore.acquire(Priority::High, 3).await.is_err());

        let (sender, mut order) = tokio::sync::mpsc::unbounded_channel();
        let spawn = |priority, permits, name| {
            let (semaphore, sender) = (semaphore.clone(), sender.clone());
            tokio::spawn(async move {
                let permit = semaphore.acquire(priority, permits).await.unwrap();
                sender.send(name).unwrap();
                permit
            })
        };
        let low = spawn(Priority::Low, 1, "low");
        tokio::task::yield_now().await;
        let abandoned = spawn(Priority::High, 2, "abandoned");
        tokio::task::yield_now().await;
        let high = spawn(Priority::High, 1, "high");
        tokio::task::yield_now().await;

        abandoned.abort();
        assert!(abandoned.await.is_err());
        assert!(semaphore.try_acquire(Priority::Low, 0).is_none());
        drop(held);
        let _permits = (low.await.unwrap(), high.await.unwrap());
        assert_eq!(order.recv().await, Some("high"));
        assert_eq!(order.recv().await, Some("low"));
        assert!(semaphore.try_acquire(Priority::High, 1).is_none());
    }
}
