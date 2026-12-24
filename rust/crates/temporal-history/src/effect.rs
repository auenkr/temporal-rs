//! Effects of a transaction outside of the database (`go/common/effect`): they wait until it is
//! known whether the transaction was written.

pub type Effect = Box<dyn FnOnce() + Send>;

pub trait Controller {
    fn on_after_commit(&mut self, effect: Effect);
    fn on_after_rollback(&mut self, effect: Effect);
}

#[derive(Default)]
pub struct Buffer {
    effects: Vec<Effect>,
    rollbacks: Vec<Effect>,
}

impl Buffer {
    /// Runs the effects in their order and drops the rollbacks. Returns whether there were any.
    pub fn apply(&mut self) -> bool {
        self.rollbacks.clear();
        let effects = std::mem::take(&mut self.effects);
        let is_applied = !effects.is_empty();
        effects.into_iter().for_each(|effect| effect());
        is_applied
    }

    /// Runs the rollbacks in reverse order and drops the effects. Returns whether there were any.
    pub fn cancel(&mut self) -> bool {
        self.effects.clear();
        let rollbacks = std::mem::take(&mut self.rollbacks);
        let is_canceled = !rollbacks.is_empty();
        rollbacks.into_iter().rev().for_each(|effect| effect());
        is_canceled
    }
}

impl Controller for Buffer {
    fn on_after_commit(&mut self, effect: Effect) {
        self.effects.push(effect);
    }

    fn on_after_rollback(&mut self, effect: Effect) {
        self.rollbacks.push(effect);
    }
}

/// Runs effects at once, for changes that are not part of a transaction.
pub struct Immediate;

impl Controller for Immediate {
    fn on_after_commit(&mut self, effect: Effect) {
        effect();
    }

    fn on_after_rollback(&mut self, _: Effect) {}
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::*;

    #[derive(Clone, Default)]
    struct Log(Arc<Mutex<Vec<&'static str>>>);

    impl Log {
        fn effect(&self, name: &'static str) -> Effect {
            let log = self.0.clone();
            Box::new(move || log.lock().unwrap().push(name))
        }

        fn take(&self) -> Vec<&'static str> {
            std::mem::take(&mut self.0.lock().unwrap())
        }

        fn fill(&self, controller: &mut dyn Controller) {
            controller.on_after_commit(self.effect("commit 1"));
            controller.on_after_rollback(self.effect("rollback 1"));
            controller.on_after_commit(self.effect("commit 2"));
            controller.on_after_rollback(self.effect("rollback 2"));
        }
    }

    #[test]
    fn buffer() {
        let log = Log::default();
        let mut buffer = Buffer::default();
        assert!(!buffer.apply());
        assert!(!buffer.cancel());

        log.fill(&mut buffer);
        assert!(log.take().is_empty());
        assert!(buffer.apply());
        assert_eq!(log.take(), ["commit 1", "commit 2"]);
        assert!(!buffer.cancel());

        log.fill(&mut buffer);
        assert!(buffer.cancel());
        assert_eq!(log.take(), ["rollback 2", "rollback 1"]);
        assert!(!buffer.apply());
        assert!(log.take().is_empty());
    }

    #[test]
    fn immediate() {
        let log = Log::default();
        log.fill(&mut Immediate);
        assert_eq!(log.take(), ["commit 1", "commit 2"]);
    }
}
