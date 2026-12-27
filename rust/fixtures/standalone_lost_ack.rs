//! Copied into the disposable Matching build only by the lost-ack workflow.
use super::{AddActivityTaskRequest, Partition, Status, TaskQueueType};
use prost::Message;
use std::path::PathBuf;
use tokio::sync::{Mutex, MutexGuard};

static SERIAL: Mutex<()> = Mutex::const_new(());

pub(super) struct Gate {
    base: PathBuf,
    data: Vec<u8>,
    replay: bool,
    _guard: MutexGuard<'static, ()>,
}

impl Gate {
    pub(super) async fn enter(r: &AddActivityTaskRequest) -> Result<Option<Self>, Status> {
        if r.forward_info.is_some() {
            return Ok(None);
        }
        let Some(queue) = &r.task_queue else {
            return Ok(None);
        };
        let p = Partition::from_proto(queue, &r.namespace_id, TaskQueueType::Activity as i32)?;
        let name = p.task_queue().name();
        if !name.starts_with("pending-swap-") || name.contains('/') {
            return Ok(None);
        }
        let dir = PathBuf::from(std::env::var_os("UNSENT_GATE").unwrap_or_default());
        if !dir.is_absolute() || name.contains('.') {
            return Err(Status::internal("invalid lost acknowledgement gate"));
        }
        let guard = SERIAL.lock().await;
        let base = dir.join(name);
        let gate = Self {
            replay: base.with_extension("release").exists(),
            base,
            data: r.encode_to_vec(),
            _guard: guard,
        };
        if !gate.replay && gate.base.with_extension("original").exists() {
            gate.mark(if gate.base.with_extension("stopped").exists() {
                "replacement"
            } else {
                "retry"
            })?;
            return Err(Status::unavailable("replay blocked"));
        }
        Ok(Some(gate))
    }

    fn mark(&self, phase: &str) -> Result<(), Status> {
        let tmp = self.base.with_extension("tmp");
        std::fs::write(&tmp, &self.data)
            .and_then(|()| std::fs::rename(tmp, self.base.with_extension(phase)))
            .map_err(|e| Status::internal(e.to_string()))
    }

    pub(super) fn accepted(self) -> Result<(), Status> {
        if self.replay {
            return self.mark("replayed");
        }
        self.mark("original")?;
        Err(Status::unavailable("lost acknowledgement after acceptance"))
    }
}
