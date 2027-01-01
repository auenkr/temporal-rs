use super::*;
use crate::queues::{QueuedTask, TaskError, testing::TestQueueScheduler};
use crate::scheduler::Task as _;
use crate::tasks::TaskState;
use temporal_persistence::PersistenceError as P;

struct FailTwice(P);
#[async_trait]
impl Executor for FailTwice {
    async fn execute(&self, task: &dyn Executable) -> ExecuteResponse {
        let result = if task.task().task_id == 1 && task.attempt() < 3 {
            Err(TaskError::from(crate::error::Error::from(self.0.clone())))
        } else {
            Ok(())
        };
        ExecuteResponse {
            metric_tags: vec![],
            executed_as_active: true,
            result,
        }
    }
}

#[tokio::test]
async fn visibility_joined_failures() {
    let host = Host::new().await;
    let bad = || P::InvalidArgument("invalid".into());
    let down = || P::Unavailable("down".into());
    for (i, (primary, secondary)) in [
        (bad(), bad()),
        (bad(), down()),
        (down(), bad()),
        (down(), P::NotFound("missing".into())),
        (P::Internal("internal".into()), bad()),
        (down(), P::DataLoss("loss".into())),
        (P::DataLoss("loss".into()), down()),
        (P::Other("plain".into()), bad()),
        (
            bad(),
            P::ResourceExhausted {
                cause: Default::default(),
                scope: Default::default(),
                msg: "limited".into(),
            },
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let failure = P::Joined {
            primary: Box::new(primary),
            secondary: Box::new(secondary),
        };
        let status = ServiceError::from(failure.clone()).status();
        println!("visibility-status {i} {} {:?}", status.code, status.message);
        for enabled in [false, true] {
            let mut ctx = queue_context(
                &host.services,
                Arc::new(FailTwice(failure.clone())),
                TestQueueScheduler::new(),
            )
            .await;
            let dlq = &mut Arc::get_mut(&mut ctx).unwrap().dlq;
            dlq.enabled = constant(enabled);
            dlq.internal_errors = constant(true);
            dlq.max_unexpected_attempts = constant(2);
            let task = |id| {
                let mut t = Task::new(
                    key(LOCAL_NS),
                    crate::time::ZERO,
                    TaskKind::StartVisibility { version: 1 },
                );
                t.task_id = id;
                t.workflow_key.workflow_id = format!("wf-{id}");
                QueuedTask::new(ctx.clone(), t, 0)
            };
            let failed = task(1);
            let neighbor = task(2);
            for attempt in 1..=3 {
                let result = match failed.execute().await {
                    Ok(()) => Ok(()),
                    Err(e) => failed.handle_error(e),
                };
                if attempt == 1 {
                    neighbor.execute().await.unwrap();
                    neighbor.ack();
                    assert_eq!(neighbor.state(), TaskState::Acked);
                }
                let action = match result {
                    Ok(()) => {
                        failed.ack();
                        "ack"
                    }
                    Err(TaskError::GivenUp(_)) => {
                        assert_eq!(failed.state(), TaskState::Pending);
                        failed.execute().await.unwrap();
                        failed.ack();
                        "dlq"
                    }
                    Err(_) => {
                        assert_eq!(failed.state(), TaskState::Pending);
                        "retry"
                    }
                };
                println!("visibility-queue {i} {enabled} {attempt} {action}");
                if action != "retry" {
                    break;
                }
            }
            assert_eq!(failed.state(), TaskState::Acked);
            assert_eq!(neighbor.attempt(), 1);
        }
    }
}
