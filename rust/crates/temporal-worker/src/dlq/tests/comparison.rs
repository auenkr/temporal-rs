//! Drive actual workflow commands and both registration copies without a poller.
use super::*;
mod replacement;
use temporal_common::{headers::scope, primitives::DEFAULT_WORKER_TASK_QUEUE};
use temporal_proto::temporal::api::{
    command::v1::command::Attributes as C,
    common::v1::WorkflowType,
    enums::v1::EventType as T,
    history::v1::{self as h, history_event::Attributes as E},
    query::v1::WorkflowQuery,
    taskqueue::v1::TaskQueue,
    workflowservice::v1::{PollWorkflowTaskQueueResponse, RespondWorkflowTaskCompletedRequest},
};
use temporal_workflow::{Completion, Heartbeat, HistoryPages, Responder, Run, WorkflowTask};

#[derive(Default)]
struct Trace {
    permanent: bool,
    lost: bool,
    committed: Vec<String>,
    acknowledged: usize,
    lines: Vec<String>,
    reads: usize,
    deletes: usize,
    dials: usize,
    shards: Vec<String>,
}

struct Queue(Mutex<Trace>, &'static str);
impl Queue {
    fn trace(&self) -> std::sync::MutexGuard<'_, Trace> {
        assert_eq!(scope::current_caller().kind, self.1);
        self.0.lock().unwrap()
    }
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
#[tonic::async_trait]
impl HistoryService for Queue {
    async fn get_dlq_tasks(
        &self,
        req: Request<GetDlqTasksRequest>,
    ) -> Result<Response<HistoryPage>, Status> {
        let r = req.into_inner();
        let k = r.dlq_key.unwrap();
        let mut q = self.trace();
        if q.lost && q.reads == 2 {
            assert_eq!(q.deletes, 2);
        }
        q.lines.push(format!(
            "read {} {} {} size={} token={}",
            k.task_category,
            k.source_cluster,
            k.target_cluster,
            r.page_size,
            hex(&r.next_page_token)
        ));
        q.reads += 1;
        let ids = match q.reads {
            1 => return Err(Status::unavailable("later")),
            2 => 0..3,
            3 => 3..5,
            _ => panic!("read beyond maximum"),
        };
        Ok(Response::new(HistoryPage {
            dlq_tasks: ids
                .map(|id| HistoryDlqTask {
                    metadata: Some(HistoryDlqTaskMetadata { message_id: id }),
                    payload: Some(HistoryTask {
                        shard_id: 1 + (id % 2) as i32,
                        blob: Some(DataBlob {
                            encoding_type: 1,
                            data: vec![id as u8, 255].into(),
                        }),
                    }),
                })
                .collect(),
            next_page_token: vec![0, 255, 128].into(),
        }))
    }
    async fn delete_dlq_tasks(
        &self,
        req: Request<DeleteDlqTasksRequest>,
    ) -> Result<Response<DeleteDlqTasksResponse>, Status> {
        let r = req.into_inner();
        let k = r.dlq_key.unwrap();
        let mut q = self.trace();
        if q.lost {
            let (through, acknowledged, writes) = if q.deletes < 2 { (2, 3, 4) } else { (3, 4, 5) };
            assert_eq!(
                r.inclusive_max_task_metadata.as_ref().unwrap().message_id,
                through
            );
            assert_eq!((q.acknowledged, q.committed.len()), (acknowledged, writes));
        }
        q.lines.push(format!(
            "delete {} {} {} through={}",
            k.task_category,
            k.source_cluster,
            k.target_cluster,
            r.inclusive_max_task_metadata.unwrap().message_id
        ));
        q.deletes += 1;
        if q.deletes == 1 {
            if q.lost {
                q.lines.push("deleted 3 reply lost".into());
            }
            return Err(Status::unavailable("retry delete"));
        }
        if q.lost && q.deletes == 2 {
            q.lines.push("delete replay 0".into());
            return Ok(Response::new(DeleteDlqTasksResponse::default()));
        }
        Ok(Response::new(DeleteDlqTasksResponse {
            messages_deleted: 1,
        }))
    }
}
#[tonic::async_trait]
impl AdminService for Queue {
    async fn add_tasks(
        &self,
        req: Request<AddTasksRequest>,
    ) -> Result<Response<AddTasksResponse>, Status> {
        let r = req.into_inner();
        let mut row = format!("shard {}", r.shard_id);
        for task in r.tasks {
            let b = task.blob.unwrap();
            row.push_str(&format!(
                " {}/{}/{}",
                task.category_id,
                b.encoding_type,
                hex(&b.data)
            ));
        }
        let mut q = self.trace();
        if q.lost {
            q.committed.push(row.clone());
            if q.dials == 1 && q.shards.len() == 1 {
                assert_eq!(q.deletes, 0);
                q.lines.push("committed 2/2 replies 1/2".into());
                return Err(Status::unavailable("lost reply"));
            }
            q.acknowledged += 1;
        }
        q.shards.push(row);
        if q.dials == 1 && q.shards.len() == 2 {
            if q.permanent {
                return Err(Status::not_found("unknown shard"));
            }
            q.lines.push("partial 1/2 retry".into());
            return Err(Status::unavailable("partial"));
        }
        if (q.dials == 2 && q.shards.len() == 2) || q.dials == 3 {
            let mut rows = std::mem::take(&mut q.shards);
            rows.sort();
            q.lines.extend(rows);
        }
        Ok(Response::new(AddTasksResponse::default()))
    }
}
struct Offline;
#[async_trait::async_trait]
impl HistoryPages for Offline {
    fn has_next(&self) -> bool {
        false
    }
    async fn next(&mut self) -> Result<Vec<h::HistoryEvent>, String> {
        panic!("unexpected history page")
    }
    async fn restart(&mut self) -> Result<(), String> {
        panic!("unexpected history restart")
    }
}
#[async_trait::async_trait]
impl Responder for Offline {
    async fn heartbeat(&self, _: RespondWorkflowTaskCompletedRequest) -> Result<Heartbeat, String> {
        panic!("unexpected heartbeat")
    }
}

fn registries(q: &Arc<Queue>, key: &Key) -> (&'static str, Arc<Registry>, Registry) {
    let admin = q.clone();
    let source: Dial = Arc::new(move |cluster| {
        assert_eq!(cluster, "from");
        let mut trace = admin.trace();
        trace.dials += 1;
        trace.lines.push(format!("dial {cluster}"));
        trace.shards.clear();
        Ok(admin.clone())
    });
    let decoy: Dial = Arc::new(|_| panic!("dialed target Admin"));
    let mut routes = std::collections::BTreeMap::from([("to".into(), decoy)]);
    let mut default = Registry::new();
    default.run_activities_as(CallerInfo::new("", caller_type::BACKGROUND_HIGH, ""));
    assert!(register_routed(&mut default, key.clone(), "to", q.clone(), &routes).is_err());
    routes.insert("from".into(), source);
    assert!(register_routed(&mut default, key.clone(), "from", q.clone(), &routes).is_err());
    assert_eq!(
        default.workflow_names().count() + default.activity_names().count(),
        0
    );
    let (queue, dedicated) =
        register_routed(&mut default, key.clone(), "to", q.clone(), &routes).unwrap();
    assert!(register_routed(&mut default, key.clone(), "to", q.clone(), &routes).is_err());
    (queue, Arc::new(default), dedicated)
}

async fn compare(compat: bool, permanent: bool, lost: bool, sql: Option<&str>) -> Vec<String> {
    let mut timings = vec![];
    let purge = sql == Some("purge");
    let mut journal = sql.and_then(|_| replacement::Journal::load());
    let two_pages = journal.is_some() && !purge;
    let q = Arc::new(Queue(
        Mutex::new(Trace {
            permanent,
            lost,
            ..Default::default()
        }),
        if compat {
            caller_type::BACKGROUND_HIGH
        } else {
            caller_type::PREEMPTABLE
        },
    ));
    let mut scope_key = key();
    if lost {
        scope_key.task_category_id = 3;
    }
    let (queue, default, dedicated) = registries(&q, &scope_key);
    assert_eq!(
        default.workflow_names().collect::<Vec<_>>(),
        [WORKFLOW_TYPE]
    );
    assert_eq!(dedicated.workflow_names().count(), 0);
    for registry in [default.as_ref(), &dedicated] {
        assert_eq!(registry.activity_names().count(), 3);
        for name in ACTIVITY_NAMES {
            for field in 0..3 {
                let mut params = merge_params();
                params.key = scope_key.clone();
                match field {
                    0 => params.key.source_cluster.push('x'),
                    1 => params.key.target_cluster.push('x'),
                    _ => params.key.task_category_id += 1,
                }
                let mut ctx = context();
                ctx.info.activity_type = name.into();
                let err = registry
                    .dispatch_for_test(ctx, Some(value::single(value::json(&params))))
                    .await
                    .unwrap()
                    .unwrap_err();
                assert!(!err.is_retryable(&[]));
            }
        }
    }
    assert!(q.0.lock().unwrap().lines.is_empty());
    let handlers = if compat { default.as_ref() } else { &dedicated };
    let params = WorkflowParams {
        workflow_type: if purge { TYPE_DELETE } else { TYPE_MERGE }.into(),
        delete_params: DeleteParams {
            key: scope_key.clone(),
            max_message_id: 2,
        },
        merge_params: MergeParams {
            key: scope_key.clone(),
            max_message_id: if sql.is_some() && !two_pages { 2 } else { 3 },
            batch_size: 3,
        },
    };
    let ty = WorkflowType {
        name: WORKFLOW_TYPE.into(),
    };
    let mut run = Run::new(default.clone(), Default::default());
    let mut previous = 0;
    let mut events = vec![];
    let mut id = 0;
    let mut event = |kind: T, attrs: E| {
        id += 1;
        h::HistoryEvent {
            event_id: id,
            event_type: kind as i32,
            attributes: Some(attrs),
            ..Default::default()
        }
    };
    events.push(event(
        T::WorkflowExecutionStarted,
        E::WorkflowExecutionStartedEventAttributes(h::WorkflowExecutionStartedEventAttributes {
            workflow_type: Some(ty.clone()),
            task_queue: Some(TaskQueue {
                name: DEFAULT_WORKER_TASK_QUEUE.into(),
                ..Default::default()
            }),
            input: Some(value::single(value::json(&params))),
            ..Default::default()
        }),
    ));
    for step in 0..=6 {
        let schedule = event(
            T::WorkflowTaskScheduled,
            E::WorkflowTaskScheduledEventAttributes(Default::default()),
        );
        let started = event(
            T::WorkflowTaskStarted,
            E::WorkflowTaskStartedEventAttributes(h::WorkflowTaskStartedEventAttributes {
                scheduled_event_id: schedule.event_id,
                ..Default::default()
            }),
        );
        let started_event_id = started.event_id;
        events.extend([schedule, started]);
        let mut response = PollWorkflowTaskQueueResponse {
            workflow_type: Some(ty.clone()),
            previous_started_event_id: previous,
            started_event_id,
            history: Some(h::History {
                events: if lost {
                    events.clone()
                } else {
                    std::mem::take(&mut events)
                },
            }),
            ..Default::default()
        };
        response.queries.insert(
            "progress".into(),
            WorkflowQuery {
                query_type: PROGRESS_QUERY.into(),
                ..Default::default()
            },
        );
        let mut task = WorkflowTask {
            response,
            pages: Box::new(Offline),
        };
        if lost {
            run = Run::new(registries(&q, &scope_key).1, Default::default());
        }
        let Some(Completion::Task(reply)) = run.process(&mut task, &Offline).await.unwrap() else {
            panic!("no workflow response")
        };
        previous = started_event_id;
        let progress: Progress = value::from_json(value::first(
            reply.query_results["progress"].answer.as_ref(),
        ))
        .unwrap();
        assert_eq!(
            progress.number_of_messages_processed,
            [0, 0, 0, 3, 3, 3, 4][step]
        );
        assert_eq!(reply.commands.len(), 1);
        let command = reply.commands[0].attributes.as_ref().unwrap();
        if permanent && step == 2 {
            assert!(matches!(
                command,
                C::FailWorkflowExecutionCommandAttributes(_)
            ));
            let trace = q.0.lock().unwrap();
            assert_eq!((trace.dials, trace.deletes), (1, 0));
            let mut lines = trace.lines.clone();
            lines.push(format!(
                "failed {INVALID_REQUEST} deletes={} count={}",
                trace.deletes, progress.number_of_messages_processed
            ));
            return lines;
        }
        if step
            == if purge {
                1
            } else if sql.is_some() && !two_pages {
                3
            } else {
                6
            }
        {
            assert!(matches!(
                command,
                C::CompleteWorkflowExecutionCommandAttributes(_)
            ));
            if let Some(mode) = sql {
                assert_eq!(progress.dlq_key, scope_key);
                assert_eq!(
                    progress.last_processed_message_id,
                    if two_pages { 3 } else { 2 }
                );
                if let Some(j) = journal {
                    j.finish(&progress, true);
                    return timings;
                }
                timings.push(format!(
                    "{mode} last={} count={}",
                    progress.last_processed_message_id, progress.number_of_messages_processed
                ));
                return timings;
            }
            q.0.lock().unwrap().lines.push(format!(
                "complete last={} count={}",
                progress.last_processed_message_id, progress.number_of_messages_processed
            ));
            break;
        }
        let C::ScheduleActivityTaskCommandAttributes(a) = command else {
            panic!("unexpected command {command:?}")
        };
        assert_eq!(a.task_queue.as_ref().unwrap().name, queue);
        let policy = a.retry_policy.as_ref().unwrap();
        assert_eq!(policy.maximum_attempts, 10);
        let mut ctx = context();
        ctx.info.activity_type = a.activity_type.as_ref().unwrap().name.clone();
        ctx.info.task_queue = if compat {
            DEFAULT_WORKER_TASK_QUEUE
        } else {
            queue
        }
        .into();
        let result = if let Some(mode) = sql {
            let Some(output) = replacement::dispatch(
                mode,
                &mut ctx,
                a.input.as_ref().unwrap(),
                policy,
                &mut timings,
                &mut journal,
            ) else {
                journal.unwrap().finish(&progress, false);
                return timings;
            };
            Ok(output)
        } else {
            loop {
                let fresh;
                let handlers = if lost {
                    fresh = registries(&q, &scope_key);
                    if compat { fresh.1.as_ref() } else { &fresh.2 }
                } else {
                    handlers
                };
                match handlers
                    .dispatch_for_test(ctx.clone(), a.input.clone())
                    .await
                    .unwrap()
                {
                    Ok(output) => break Ok(output),
                    Err(err) if !err.is_retryable(&[]) => {
                        assert!(permanent && step == 1);
                        assert_eq!(err.application_info().unwrap().r#type, INVALID_REQUEST);
                        break Err(err);
                    }
                    Err(err) => {
                        assert!(
                            err.is_retryable(&[]) && ctx.info.attempt < policy.maximum_attempts,
                            "{err:?}"
                        );
                        ctx.info.attempt += 1;
                    }
                }
            }
        };
        events.push(event(
            T::WorkflowTaskCompleted,
            E::WorkflowTaskCompletedEventAttributes(Default::default()),
        ));
        let scheduled = event(
            T::ActivityTaskScheduled,
            E::ActivityTaskScheduledEventAttributes(h::ActivityTaskScheduledEventAttributes {
                activity_id: a.activity_id.clone(),
                activity_type: a.activity_type.clone(),
                ..Default::default()
            }),
        );
        let scheduled_event_id = scheduled.event_id;
        events.push(scheduled);
        events.push(event(
            T::ActivityTaskStarted,
            E::ActivityTaskStartedEventAttributes(h::ActivityTaskStartedEventAttributes {
                scheduled_event_id,
                attempt: ctx.info.attempt,
                ..Default::default()
            }),
        ));
        events.push(match result {
            Ok(result) => event(
                T::ActivityTaskCompleted,
                E::ActivityTaskCompletedEventAttributes(h::ActivityTaskCompletedEventAttributes {
                    scheduled_event_id,
                    started_event_id: scheduled_event_id + 1,
                    result,
                    ..Default::default()
                }),
            ),
            Err(err) => event(
                T::ActivityTaskFailed,
                E::ActivityTaskFailedEventAttributes(h::ActivityTaskFailedEventAttributes {
                    scheduled_event_id,
                    started_event_id: scheduled_event_id + 1,
                    retry_state:
                        temporal_proto::temporal::api::enums::v1::RetryState::NonRetryableFailure
                            as i32,
                    failure: Some(err.into()),
                    ..Default::default()
                }),
            ),
        });
    }
    let mut lines = q.0.lock().unwrap().lines.clone();
    if lost {
        let mut writes = q.0.lock().unwrap().committed.clone();
        writes.sort();
        assert_eq!(writes.len(), 5);
        assert_eq!(writes[0], writes[1]);
        assert_eq!(writes[2], writes[3]);
        lines.extend(writes);
        return lines;
    }
    for json in [r#""AP+A""#, "null", "[0,255,128]"] {
        let mut token = value::json(&0);
        token.data = json.as_bytes().to_vec().into();
        let services = failing([]);
        let input = payload::payloads([value::json(&merge_params()), token]);
        super::dlq(&services)
            .read(&context(), Some(&input))
            .await
            .unwrap();
        lines.push(format!(
            "cursor {}",
            hex(&services.reads.lock().unwrap()[0].next_page_token)
        ));
    }
    lines
}
#[tokio::test]
async fn isolated_dlq_activities() {
    let mut lines = Vec::new();
    for (permanent, lost) in [(false, false), (true, false), (false, true)] {
        let dedicated = compare(false, permanent, lost, None).await;
        assert_eq!(dedicated, compare(true, permanent, lost, None).await);
        lines.extend(dedicated);
    }
    if let Some(dir) = std::env::var_os("QUEUE_RESULTS") {
        std::fs::write(
            std::path::PathBuf::from(dir).join("rust.txt"),
            lines.join("\n") + "\n",
        )
        .unwrap();
    }
}
