
use async_trait::async_trait;
use prost::Message;
use temporal_proto::temporal::api::{
    command::v1::command::Attributes as Command,
    common::v1::{WorkflowExecution, WorkflowType},
    enums::v1::EventType,
    history::v1::{history_event::Attributes as Event, *},
    taskqueue::v1::TaskQueue,
    workflowservice::v1::{PollWorkflowTaskQueueResponse, RespondWorkflowTaskCompletedRequest},
};
use std::sync::{Arc,Mutex};
use serde_json::{Value,json};
use temporal_worker::delete_namespace::{contract::*,reclaim};
use temporal_workflow::{Completion,Heartbeat,HistoryPages,Registry,Responder,Run,WorkflowTask,replay,value};

fn registry(count:Option<i64>, trace:Arc<Mutex<Vec<String>>>) -> Arc<Registry>{
 let mut registry=Registry::new();
 registry.workflow(RECLAIM_WORKFLOW, |ctx,input|async move {
 let params: ReclaimResourcesParams=value::from_json(value::first(input.as_ref())).unwrap();
 let result=reclaim::run(&ctx,params).await?;
 Ok(Some(value::single(value::json(&result))))
 });
 if let Some(count)=count{
 for name in ["GetNamespaceCacheRefreshInterval","CountExecutionsAdvVisibilityActivity","DeleteNamespaceActivity"]{
 let log=trace.clone();
 registry.activity(name,move|_,args|{
 let log=log.clone();
 async move{
 log.lock().unwrap().push(name.into());
 if name=="GetNamespaceCacheRefreshInterval"{
 return Ok(Some(value::single(value::json(&3_000_000_000i64))));
 }
 let args:Vec<String>=args.unwrap().payloads.iter().map(|p|value::from_json(Some(p)).unwrap()).collect();
 assert_eq!(args,["fixture-id","retired"]);
 Ok((name=="CountExecutionsAdvVisibilityActivity").then(||value::single(value::json(&count))))
 }
 });
 }
 }
 Arc::new(registry)
}
struct Offline;

#[async_trait]
impl HistoryPages for Offline {
    fn has_next(&self) -> bool {
        false
    }
    async fn next(&mut self) -> Result<Vec<HistoryEvent>, String> {
        panic!("no pages")
    }
    async fn restart(&mut self) -> Result<(), String> {
        panic!("no restart")
    }
}

#[async_trait]
impl Responder for Offline {
    async fn heartbeat(&self, _: RespondWorkflowTaskCompletedRequest) -> Result<Heartbeat, String> {
        panic!("no server")
    }
}

fn append(history: &mut History, kind: EventType, attributes: Event) {
    history.events.push(HistoryEvent {
        event_id: history.events.len() as i64 + 1,
        event_type: kind as i32,
        event_time: Some(prost_types::Timestamp::from(std::time::SystemTime::now())),
        attributes: Some(attributes),
        ..Default::default()
    });
}

fn first_task(input:&Value) -> (WorkflowTask, History, WorkflowExecution) {
    let workflow_type = WorkflowType {
        name: RECLAIM_WORKFLOW.into(),
    };
    let execution = WorkflowExecution {
        workflow_id: "fixture".into(),
        run_id: "run".into(),
    };
    let mut history = History::default();
    append(
        &mut history,
        EventType::WorkflowExecutionStarted,
        Event::WorkflowExecutionStartedEventAttributes(WorkflowExecutionStartedEventAttributes {
            workflow_type: Some(workflow_type.clone()),
            task_queue: Some(TaskQueue {
                name: "fixture".into(),
                ..Default::default()
            }),
            workflow_task_timeout: Some(prost_types::Duration {
                seconds: 10,
                nanos: 0,
            }),
            input:Some(value::single(value::json(input))),
            original_execution_run_id: "run".into(),
            ..Default::default()
        }),
    );
    append(
        &mut history,
        EventType::WorkflowTaskScheduled,
        Event::WorkflowTaskScheduledEventAttributes(Default::default()),
    );
    append(
        &mut history,
        EventType::WorkflowTaskStarted,
        Event::WorkflowTaskStartedEventAttributes(WorkflowTaskStartedEventAttributes {
            scheduled_event_id: 2,
            ..Default::default()
        }),
    );
    let task = WorkflowTask {
        response: PollWorkflowTaskQueueResponse {
            workflow_type: Some(workflow_type),
            workflow_execution: Some(execution.clone()),
            started_event_id: 3,
            attempt: 1,
            history: Some(history.clone()),
            ..Default::default()
        },
        pages: Box::new(Offline),
    };
    (task, history, execution)
}

macro_rules! event {
 ($h:expr,$kind:ident,$attr:ident,$($field:ident:$v:expr),* $(,)?) => {
 append($h,EventType::$kind,Event::$attr($attr{$($field:$v,)* ..Default::default()}))
 };
}

#[tokio::test]
async fn compare_and_replay(){
 let dir=std::env::var_os("RECLAIM_DIR").map(std::path::PathBuf::from);
 for case in ["empty","populated","delay"]{
 let count=if case=="empty"{0}else{5};
 let delay=if case=="delay"{7}else{0};
 let params=ReclaimResourcesParams{namespace:"retired".into(),namespace_id:"fixture-id".into(),namespace_delete_delay:delay*1_000_000_000,..Default::default()};
 let input=json!(params);
 let oracle=dir.as_ref().map(|d|serde_json::from_slice::<Value>(&std::fs::read(d.join(format!("{case}.json"))).unwrap()).unwrap());
 if let Some(o)=&oracle {assert_eq!(input,o["input"]);}
 let log=Arc::new(Mutex::new(Vec::new()));
 let mut run=Run::new(registry(Some(count),log.clone()),Default::default());
 let (mut task,mut history,execution)=first_task(&input);
 let mut trace=Vec::new();
 for _ in 0..8 {
 let started=task.response.started_event_id;
 let Some(Completion::Task(req))=run.process(&mut task,&Offline).await.unwrap() else {panic!("missing completion")};
 let completed=started+1;
 event!(&mut history,WorkflowTaskCompleted,WorkflowTaskCompletedEventAttributes,scheduled_event_id:started-1,started_event_id:started,sdk_metadata:req.sdk_metadata);
 let mut done=false;
 for command in req.commands{
 let id=history.events.len() as i64+1;
 match command.attributes.unwrap(){
 Command::RecordMarkerCommandAttributes(m)=>{
 trace.push(m.marker_name.clone());
 event!(&mut history,MarkerRecorded,MarkerRecordedEventAttributes,marker_name:m.marker_name,details:m.details,failure:m.failure,workflow_task_completed_event_id:completed);
 }
 Command::UpsertWorkflowSearchAttributesCommandAttributes(a)=>{
 trace.push("upsert".into());
 event!(&mut history,UpsertWorkflowSearchAttributes,UpsertWorkflowSearchAttributesEventAttributes,search_attributes:a.search_attributes,workflow_task_completed_event_id:completed);
 }
 Command::StartTimerCommandAttributes(a)=>{
 let seconds=a.start_to_fire_timeout.as_ref().unwrap().seconds;
 trace.push(format!("timer:{seconds}"));
 event!(&mut history,TimerStarted,TimerStartedEventAttributes,timer_id:a.timer_id.clone(),start_to_fire_timeout:a.start_to_fire_timeout,workflow_task_completed_event_id:completed);
 event!(&mut history,TimerFired,TimerFiredEventAttributes,timer_id:a.timer_id,started_event_id:id);
 }
 Command::StartChildWorkflowExecutionCommandAttributes(a)=>{
 trace.push("child".into());
 assert_eq!(a.workflow_id,format!("{}/retired",reclaim::DELETE_EXECUTIONS));
 assert_eq!(a.workflow_type.as_ref().unwrap().name,reclaim::DELETE_EXECUTIONS);
 let retry=a.retry_policy.as_ref().unwrap();
 assert_eq!(retry.initial_interval.as_ref().unwrap().seconds,1);
 assert_eq!(retry.maximum_interval.as_ref().unwrap().seconds,10);
 let child:Value=value::from_json(value::first(a.input.as_ref())).unwrap();
 assert_eq!(child["TotalExecutionsCount"],5);
 assert!(child.get("NamespaceDeleteDelay").is_none());
 if let Some(o)=&oracle{assert_eq!(child,o["child"]);}
 let exec=WorkflowExecution{workflow_id:a.workflow_id.clone(),run_id:"child".into()};
 event!(&mut history,StartChildWorkflowExecutionInitiated,StartChildWorkflowExecutionInitiatedEventAttributes,workflow_id:a.workflow_id,workflow_type:a.workflow_type.clone(),input:a.input,task_queue:a.task_queue,retry_policy:a.retry_policy,workflow_task_completed_event_id:completed);
 event!(&mut history,ChildWorkflowExecutionStarted,ChildWorkflowExecutionStartedEventAttributes,initiated_event_id:id,workflow_execution:Some(exec.clone()),workflow_type:a.workflow_type.clone());
 event!(&mut history,ChildWorkflowExecutionCompleted,ChildWorkflowExecutionCompletedEventAttributes,initiated_event_id:id,started_event_id:id+1,workflow_execution:Some(exec),workflow_type:a.workflow_type,result:Some(value::single(value::json(&json!({"SuccessCount":4,"ErrorCount":1})))));
 }
 Command::ScheduleActivityTaskCommandAttributes(a)=>{
 trace.push("ensure".into());
 assert_eq!(a.activity_type.as_ref().unwrap().name,"EnsureNoExecutionsAdvVisibilityActivity");
 assert_eq!(a.task_queue.as_ref().unwrap().name,"temporal-sys-delete-namespace-activity-tq");
 assert_eq!(a.start_to_close_timeout.as_ref().unwrap().seconds,30);
 assert_eq!(a.schedule_to_close_timeout.as_ref().unwrap().seconds,36000);
 let retry=a.retry_policy.as_ref().unwrap();
 assert_eq!(retry.maximum_interval.as_ref().unwrap().seconds,120);
 assert_eq!(retry.backoff_coefficient,2.0);
 let args:Vec<Value>=a.input.as_ref().unwrap().payloads.iter().map(|p|value::from_json(Some(p)).unwrap()).collect();
 assert_eq!(json!(args),json!(["fixture-id","retired",1]));
 event!(&mut history,ActivityTaskScheduled,ActivityTaskScheduledEventAttributes,activity_id:a.activity_id,activity_type:a.activity_type,input:a.input,task_queue:a.task_queue,retry_policy:a.retry_policy,workflow_task_completed_event_id:completed);
 event!(&mut history,ActivityTaskStarted,ActivityTaskStartedEventAttributes,scheduled_event_id:id);
 event!(&mut history,ActivityTaskCompleted,ActivityTaskCompletedEventAttributes,scheduled_event_id:id,started_event_id:id+1);
 }
 Command::CompleteWorkflowExecutionCommandAttributes(a)=>{
 let result:Value=value::from_json(value::first(a.result.as_ref())).unwrap();
 assert_eq!(result["NamespaceDeleted"],true);
 if let Some(o)=&oracle{assert_eq!(result,o["result"]);}
 trace.push("done".into());
 event!(&mut history,WorkflowExecutionCompleted,WorkflowExecutionCompletedEventAttributes,result:a.result,workflow_task_completed_event_id:completed);
 done=true;
 }
 other=>panic!("unexpected command {other:?}"),
 }
 }
 if done {break;}
 let scheduled=history.events.len() as i64+1;
 event!(&mut history,WorkflowTaskScheduled,WorkflowTaskScheduledEventAttributes,);
 event!(&mut history,WorkflowTaskStarted,WorkflowTaskStartedEventAttributes,scheduled_event_id:scheduled);
 task.response.history=Some(History{events:history.events[started as usize..].to_vec()});
 task.response.previous_started_event_id=started;
 task.response.started_event_id=scheduled+1;
 }
 println!("{case} {trace:?}");
 let mut expected=vec!["Version","upsert","LocalActivity","timer:5","Version","upsert","LocalActivity"];
 if count!=0 {expected.extend(["child","ensure"]);}
 if delay!=0 {expected.push("timer:7");}
 expected.extend(["LocalActivity","done"]);
 assert_eq!(trace,expected);
 assert_eq!(*log.lock().unwrap(),["GetNamespaceCacheRefreshInterval","CountExecutionsAdvVisibilityActivity","DeleteNamespaceActivity"]);
 if let Some(d)=&dir{std::fs::write(d.join(format!("{case}.pb")),history.encode_to_vec()).unwrap();}
 replay(registry(None,log),"fixture",execution,history).await.unwrap();
 }
}
