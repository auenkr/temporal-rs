package scenarios

import (
 "context"
 "encoding/hex"
 "fmt"
 "time"

 "github.com/google/uuid"
 common "go.temporal.io/api/common/v1"
 enums "go.temporal.io/api/enums/v1"
 tq "go.temporal.io/api/taskqueue/v1"
 wf "go.temporal.io/api/workflowservice/v1"
 "go.temporal.io/sdk/converter"
 persistence "go.temporal.io/server/api/persistence/v1"
 "google.golang.org/protobuf/proto"
 "google.golang.org/protobuf/types/known/durationpb"
)

func (w *HistoryTimeWrites) deadlines(ctx context.Context,e *Env,create bool) error {
 svc:=e.Client.WorkflowService()
 for _,tc:=range []struct{id string; run,execution,forward time.Duration; attempts int32; parts int}{
 {"timeout-exhaust",2*time.Minute,20*time.Minute,30*time.Minute,2,2},
 {"timeout-deadline",2*time.Minute,4*time.Minute,30*time.Minute,4,2},
 {"timeout-no-room",2*time.Minute,150*time.Second,30*time.Minute,4,1},
 {"timeout-takeover",5*time.Minute,20*time.Minute,7*time.Minute,4,2},
 } {
 id:=tc.id
 live:=id=="timeout-takeover"
 if create {
 input,err:=converter.GetDefaultDataConverter().ToPayloads(time.Hour); if err!=nil{return err}
 req:=&wf.StartWorkflowExecutionRequest{Namespace:e.Namespace,WorkflowId:id,RequestId:uuid.NewString(),WorkflowType:&common.WorkflowType{Name:"timerWorkflow"},Input:input,TaskQueue:&tq.TaskQueue{Name:taskQueue},WorkflowRunTimeout:durationpb.New(tc.run),WorkflowExecutionTimeout:durationpb.New(tc.execution),WorkflowTaskTimeout:durationpb.New(10*time.Second),RetryPolicy:&common.RetryPolicy{InitialInterval:durationpb.New(time.Minute),BackoffCoefficient:1,MaximumAttempts:tc.attempts},TimeSkippingConfig:&common.TimeSkippingConfig{Enabled:true,FastForwardConfig:&common.FastForwardConfig{Id:"forward",Duration:durationpb.New(tc.forward)}}}
 if live {req.WorkflowType.Name="waitWorkflow";req.Input=nil}
 start,err:=svc.StartWorkflowExecution(ctx,req);if err!=nil{return fmt.Errorf("start %s: %w",id,err)};w.runs[id]=start.RunId
 }
 var target *common.TimeSkippingFastForwardInfo
 if err:=eventually(ctx,20*time.Second,func()error{
 r,err:=svc.PollWorkflowExecutionTimeSkipping(ctx,&wf.PollWorkflowExecutionTimeSkippingRequest{Namespace:e.Namespace,WorkflowExecution:&common.WorkflowExecution{WorkflowId:id},FastForwardId:"forward"});if err!=nil{return err}
 target=r.GetFastForwardInfo();fmt.Println("POLL",id,r)
 if target==nil || target.HasCompleted!=live || (!live && r.GetFastForwardPollingResult()!=enums.FAST_FORWARD_POLLING_RESULT_FAST_FORWARD_FAILED){return fmt.Errorf("%s poll %v",id,r)};return nil
 });err!=nil{return err}
 run:=w.runs[id];var total time.Duration;var count int32
 for part:=0;part<tc.parts;part++ {
 if _,err:=uuid.Parse(run);err!=nil{return fmt.Errorf("%s link: %w",id,err)}
 row,err:=chainSQL(ctx,id,fmt.Sprintf(`SELECT encode(data,'hex') FROM executions WHERE workflow_id=:'wid' AND run_id=uuid_send('%s'::uuid);`,run));if err!=nil{return err}
 if !create && row!=w.rows[run]{return fmt.Errorf("%s changed on restart",id)};w.rows[run]=row
 data,err:=hex.DecodeString(row);if err!=nil{return err};var stored persistence.WorkflowExecutionInfo;if err:=proto.Unmarshal(data,&stored);err!=nil{return err}
 ts:=stored.GetTimeSkippingInfo();desc,err:=e.Client.DescribeWorkflowExecution(ctx,id,run);if err!=nil{return err};view:=desc.GetWorkflowExtendedInfo().GetTimeSkippingInfo()
 h,err:=svc.GetWorkflowExecutionHistory(ctx,&wf.GetWorkflowExecutionHistoryRequest{Namespace:e.Namespace,Execution:&common.WorkflowExecution{WorkflowId:id,RunId:run}});if err!=nil{return err};events:=h.GetHistory().GetEvents();if len(events)==0{return fmt.Errorf("empty %s",id)}
 fmt.Println("STATE",id,part,stored.WorkflowRunExpirationTime,stored.WorkflowExecutionExpirationTime,ts,view)
 var types []enums.EventType
 for _,ev:=range events{types=append(types,ev.EventType);fmt.Println("EVENT",id,ev);if a:=ev.GetWorkflowExecutionTimeSkippingTransitionedEventAttributes();a!=nil{count++;total+=a.TargetTime.AsTime().Sub(ev.EventTime.AsTime())}}
 last:=events[len(events)-1].GetWorkflowExecutionTimedOutEventAttributes()
 fmt.Println("TIME_DEADLINE",id,part,count,types,last.GetRetryState())
 if count!=ts.GetSessionSkipCount() || total!=ts.GetAccumulatedSkippedDuration().AsDuration(){return fmt.Errorf("%s skips",id)}
 if part+1<tc.parts {run=last.GetNewExecutionRunId()} else if live {w.runs[id+"-next"]=run}
 }
 }
 return nil
}
