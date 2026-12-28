package deletenamespace

import (
    "context"
    "encoding/json"
    "fmt"
    "net"
    "os"
    "path/filepath"
    "sync"
    "testing"
    "time"

    "github.com/stretchr/testify/require"
    common "go.temporal.io/api/common/v1"
    enums "go.temporal.io/api/enums/v1"
    failure "go.temporal.io/api/failure/v1"
    h "go.temporal.io/api/history/v1"
    ns "go.temporal.io/api/namespace/v1"
    tq "go.temporal.io/api/taskqueue/v1"
    ws "go.temporal.io/api/workflowservice/v1"
    "go.temporal.io/sdk/client"
    "go.temporal.io/sdk/converter"
    "go.temporal.io/sdk/temporal"
    "go.temporal.io/sdk/worker"
    "go.temporal.io/sdk/workflow"
    "go.temporal.io/server/common/log"
    "go.temporal.io/server/common/namespace"
    "go.temporal.io/server/service/worker/deletenamespace/deleteexecutions"
    "go.temporal.io/server/service/worker/deletenamespace/reclaimresources"
    "google.golang.org/grpc"
    "google.golang.org/protobuf/proto"
    "google.golang.org/protobuf/types/known/durationpb"
    "google.golang.org/protobuf/types/known/timestamppb"
)

const queue = "fixture"
const deleted = "resolved-deleted-abcde"
var parentCases=[]string{"defaults","pages","cap","rename-error"}

func parentFile(name string) string {return filepath.Join(os.Getenv("PARENT_DIR"),name)}
func saveParent(t *testing.T, name string,msg proto.Message){
    raw,err:=proto.Marshal(msg)
    require.NoError(t,err)
    require.NoError(t,os.WriteFile(parentFile(name),raw,0600))
}
func readParent(t *testing.T, name string,msg proto.Message){
    raw,err:=os.ReadFile(parentFile(name))
    require.NoError(t,err)
    require.NoError(t,proto.Unmarshal(raw,msg))
}

type parentService struct{
    ws.UnimplementedWorkflowServiceServer
    tasks chan *ws.PollWorkflowTaskQueueResponse
    done chan *ws.RespondWorkflowTaskCompletedRequest
    failed chan string
}
func (*parentService) GetSystemInfo(context.Context,*ws.GetSystemInfoRequest)(*ws.GetSystemInfoResponse,error){
    return &ws.GetSystemInfoResponse{Capabilities:&ws.GetSystemInfoResponse_Capabilities{SdkMetadata:true}},nil
}
func (*parentService) DescribeNamespace(context.Context,*ws.DescribeNamespaceRequest)(*ws.DescribeNamespaceResponse,error){
    return &ws.DescribeNamespaceResponse{NamespaceInfo:&ns.NamespaceInfo{Name:queue,State:enums.NAMESPACE_STATE_REGISTERED}},nil
}
func (s *parentService) PollWorkflowTaskQueue(ctx context.Context,r *ws.PollWorkflowTaskQueueRequest)(*ws.PollWorkflowTaskQueueResponse,error){
    if r.TaskQueue.Name==queue{
        select{case task:=<-s.tasks:return task,nil;case <-ctx.Done():return nil,ctx.Err()}
    }
    <-ctx.Done()
    return nil,ctx.Err()
}
func (s *parentService) RespondWorkflowTaskCompleted(ctx context.Context,r *ws.RespondWorkflowTaskCompletedRequest)(*ws.RespondWorkflowTaskCompletedResponse,error){
    s.done<-r
    return &ws.RespondWorkflowTaskCompletedResponse{},nil
}
func (s *parentService) RespondWorkflowTaskFailed(ctx context.Context,r *ws.RespondWorkflowTaskFailedRequest)(*ws.RespondWorkflowTaskFailedResponse,error){
    s.failed<-r.String()
    return &ws.RespondWorkflowTaskFailedResponse{},nil
}

type parentMocks struct{
    mu sync.Mutex
    calls []string
    reject bool
}
func (m *parentMocks) record(label string){m.mu.Lock();defer m.mu.Unlock();m.calls=append(m.calls,label)}
func (m *parentMocks) GetNamespaceInfoActivity(_ context.Context,id namespace.ID,name namespace.Name)(getNamespaceInfoResult,error){
    m.record(fmt.Sprintf("get:%s:%s",id,name))
    return getNamespaceInfoResult{NamespaceID:"abcde123",Namespace:"resolved",CurrentCluster:"west",ActiveCluster:"west",Clusters:[]string{"west"},CanDeleteFromCurrentCluster:true},nil
}
func (m *parentMocks) ValidateProtectedNamespacesActivity(_ context.Context,n namespace.Name)error{m.record("protected:"+string(n));return nil}
func (m *parentMocks) ValidateNexusEndpointsActivity(_ context.Context,id namespace.ID,n namespace.Name)error{m.record(fmt.Sprintf("nexus:%s:%s",id,n));return nil}
func (m *parentMocks) MarkNamespaceDeletedActivity(_ context.Context,n namespace.Name)error{m.record("mark:"+string(n));return nil}
func (m *parentMocks) GenerateDeletedNamespaceNameActivity(_ context.Context,id namespace.ID,n namespace.Name)(namespace.Name,error){m.record(fmt.Sprintf("generate:%s:%s",id,n));return deleted,nil}
func (m *parentMocks) RenameNamespaceActivity(_ context.Context,id namespace.ID,n,next namespace.Name)error{
    m.record(fmt.Sprintf("rename:%s:%s:%s",id,n,next))
    if m.reject{return temporal.NewNonRetryableApplicationError("rename denied","Fixture",nil)}
    return nil
}
func ReclaimResourcesWorkflow(workflow.Context,reclaimresources.ReclaimResourcesParams)error{panic("child must never execute")}

func TestParentCommands(t *testing.T){
    require.Equal(t,"true",os.Getenv("GITHUB_ACTIONS"))
    for _,scenario:=range parentCases{
        t.Run(scenario,func(t *testing.T){
            service:=&parentService{tasks:make(chan *ws.PollWorkflowTaskQueueResponse,1),done:make(chan *ws.RespondWorkflowTaskCompletedRequest,1),failed:make(chan string,1)}
            listener,err:=net.Listen("tcp","127.0.0.1:0")
            require.NoError(t,err)
            server:=grpc.NewServer()
            ws.RegisterWorkflowServiceServer(server,service)
            go server.Serve(listener)
            defer server.Stop()
            cli,err:=client.Dial(client.Options{HostPort:listener.Addr().String(),Namespace:queue})
            require.NoError(t,err)
            defer cli.Close()
            w:=worker.New(cli,queue,worker.Options{LocalActivityWorkerOnly:true})
            w.RegisterWorkflowWithOptions(DeleteNamespaceWorkflow,workflow.RegisterOptions{Name:WorkflowName})
            w.RegisterWorkflowWithOptions(ReclaimResourcesWorkflow,workflow.RegisterOptions{Name:reclaimresources.WorkflowName})
            mocks:=&parentMocks{reject:scenario=="rename-error"}
            w.RegisterActivity(mocks)
            require.NoError(t,w.Start())
            defer w.Stop()
            params:=DeleteNamespaceWorkflowParams{Namespace:"original"}
            lookup:="get::original"
            if scenario=="pages"{
                params.Namespace=""
                params.NamespaceID="abcde123"
                lookup="get:abcde123:"
                params.NamespaceDeleteDelay=37*time.Second+17
                params.DeleteExecutionsConfig=deleteexecutions.DeleteExecutionsConfig{PageSize:12,PagesPerExecution:2,ConcurrentDeleteExecutionsActivities:900,DeleteActivityRPS:5}
            }
            if scenario=="cap"{
                params.DeleteExecutionsConfig=deleteexecutions.DeleteExecutionsConfig{PageSize:-1,PagesPerExecution:700,ConcurrentDeleteExecutionsActivities:500,DeleteActivityRPS:-1}
            }
            input,err:=converter.GetDefaultDataConverter().ToPayloads(params)
            require.NoError(t,err)
            typ:=&common.WorkflowType{Name:WorkflowName}
            exec:=&common.WorkflowExecution{WorkflowId:"parent",RunId:"11111111-2222-4333-8444-555555555555"}
            q:=&tq.TaskQueue{Name:queue,Kind:enums.TASK_QUEUE_KIND_NORMAL}
            hist:=&h.History{}
            start:=event(hist,enums.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED)
            start.Attributes=&h.HistoryEvent_WorkflowExecutionStartedEventAttributes{WorkflowExecutionStartedEventAttributes:&h.WorkflowExecutionStartedEventAttributes{WorkflowType:typ,TaskQueue:q,Input:input,OriginalExecutionRunId:exec.RunId,WorkflowTaskTimeout:durationpb.New(10*time.Second),WorkflowRunTimeout:durationpb.New(time.Hour),WorkflowExecutionTimeout:durationpb.New(2*time.Hour)}}
            schedule(hist)
            task:=&ws.PollWorkflowTaskQueueResponse{TaskToken:[]byte("fixture"),WorkflowExecution:exec,WorkflowType:typ,History:hist,StartedEventId:3,Attempt:1,WorkflowExecutionTaskQueue:q}
            saveParent(t,scenario+".task",task)
            service.tasks<-task
            select{
            case reply:=<-service.done:
                saveParent(t,scenario+".go",reply)
                mocks.mu.Lock()
                defer mocks.mu.Unlock()
                require.Equal(t,[]string{lookup,"protected:resolved","nexus:abcde123:resolved","mark:resolved","generate:abcde123:resolved","rename:abcde123:resolved:"+deleted},mocks.calls)
                t.Logf("last command %s",reply.Commands[len(reply.Commands)-1])
            case message:=<-service.failed:t.Fatal(message)
            case <-time.After(15*time.Second):t.Fatal("missing completion")
            }
        })
    }
}

func event(hist *h.History,kind enums.EventType)*h.HistoryEvent{
    e:=&h.HistoryEvent{EventId:int64(len(hist.Events)+1),EventType:kind,EventTime:timestamppb.Now()}
    hist.Events=append(hist.Events,e)
    return e
}
func schedule(hist *h.History){
    scheduled:=event(hist,enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED)
    scheduled.Attributes=&h.HistoryEvent_WorkflowTaskScheduledEventAttributes{WorkflowTaskScheduledEventAttributes:&h.WorkflowTaskScheduledEventAttributes{TaskQueue:&tq.TaskQueue{Name:queue},Attempt:1,StartToCloseTimeout:durationpb.New(10*time.Second)}}
    started:=event(hist,enums.EVENT_TYPE_WORKFLOW_TASK_STARTED)
    started.Attributes=&h.HistoryEvent_WorkflowTaskStartedEventAttributes{WorkflowTaskStartedEventAttributes:&h.WorkflowTaskStartedEventAttributes{ScheduledEventId:scheduled.EventId}}
}
func completeTask(hist *h.History)int64{
    e:=event(hist,enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED)
    e.Attributes=&h.HistoryEvent_WorkflowTaskCompletedEventAttributes{WorkflowTaskCompletedEventAttributes:&h.WorkflowTaskCompletedEventAttributes{ScheduledEventId:e.EventId-2,StartedEventId:e.EventId-1}}
    return e.EventId
}

func TestParentReplay(t *testing.T){
    for _,scenario:=range parentCases{
        t.Run(scenario,func(t *testing.T){
            var task ws.PollWorkflowTaskQueueResponse
            readParent(t,scenario+".task",&task)
            var control ws.RespondWorkflowTaskCompletedRequest
            readParent(t,scenario+".go",&control)
            for _,owner:=range []string{"go","rust"} {
                var reply ws.RespondWorkflowTaskCompletedRequest
                readParent(t,scenario+"."+owner,&reply)
                require.Len(t,reply.Commands,len(control.Commands))
                hist:=proto.Clone(task.History).(*h.History)
                completed:=completeTask(hist)
                var initiated int64
                var locals []string
                for index,command:=range reply.Commands{
                    require.Equal(t,control.Commands[index].CommandType,command.CommandType)
                    switch command.CommandType{
                    case enums.COMMAND_TYPE_RECORD_MARKER:
                        m:=command.GetRecordMarkerCommandAttributes()
                        if m.MarkerName=="LocalActivity"{
                            var data struct{ActivityType string}
                            require.NoError(t,converter.GetDefaultDataConverter().FromPayloads(m.Details["data"],&data))
                            locals=append(locals,data.ActivityType)
                        }
                        event(hist,enums.EVENT_TYPE_MARKER_RECORDED).Attributes=&h.HistoryEvent_MarkerRecordedEventAttributes{MarkerRecordedEventAttributes:&h.MarkerRecordedEventAttributes{MarkerName:m.MarkerName,Details:m.Details,Failure:m.Failure,WorkflowTaskCompletedEventId:completed}}
                    case enums.COMMAND_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES:
                        up:=command.GetUpsertWorkflowSearchAttributesCommandAttributes()
                        event(hist,enums.EVENT_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES).Attributes=&h.HistoryEvent_UpsertWorkflowSearchAttributesEventAttributes{UpsertWorkflowSearchAttributesEventAttributes:&h.UpsertWorkflowSearchAttributesEventAttributes{SearchAttributes:up.SearchAttributes,WorkflowTaskCompletedEventId:completed}}
                    case enums.COMMAND_TYPE_FAIL_WORKFLOW_EXECUTION:
                        require.Equal(t,"rename-error",scenario)
                        require.Equal(t,len(reply.Commands)-1,index)
                        event(hist,enums.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED).Attributes=&h.HistoryEvent_WorkflowExecutionFailedEventAttributes{WorkflowExecutionFailedEventAttributes:&h.WorkflowExecutionFailedEventAttributes{Failure:command.GetFailWorkflowExecutionCommandAttributes().Failure,WorkflowTaskCompletedEventId:completed}}
                    case enums.COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION:
                        require.NotEqual(t,"rename-error",scenario)
                        require.Equal(t,len(reply.Commands)-1,index)
                        a:=command.GetStartChildWorkflowExecutionCommandAttributes()
                        want:=control.Commands[index].GetStartChildWorkflowExecutionCommandAttributes()
                        require.Equal(t,reclaimresources.WorkflowName,a.WorkflowType.Name)
                        require.Equal(t,reclaimresources.WorkflowName+"/"+deleted,a.WorkflowId)
                        require.Equal(t,enums.PARENT_CLOSE_POLICY_ABANDON,a.ParentClosePolicy)
                        require.Equal(t,enums.WORKFLOW_ID_REUSE_POLICY_TERMINATE_IF_RUNNING,a.WorkflowIdReusePolicy)
                        require.Equal(t,int32(3),a.RetryPolicy.MaximumAttempts)
                        require.Equal(t,time.Minute,a.RetryPolicy.InitialInterval.AsDuration())
                        require.Len(t,a.Input.Payloads,1)
                        require.JSONEq(t,string(want.Input.Payloads[0].Data),string(a.Input.Payloads[0].Data))
                        require.Equal(t,want.Input.Payloads[0].Metadata,a.Input.Payloads[0].Metadata)
                        require.Equal(t,want.Namespace,a.Namespace)
                        require.Equal(t,want.TaskQueue.GetName(),a.TaskQueue.GetName())
                        require.Equal(t,want.WorkflowExecutionTimeout.AsDuration(),a.WorkflowExecutionTimeout.AsDuration())
                        require.Equal(t,want.WorkflowRunTimeout.AsDuration(),a.WorkflowRunTimeout.AsDuration())
                        require.Equal(t,want.WorkflowTaskTimeout.AsDuration(),a.WorkflowTaskTimeout.AsDuration())
                        require.True(t,proto.Equal(want.RetryPolicy,a.RetryPolicy),"Go %v, %s %v",want.RetryPolicy,owner,a.RetryPolicy)
                        var payload map[string]any
                        require.NoError(t,json.Unmarshal(a.Input.Payloads[0].Data,&payload))
                        t.Logf("%s queue=%s child=%s input=%s",owner,a.TaskQueue.Name,a.WorkflowId,a.Input.Payloads[0].Data)
                        child:=event(hist,enums.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_INITIATED)
                        initiated=child.EventId
                        child.Attributes=&h.HistoryEvent_StartChildWorkflowExecutionInitiatedEventAttributes{StartChildWorkflowExecutionInitiatedEventAttributes:&h.StartChildWorkflowExecutionInitiatedEventAttributes{
                            Namespace:a.Namespace,WorkflowId:a.WorkflowId,WorkflowType:a.WorkflowType,TaskQueue:a.TaskQueue,Input:a.Input,ParentClosePolicy:a.ParentClosePolicy,WorkflowIdReusePolicy:a.WorkflowIdReusePolicy,RetryPolicy:a.RetryPolicy,WorkflowTaskCompletedEventId:completed,
                            WorkflowExecutionTimeout:a.WorkflowExecutionTimeout,WorkflowRunTimeout:a.WorkflowRunTimeout,WorkflowTaskTimeout:a.WorkflowTaskTimeout,
                        }}
                    default:t.Fatal(command)
                    }
                }
                require.Equal(t,[]string{"GetNamespaceInfoActivity","ValidateProtectedNamespacesActivity","ValidateNexusEndpointsActivity","MarkNamespaceDeletedActivity","GenerateDeletedNamespaceNameActivity","RenameNamespaceActivity"},locals)
                if scenario=="rename-error"{
                    require.Zero(t,initiated)
                    checkParentHistory(t,hist,scenario+"."+owner+".rename","rename")
                    continue
                }
                require.NotZero(t,initiated)
                a:=hist.Events[initiated-1].GetStartChildWorkflowExecutionInitiatedEventAttributes()
                for _,outcome:=range []string{"started","rejected"}{
                    full:=proto.Clone(hist).(*h.History)
                    if outcome=="started"{
                        event(full,enums.EVENT_TYPE_CHILD_WORKFLOW_EXECUTION_STARTED).Attributes=&h.HistoryEvent_ChildWorkflowExecutionStartedEventAttributes{ChildWorkflowExecutionStartedEventAttributes:&h.ChildWorkflowExecutionStartedEventAttributes{InitiatedEventId:initiated,Namespace:queue,WorkflowType:a.WorkflowType,WorkflowExecution:&common.WorkflowExecution{WorkflowId:a.WorkflowId,RunId:"22222222-2222-4333-8444-555555555555"}}}
                    }else{
                        event(full,enums.EVENT_TYPE_START_CHILD_WORKFLOW_EXECUTION_FAILED).Attributes=&h.HistoryEvent_StartChildWorkflowExecutionFailedEventAttributes{StartChildWorkflowExecutionFailedEventAttributes:&h.StartChildWorkflowExecutionFailedEventAttributes{InitiatedEventId:initiated,WorkflowTaskCompletedEventId:completed,Namespace:queue,WorkflowId:a.WorkflowId,WorkflowType:a.WorkflowType,Cause:enums.START_CHILD_WORKFLOW_EXECUTION_FAILED_CAUSE_WORKFLOW_ALREADY_EXISTS}}
                    }
                    schedule(full)
                    last:=completeTask(full)
                    if outcome=="started"{
                        result,err:=converter.GetDefaultDataConverter().ToPayloads(DeleteNamespaceWorkflowResult{DeletedNamespaceID:"abcde123",DeletedNamespace:deleted})
                        require.NoError(t,err)
                        event(full,enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED).Attributes=&h.HistoryEvent_WorkflowExecutionCompletedEventAttributes{WorkflowExecutionCompletedEventAttributes:&h.WorkflowExecutionCompletedEventAttributes{WorkflowTaskCompletedEventId:last,Result:result}}
                    }else{
                        event(full,enums.EVENT_TYPE_WORKFLOW_EXECUTION_FAILED).Attributes=&h.HistoryEvent_WorkflowExecutionFailedEventAttributes{WorkflowExecutionFailedEventAttributes:&h.WorkflowExecutionFailedEventAttributes{WorkflowTaskCompletedEventId:last,Failure:&failure.Failure{Message:"child start failed"}}}
                    }
                    checkParentHistory(t,full,scenario+"."+owner+"."+outcome,outcome)
                }
            }
        })
    }
}

func checkParentHistory(t *testing.T,hist *h.History,name,outcome string){
    saveParent(t,name+".pb",hist)
    replayer:=worker.NewWorkflowReplayer()
    observed:=make(chan string,2)
    replayer.RegisterWorkflowWithOptions(func(ctx workflow.Context,params DeleteNamespaceWorkflowParams)(DeleteNamespaceWorkflowResult,error){
        result,err:=DeleteNamespaceWorkflow(ctx,params)
        switch {
        case err==nil && result.DeletedNamespaceID=="abcde123" && result.DeletedNamespace==deleted:observed<-"started"
        case err!=nil && result.DeletedNamespace=="":observed<-"rename"
        case err!=nil && result.DeletedNamespace==deleted:observed<-"rejected"
        default:observed<-"invalid"
        }
        return result,err
    },workflow.RegisterOptions{Name:WorkflowName})
    replayer.RegisterWorkflowWithOptions(ReclaimResourcesWorkflow,workflow.RegisterOptions{Name:reclaimresources.WorkflowName})
    require.NoError(t,replayer.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()),hist))
    require.Len(t,observed,1)
    require.Equal(t,outcome,<-observed)
    t.Logf("verified Go replay %s",name)
}
