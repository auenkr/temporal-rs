package scenarios

import (
 "context"
 "encoding/binary"
 "fmt"
 "maps"
 "os"
 "path/filepath"
 "encoding/json"
 "time"

 "github.com/google/uuid"
 e "go.temporal.io/api/enums/v1"
 schedule "go.temporal.io/api/schedule/v1"
 wf "go.temporal.io/api/workflowservice/v1"
 s "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
 "google.golang.org/grpc/codes"
 "google.golang.org/grpc/status"
 "google.golang.org/protobuf/types/known/timestamppb"
)

// Keep manual schedule traffic separate from the existing handoff call counts.
func(p *methodProbe)manualCase(original string)crossCase{
 id,ns:=uuid.NewString(),p.env.Namespace
 allow,skip,buffer:=e.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,e.SCHEDULE_OVERLAP_POLICY_SKIP,e.SCHEDULE_OVERLAP_POLICY_BUFFER_ONE
 base:=time.Now().UTC().Truncate(time.Hour).Add(-48*time.Hour)
 at:=func(n int)time.Time{return base.Add(time.Duration(n)*time.Hour)}
 span:=func(lo,hi time.Time)*schedule.BackfillRequest{return &schedule.BackfillRequest{StartTime:timestamppb.New(lo),EndTime:timestamppb.New(hi),OverlapPolicy:allow}}
 patch:=func(body *schedule.SchedulePatch)*s.PatchScheduleRequest{
 return &s.PatchScheduleRequest{NamespaceId:p.ns,FrontendRequest:&wf.PatchScheduleRequest{Namespace:ns,ScheduleId:id,RequestId:uuid.NewString(),Patch:body}}}
 first:=patch(&schedule.SchedulePatch{Pause:"manual only",TriggerImmediately:&schedule.TriggerImmediatelyRequest{},BackfillRequest:[]*schedule.BackfillRequest{span(at(0),at(1))}})
 second:=patch(&schedule.SchedulePatch{TriggerImmediately:&schedule.TriggerImmediatelyRequest{OverlapPolicy:allow},BackfillRequest:[]*schedule.BackfillRequest{span(at(3).Add(-time.Second),at(4)),span(at(6).Add(-time.Second),at(6)),span(at(7).Add(time.Second),at(8).Add(-time.Second))}})
 last:=patch(&schedule.SchedulePatch{BackfillRequest:[]*schedule.BackfillRequest{span(at(9),at(10))}})
 edit:=func(token uint64,policy e.ScheduleOverlapPolicy)*s.UpdateScheduleRequest{
 sch:=probeSchedule(id)
 sch.Action.GetStartWorkflow().TaskQueue.Name=id
 sch.State=&schedule.ScheduleState{Paused:true,Notes:"manual only"}
 sch.Policies.OverlapPolicy=policy
 return &s.UpdateScheduleRequest{NamespaceId:p.ns,FrontendRequest:&wf.UpdateScheduleRequest{Namespace:ns,ScheduleId:id,RequestId:uuid.NewString(),ConflictToken:binary.LittleEndian.AppendUint64(nil,token),Schedule:sch}}}
 toSkip,toBuffer,toAllow:=edit(2,skip),edit(4,buffer),edit(5,allow)
 var run string
 saved:=map[string]string{}
 var updated time.Time
 var prior int64
 return func(ctx context.Context,phase string)error{
 flags:=os.O_CREATE|os.O_WRONLY|os.O_APPEND
 if phase=="seed"{flags|=os.O_TRUNC}
 f,err:=os.OpenFile(filepath.Join(os.Getenv("RESULTS"),original+"-manual.jsonl"),flags,0600)
 if err!=nil{return err}
 old:=p.trace
 p.trace=json.NewEncoder(f)
 defer func(){p.trace=old;f.Close()}()
 c:=s.NewSchedulerServiceClient(p.conn)
 check:=func(token int64,count int,policy e.ScheduleOverlapPolicy)error{
 var current map[string]string
 err:=eventually(ctx,20*time.Second,func()error{
 rid,root,err:=schedulerRoot(ctx,p.ns,id,true)
 if err!=nil||rid==""||run!=""&&run!=rid||root.GetClosed()||root.GetConflictToken()!=token||!root.GetSchedule().GetState().GetPaused()||root.GetSchedule().GetPolicies().GetOverlapPolicy()!=policy{return fmt.Errorf("manual root token=%d want=%d policy=%v error=%v",root.GetConflictToken(),token,root.GetSchedule().GetPolicies(),err)}
 info:=root.GetInfo()
 if info.GetActionCount()!=int64(count)||len(info.GetRecentActions())!=count||info.GetOverlapSkipped()!=0||info.GetBufferDropped()!=0{return fmt.Errorf("manual count want=%d info=%v",count,info)}
 if err:=schedulerTargetCount(ctx,p.ns,id,count);err!=nil{return err}
 current=map[string]string{}
 for _,action:=range info.GetRecentActions(){
 result:=action.GetStartWorkflowResult()
 wid:=result.GetWorkflowId()
 if wid!=id+"-target-"+action.GetScheduleTime().AsTime().UTC().Format(time.RFC3339)||result.GetRunId()==""||current[wid]!=""{return fmt.Errorf("wrong manual target %v",action)}
 current[wid]=result.GetRunId()
 }
 for wid,rid:=range saved{if current[wid]!=rid{return fmt.Errorf("changed target %s",wid)}}
 times:=[]int{0,1}
 if count>=7{times=append(times,3,4,6)}
 if count==9{times=append(times,9,10)}
 for _,n:=range times{if current[id+"-target-"+at(n).Format(time.RFC3339)]==""{return fmt.Errorf("missing backfill %d %v",n,current)}}
 if current[id+"-target-"+at(7).Format(time.RFC3339)]!=""||current[id+"-target-"+at(8).Format(time.RFC3339)]!=""{return fmt.Errorf("empty interval fired")}
 when:=info.GetUpdateTime().AsTime()
 if info.GetUpdateTime()==nil||token==prior&&!when.Equal(updated){return fmt.Errorf("replay changed update time")}
 run,prior,updated=rid,token,when
 return nil})
 if err!=nil{return err}
 d,err:=c.DescribeSchedule(ctx,&s.DescribeScheduleRequest{NamespaceId:p.ns,FrontendRequest:&wf.DescribeScheduleRequest{Namespace:ns,ScheduleId:id}})
 out:=d.GetFrontendResponse()
 projected:=map[string]string{}
 for _,action:=range out.GetInfo().GetRecentActions(){target:=action.GetStartWorkflowResult();projected[target.GetWorkflowId()]=target.GetRunId()}
 if err!=nil||!maps.Equal(current,projected)||out.GetInfo().GetActionCount()!=int64(count)||out.GetInfo().GetBufferSize()!=0||out.GetSchedule().GetPolicies().GetOverlapPolicy()!=policy||!out.GetSchedule().GetState().GetPaused(){return fmt.Errorf("manual Describe want=%d got=%v err=%v",count,out,err)}
 saved=current
 fmt.Printf("MANUAL %s %s token=%d actions=%d policy=%s run=%s\n",p.owner,phase,token,count,policy,run)
 return nil}
 apply:=func(req *s.PatchScheduleRequest)error{_,err:=c.PatchSchedule(ctx,req);return err}
 update:=func(req *s.UpdateScheduleRequest)error{_,err:=c.UpdateSchedule(ctx,req);return err}
 switch phase{
 case "seed":
 sch:=probeSchedule(id)
 sch.Action.GetStartWorkflow().TaskQueue.Name=id
 if _,err:=c.CreateSchedule(ctx,&s.CreateScheduleRequest{NamespaceId:p.ns,FrontendRequest:&wf.CreateScheduleRequest{Namespace:ns,ScheduleId:id,RequestId:uuid.NewString(),Schedule:sch}});err!=nil{return err}
 for range 2{if err:=apply(first);err!=nil{return err}}
 if err:=check(2,3,allow);err!=nil{return err}
 if err:=update(toSkip);err!=nil{return err}
 return check(3,3,skip)
 case "takeover":
 if err:=check(3,3,skip);err!=nil{return err}
 if err:=apply(first);err!=nil{return err}
 if err:=update(toSkip);err!=nil{return err}
 if err:=update(edit(2,buffer));status.Code(err)!=codes.FailedPrecondition||status.Convert(err).Message()!="mismatched conflict token"{return fmt.Errorf("stale edit %v",err)}
 if err:=check(3,3,skip);err!=nil{return err}
 for range 2{if err:=apply(second);err!=nil{return err}}
 if err:=check(4,7,skip);err!=nil{return err}
 if err:=update(toBuffer);err!=nil{return err}
 return check(5,7,buffer)
 default:
 if err:=check(5,7,buffer);err!=nil{return err}
 if err:=apply(second);err!=nil{return err}
 if err:=update(toBuffer);err!=nil{return err}
 if err:=update(toAllow);err!=nil{return err}
 if err:=check(6,7,allow);err!=nil{return err}
 over:=&schedule.SchedulePatch{Unpause:"must not commit"}
 for range 101{over.BackfillRequest=append(over.BackfillRequest,span(at(12),at(13)))}
 if err:=apply(patch(over));status.Code(err)!=codes.FailedPrecondition||status.Convert(err).Message()!="too many concurrent backfillers"{return fmt.Errorf("batch guard %v",err)}
 if err:=check(6,7,allow);err!=nil{return err}
 for range 2{if err:=apply(last);err!=nil{return err}}
 return check(7,9,allow)
 }
 }
}
