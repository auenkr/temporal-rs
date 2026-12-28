package scenarios

import (
 "context"
 "encoding/binary"
 "fmt"
 "time"

 "github.com/google/uuid"
 commonpb "go.temporal.io/api/common/v1"
 schedulepb "go.temporal.io/api/schedule/v1"
 "go.temporal.io/api/workflowservice/v1"
 schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
 "google.golang.org/grpc/codes"
 "google.golang.org/grpc/status"
 "google.golang.org/protobuf/proto"
 "google.golang.org/protobuf/types/known/durationpb"
 "google.golang.org/protobuf/types/known/timestamppb"
)

func SchedulerUpdateTimes(owner string) Scenario {
 return schedulerScenario(owner,"scheduler_update_times")
}

func checkScheduleUpdateTimes(ctx context.Context,c schedulerpb.SchedulerServiceClient, reserve *schedulerpb.CreateSentinelRequest, live *schedulerpb.CreateFromMigrationStateRequest) error {
 ns,id:=reserve.NamespaceId,live.State.SchedulerState.ScheduleId
 replacement:=proto.Clone(live.State.SchedulerState.Schedule).(*schedulepb.Schedule)
 replacement.State.Notes="replacement"
 replacement.Spec.Interval[0].Interval=durationpb.New(15*time.Minute)
 u:=&workflowservice.UpdateScheduleRequest{Namespace:reserve.Namespace,ScheduleId:id,RequestId:uuid.NewString(),Schedule:replacement,Memo:&commonpb.Memo{Fields:map[string]*commonpb.Payload{"test":{Data:[]byte("saved")}}}}
 update:=func() error {
 r,e:=c.UpdateSchedule(ctx,&schedulerpb.UpdateScheduleRequest{NamespaceId:ns,FrontendRequest:u})
 if e==nil && r.GetFrontendResponse()==nil{return fmt.Errorf("missing update response")}
 return e
 }
 at:=func(seconds int64)*timestamppb.Timestamp{return timestamppb.New(time.Unix(1704067200+seconds,0))}
 q:=&workflowservice.ListScheduleMatchingTimesRequest{Namespace:reserve.Namespace,ScheduleId:id,StartTime:at(0),EndTime:at(3600)}
 list:=func(count int,step int64)error{
 r,e:=c.ListScheduleMatchingTimes(ctx,&schedulerpb.ListScheduleMatchingTimesRequest{NamespaceId:ns,FrontendRequest:q})
 if e!=nil{return e}
 times:=r.GetFrontendResponse().GetStartTime()
 if r.GetFrontendResponse()==nil || len(times)!=count{return fmt.Errorf("got %d times want %d",len(times),count)}
 for i,t:=range times{if !proto.Equal(t,at(int64(i+1)*step)){return fmt.Errorf("time %d=%v",i,t)}}
 return nil
 }
 guard:=func(key string,code codes.Code)error{
 u.ScheduleId,q.ScheduleId=key,key
 a,b:=update(),list(0,0)
 if status.Code(a)!=code||status.Code(b)!=code{return fmt.Errorf("guard %s update=%v list=%v",code,a,b)}
 return nil
 }
 if err:=guard(id,codes.NotFound);err!=nil{return err}
 if _,err:=c.CreateSentinel(ctx,reserve);err!=nil{return err}
 if err:=guard(reserve.ScheduleId,codes.NotFound);err!=nil{return err}
 u.ScheduleId,q.ScheduleId=id,id
 if _,err:=c.CreateFromMigrationState(ctx,live);err!=nil{return err}
 run,before,e:=migrationRows(ctx,ns,id)
 if e!=nil||before==nil||run==""{return fmt.Errorf("seed %v %v",before,e)}
 if err:=list(1,3600);err!=nil{return fmt.Errorf("original: %w",err)}
 q.EndTime=nil
 if e:=list(0,0);status.Code(e)!=codes.InvalidArgument||status.Convert(e).Message()!="missing or invalid query"{return fmt.Errorf("missing end %v",e)}
 u.ConflictToken=binary.LittleEndian.AppendUint64(nil,uint64(before.ConflictToken))
 if e:=update();e!=nil{return fmt.Errorf("replace: %w",e)}
 current,after,e:=migrationRows(ctx,ns,id)
 if e!=nil||current!=run||after.GetConflictToken()!=before.ConflictToken+1||after.GetInfo().GetUpdateTime()==nil||!proto.Equal(after.GetSchedule(),replacement){return fmt.Errorf("replace persisted %v %v",after,e)}
 replacement.State.Notes="must not apply"
 if e:=update();e!=nil{return fmt.Errorf("replay: %w",e)}
 u.RequestId=uuid.NewString()
 if e:=update();status.Code(e)!=codes.FailedPrecondition||status.Convert(e).Message()!="mismatched conflict token"{return fmt.Errorf("stale %v",e)}
 for _,pair:=range [][2]int64{{3600,4},{3599,3},{0,0},{-1,0},{1001*900,1000}}{
 q.EndTime=at(pair[0])
 if e:=list(int(pair[1]),900);e!=nil{return fmt.Errorf("end %d: %w",pair[0],e)}
 }
 current,stable,e:=migrationRows(ctx,ns,id)
 if e!=nil||current!=run||!proto.Equal(stable.GetSchedule(),after.Schedule)||stable.GetConflictToken()!=after.ConflictToken||!proto.Equal(stable.GetInfo().GetUpdateTime(),after.Info.UpdateTime){return fmt.Errorf("guard mutated schedule %v %v",stable,e)}
 d,e:=c.DescribeSchedule(ctx,&schedulerpb.DescribeScheduleRequest{NamespaceId:ns,FrontendRequest:&workflowservice.DescribeScheduleRequest{Namespace:reserve.Namespace,ScheduleId:id}})
 if e!=nil||string(d.GetFrontendResponse().GetMemo().GetFields()["test"].GetData())!="saved"||d.GetFrontendResponse().GetSchedule().GetState().GetNotes()!="replacement"{return fmt.Errorf("describe %v %v",d,e)}
 if _,e:=c.DeleteSchedule(ctx,&schedulerpb.DeleteScheduleRequest{NamespaceId:ns,FrontendRequest:&workflowservice.DeleteScheduleRequest{Namespace:reserve.Namespace,ScheduleId:id}});e!=nil{return e}
 if e:=guard(id,codes.FailedPrecondition);e!=nil{return e}
 fmt.Printf("scheduler update run=%s token=%d->%d replay stale memo bounds cap sentinel closed checked\n",run,before.ConflictToken,after.ConflictToken)
 return schedulerTargetCount(ctx,ns,id,0)
}
