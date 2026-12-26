package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	deployment "go.temporal.io/api/deployment/v1"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	clock "go.temporal.io/server/api/clock/v1"
	dep "go.temporal.io/server/api/deployment/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	p "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// MatchingReplication exercises the receiving side of queue replication with real storage.
func MatchingReplication(owner string) Scenario {
	return Scenario{Name: "matching_replication", Once: true, Run: func(ctx context.Context, e *Env) error {
		ns, err := e.Client.WorkflowService().DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: e.Namespace})
		if err != nil { return err }
		conn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil { return err }
		defer conn.Close()
		m := matching.NewMatchingServiceClient(conn)
		id, q := ns.NamespaceInfo.Id, "replica-"+uuid.NewString()
		const kind = enums.TASK_QUEUE_TYPE_WORKFLOW
		const name = "fleet"
		stamp := func(n int64) *clock.HybridLogicalClock { return &clock.HybridLogicalClock{WallClock: 1700000000000+n, ClusterId: 2} }
		snapshot := func(n, rev int64, build string) *p.TaskQueueUserData {
			v := &p.VersioningData{
				VersionSets: []*p.CompatibleVersionSet{{SetIds: []string{"compat"}, BecameDefaultTimestamp: stamp(1), BuildIds: []*p.BuildId{{Id:"legacy", State:p.STATE_ACTIVE, StateUpdateTimestamp:stamp(1), BecameDefaultTimestamp:stamp(1)}}}},
				AssignmentRules: []*p.AssignmentRule{{Rule:&tq.BuildIdAssignmentRule{TargetBuildId:"assign-"+build}, CreateTimestamp:stamp(n)}},
				RedirectRules: []*p.RedirectRule{{Rule:&tq.CompatibleBuildIdRedirectRule{SourceBuildId:"assign-"+build, TargetBuildId:"redirect-"+build}, CreateTimestamp:stamp(n)}},
			}
			d := &p.WorkerDeploymentData{RoutingConfig:&deployment.RoutingConfig{RevisionNumber:rev, CurrentDeploymentVersion:&deployment.WorkerDeploymentVersion{DeploymentName:name,BuildId:build}, CurrentVersionChangedTime:timestamppb.New(time.Unix(1700000000+rev,0))}, Versions:map[string]*dep.WorkerDeploymentVersionData{build:{RevisionNumber:rev,Status:enums.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT}}}
			return &p.TaskQueueUserData{Clock:stamp(n), VersioningData:v, PerType:map[int32]*p.TaskQueueTypeUserData{int32(kind):{DeploymentData:&p.DeploymentData{DeploymentsData:map[string]*p.WorkerDeploymentData{name:d}}}}}
		}
		fleet := func(d *p.TaskQueueUserData) *p.WorkerDeploymentData {return d.PerType[int32(kind)].DeploymentData.DeploymentsData[name]}
		apply := func(data *p.TaskQueueUserData) error {
			_, err := m.ApplyTaskQueueUserDataReplicationEvent(ctx,&matching.ApplyTaskQueueUserDataReplicationEventRequest{NamespaceId:id,TaskQueue:q,UserData:data})
			return err
		}
		check := func(want *p.TaskQueueUserData) error {
			got,err:=m.GetTaskQueueUserData(ctx,&matching.GetTaskQueueUserDataRequest{NamespaceId:id,TaskQueue:q,TaskQueueType:kind})
			if err!=nil{return err}
			if !proto.Equal(got.GetUserData().GetData(),want){return fmt.Errorf("replica mismatch got %v want %v",got.GetUserData(),want)}
			rules,err:=m.GetWorkerVersioningRules(ctx,&matching.GetWorkerVersioningRulesRequest{NamespaceId:id,TaskQueue:q,Command:&matching.GetWorkerVersioningRulesRequest_Request{Request:&wf.GetWorkerVersioningRulesRequest{Namespace:e.Namespace,TaskQueue:q}}})
			if err!=nil{return err}
			r:=rules.GetResponse()
			if len(r.GetConflictToken())==0 || len(r.GetAssignmentRules())!=1 || len(r.GetCompatibleRedirectRules())!=1 || !proto.Equal(r.AssignmentRules[0].Rule,want.VersioningData.AssignmentRules[0].Rule) || !proto.Equal(r.CompatibleRedirectRules[0].Rule,want.VersioningData.RedirectRules[0].Rule){return fmt.Errorf("rules mismatch %v",r)}
			for _,build:=range []string{"blue","green","absent"}{
				member,err:=m.CheckTaskQueueVersionMembership(ctx,&matching.CheckTaskQueueVersionMembershipRequest{NamespaceId:id,TaskQueue:q,TaskQueueType:kind,Version:&dep.WorkerDeploymentVersion{DeploymentName:name,BuildId:build}})
				if err!=nil{return err}
				v:=fleet(want).Versions[build]
				if member.IsMember!=(v!=nil)||member.ShouldSkipReactivation!=(v!=nil)||member.RevisionNumber!=v.GetRevisionNumber(){return fmt.Errorf("membership %s: %v",build,member)}
			}
			return nil
		}
		blue,green:=snapshot(20,2,"blue"),snapshot(10,3,"green")
		merged:=proto.Clone(blue).(*p.TaskQueueUserData)
		fleet(merged).RoutingConfig=fleet(green).RoutingConfig
		fleet(merged).Versions["green"]=fleet(green).Versions["green"]
		for _,step:=range []struct{label string; data,want *p.TaskQueueUserData}{{"initial",blue,blue},{"delayed",green,merged},{"duplicate",green,merged},{"equal clock deletion",blue,blue},{"restore",green,merged}}{
			if err:=apply(step.data);err!=nil{return fmt.Errorf("apply %s: %w",step.label,err)}
			if err:=check(step.want);err!=nil{return fmt.Errorf("read %s: %w",step.label,err)}
		}
		if err:=e.Cluster.SwapMatching(ctx,owner);err!=nil{return err}
		if err:=check(merged);err!=nil{return fmt.Errorf("after restart: %w",err)}
		run,err:=e.Client.ExecuteWorkflow(ctx,client.StartWorkflowOptions{ID:uuid.NewString(),TaskQueue:q},"replicated-routing")
		if err!=nil{return err}
		poll,cancel:=context.WithTimeout(ctx,30*time.Second)
		defer cancel()
		task,err:=e.Client.WorkflowService().PollWorkflowTaskQueue(poll,&wf.PollWorkflowTaskQueueRequest{Namespace:e.Namespace,Identity:"green-worker",TaskQueue:&tq.TaskQueue{Name:q},DeploymentOptions:&deployment.WorkerDeploymentOptions{DeploymentName:name,BuildId:"green",WorkerVersioningMode:enums.WORKER_VERSIONING_MODE_VERSIONED}})
		if err!=nil{return fmt.Errorf("poll replicated deployment: %w",err)}
		if len(task.TaskToken)==0||task.GetWorkflowExecution().GetRunId()!=run.GetRunID(){return fmt.Errorf("wrong deployment dispatch %v",task)}
		return e.Client.TerminateWorkflow(ctx,run.GetID(),run.GetRunID(),"routing verified")
	}}
}
