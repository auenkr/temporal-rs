package scenarios

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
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
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// MatchingReplication exercises the receiving side of queue replication with real storage.
func MatchingReplication(owner string) Scenario {
	return Scenario{Name: "matching_replication", Once: true, Run: func(ctx context.Context, e *Env) error {
		ns, err := e.Client.WorkflowService().DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: e.Namespace})
		if err != nil {
			return err
		}
		conn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		m := matching.NewMatchingServiceClient(conn)
		id, q := ns.NamespaceInfo.Id, "replica-"+uuid.NewString()
		if err := matchingQueueWrites(ctx, e, m, id); err != nil {
			return fmt.Errorf("queue writes: %w", err)
		}
		if err := replicatedRevival(ctx, e, m, id); err != nil {
			return fmt.Errorf("revival: %w", err)
		}
		const kind = enums.TASK_QUEUE_TYPE_WORKFLOW
		const name = "fleet"
		stamp := func(n int64) *clock.HybridLogicalClock {
			return &clock.HybridLogicalClock{WallClock: 1700000000000 + n, ClusterId: 2}
		}
		snapshot := func(n, rev int64, build string) *p.TaskQueueUserData {
			v := &p.VersioningData{
				VersionSets:     []*p.CompatibleVersionSet{{SetIds: []string{"compat"}, BecameDefaultTimestamp: stamp(1), BuildIds: []*p.BuildId{{Id: "legacy", State: p.STATE_ACTIVE, StateUpdateTimestamp: stamp(1), BecameDefaultTimestamp: stamp(1)}}}},
				AssignmentRules: []*p.AssignmentRule{{Rule: &tq.BuildIdAssignmentRule{TargetBuildId: "assign-" + build}, CreateTimestamp: stamp(n)}},
				RedirectRules:   []*p.RedirectRule{{Rule: &tq.CompatibleBuildIdRedirectRule{SourceBuildId: "assign-" + build, TargetBuildId: "redirect-" + build}, CreateTimestamp: stamp(n)}},
			}
			d := &p.WorkerDeploymentData{RoutingConfig: &deployment.RoutingConfig{RevisionNumber: rev, CurrentDeploymentVersion: &deployment.WorkerDeploymentVersion{DeploymentName: name, BuildId: build}, CurrentVersionChangedTime: timestamppb.New(time.Unix(1700000000+rev, 0))}, Versions: map[string]*dep.WorkerDeploymentVersionData{build: {RevisionNumber: rev, Status: enums.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT}}}
			return &p.TaskQueueUserData{Clock: stamp(n), VersioningData: v, PerType: map[int32]*p.TaskQueueTypeUserData{int32(kind): {DeploymentData: &p.DeploymentData{DeploymentsData: map[string]*p.WorkerDeploymentData{name: d}}}}}
		}
		fleet := func(d *p.TaskQueueUserData) *p.WorkerDeploymentData {
			return d.PerType[int32(kind)].DeploymentData.DeploymentsData[name]
		}
		apply := func(data *p.TaskQueueUserData) error {
			_, err := m.ApplyTaskQueueUserDataReplicationEvent(ctx, &matching.ApplyTaskQueueUserDataReplicationEventRequest{NamespaceId: id, TaskQueue: q, UserData: data})
			return err
		}
		check := func(want *p.TaskQueueUserData) error {
			got, err := m.GetTaskQueueUserData(ctx, &matching.GetTaskQueueUserDataRequest{NamespaceId: id, TaskQueue: q, TaskQueueType: kind})
			if err != nil {
				return err
			}
			if !proto.Equal(got.GetUserData().GetData(), want) {
				return fmt.Errorf("replica mismatch got %v want %v", got.GetUserData(), want)
			}
			rules, err := m.GetWorkerVersioningRules(ctx, &matching.GetWorkerVersioningRulesRequest{NamespaceId: id, TaskQueue: q, Command: &matching.GetWorkerVersioningRulesRequest_Request{Request: &wf.GetWorkerVersioningRulesRequest{Namespace: e.Namespace, TaskQueue: q}}})
			if err != nil {
				return err
			}
			r := rules.GetResponse()
			if len(r.GetConflictToken()) == 0 || len(r.GetAssignmentRules()) != 1 || len(r.GetCompatibleRedirectRules()) != 1 || !proto.Equal(r.AssignmentRules[0].Rule, want.VersioningData.AssignmentRules[0].Rule) || !proto.Equal(r.CompatibleRedirectRules[0].Rule, want.VersioningData.RedirectRules[0].Rule) {
				return fmt.Errorf("rules mismatch %v", r)
			}
			for _, build := range []string{"blue", "green", "absent"} {
				member, err := m.CheckTaskQueueVersionMembership(ctx, &matching.CheckTaskQueueVersionMembershipRequest{NamespaceId: id, TaskQueue: q, TaskQueueType: kind, Version: &dep.WorkerDeploymentVersion{DeploymentName: name, BuildId: build}})
				if err != nil {
					return err
				}
				v := fleet(want).Versions[build]
				if member.IsMember != (v != nil) || member.ShouldSkipReactivation != (v != nil) || member.RevisionNumber != v.GetRevisionNumber() {
					return fmt.Errorf("membership %s: %v", build, member)
				}
			}
			return nil
		}
		blue, green := snapshot(20, 2, "blue"), snapshot(10, 3, "green")
		merged := proto.Clone(blue).(*p.TaskQueueUserData)
		fleet(merged).RoutingConfig = fleet(green).RoutingConfig
		fleet(merged).Versions["green"] = fleet(green).Versions["green"]
		for _, step := range []struct {
			label      string
			data, want *p.TaskQueueUserData
		}{{"initial", blue, blue}, {"delayed", green, merged}, {"duplicate", green, merged}, {"equal clock deletion", blue, blue}, {"restore", green, merged}} {
			if err := apply(step.data); err != nil {
				return fmt.Errorf("apply %s: %w", step.label, err)
			}
			if err := check(step.want); err != nil {
				return fmt.Errorf("read %s: %w", step.label, err)
			}
		}
		if err := e.Cluster.SwapMatching(ctx, owner); err != nil {
			return err
		}
		if err := check(merged); err != nil {
			return fmt.Errorf("after restart: %w", err)
		}
		run, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: q}, "replicated-routing")
		if err != nil {
			return err
		}
		poll, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		task, err := e.Client.WorkflowService().PollWorkflowTaskQueue(poll, &wf.PollWorkflowTaskQueueRequest{Namespace: e.Namespace, Identity: "green-worker", TaskQueue: &tq.TaskQueue{Name: q}, DeploymentOptions: &deployment.WorkerDeploymentOptions{DeploymentName: name, BuildId: "green", WorkerVersioningMode: enums.WORKER_VERSIONING_MODE_VERSIONED}})
		if err != nil {
			return fmt.Errorf("poll replicated deployment: %w", err)
		}
		if len(task.TaskToken) == 0 || task.GetWorkflowExecution().GetRunId() != run.GetRunID() {
			return fmt.Errorf("wrong deployment dispatch %v", task)
		}
		return e.Client.TerminateWorkflow(ctx, run.GetID(), run.GetRunID(), "routing verified")
	}}
}

// Only the older compatible build has a workflow. Both builds must return,
// but the default's derived revival does not win the queue's parent clock.
func replicatedRevival(ctx context.Context, e *Env, m matching.MatchingServiceClient, id string) error {
	q := "revive-" + uuid.NewString()
	svc := e.Client.WorkflowService()
	add := func(newer bool) error {
		request := &wf.UpdateWorkerBuildIdCompatibilityRequest{Namespace: e.Namespace, TaskQueue: q}
		if newer {
			request.Operation = &wf.UpdateWorkerBuildIdCompatibilityRequest_AddNewCompatibleBuildId{AddNewCompatibleBuildId: &wf.UpdateWorkerBuildIdCompatibilityRequest_AddNewCompatibleVersion{ExistingCompatibleBuildId: "old", NewBuildId: "default"}}
		} else {
			request.Operation = &wf.UpdateWorkerBuildIdCompatibilityRequest_AddNewBuildIdInNewDefaultSet{AddNewBuildIdInNewDefaultSet: "old"}
		}
		_, err := svc.UpdateWorkerBuildIdCompatibility(ctx, request)
		return err
	}
	if err := add(false); err != nil {
		return err
	}
	run, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: q}, "revival")
	if err != nil {
		return err
	}
	poll, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	task, err := svc.PollWorkflowTaskQueue(poll, &wf.PollWorkflowTaskQueueRequest{Namespace: e.Namespace, TaskQueue: &tq.TaskQueue{Name: q, Kind: enums.TASK_QUEUE_KIND_NORMAL}, Identity: "old", WorkerVersionCapabilities: &common.WorkerVersionCapabilities{BuildId: "old", UseVersioning: true}})
	if err != nil {
		return err
	}
	if err := e.isFirstDelivery(run, task.GetWorkflowExecution(), task.GetAttempt()); err != nil {
		return err
	}
	if _, err := svc.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: e.Namespace, Identity: "old", TaskToken: task.TaskToken, WorkerVersionStamp: &common.WorkerVersionStamp{BuildId: "old", UseVersioning: true}}); err != nil {
		return err
	}
	if err := eventually(ctx, 30*time.Second, func() error {
		v, err := svc.CountWorkflowExecutions(ctx, &wf.CountWorkflowExecutionsRequest{Namespace: e.Namespace, Query: fmt.Sprintf("TaskQueue = '%s' AND BuildIds = 'versioned:old'", q)})
		if err != nil {
			return err
		}
		if v.Count != 1 {
			return fmt.Errorf("old build visibility count %d", v.Count)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := add(true); err != nil {
		return err
	}
	read := func() (*p.TaskQueueUserData, error) {
		r, err := m.GetTaskQueueUserData(ctx, &matching.GetTaskQueueUserDataRequest{NamespaceId: id, TaskQueue: q, TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW})
		if err != nil {
			return nil, err
		}
		d := r.GetUserData().GetData()
		if len(d.GetVersioningData().GetVersionSets()) != 1 || len(d.VersioningData.VersionSets[0].BuildIds) != 2 {
			return nil, fmt.Errorf("expected compatible pair %v", d)
		}
		return d, nil
	}
	d, err := read()
	if err != nil {
		return err
	}
	// Put both tombstones ahead of wall time to make logical ticks deterministic.
	at := time.Now().Add(time.Hour).UnixMilli()
	for i, b := range d.VersioningData.VersionSets[0].BuildIds {
		b.State = p.STATE_DELETED
		b.StateUpdateTimestamp = &clock.HybridLogicalClock{WallClock: at + int64(i), ClusterId: 2}
	}
	d.Clock = d.VersioningData.VersionSets[0].BuildIds[1].StateUpdateTimestamp
	if _, err := m.ApplyTaskQueueUserDataReplicationEvent(ctx, &matching.ApplyTaskQueueUserDataReplicationEventRequest{NamespaceId: id, TaskQueue: q, UserData: d}); err != nil {
		return err
	}
	got, err := read()
	if err != nil {
		return err
	}
	for i, b := range got.VersioningData.VersionSets[0].BuildIds {
		if b.Id != []string{"old", "default"}[i] || b.State != p.STATE_ACTIVE || b.StateUpdateTimestamp.WallClock != at+int64(i) || b.StateUpdateTimestamp.Version != 1 {
			return fmt.Errorf("unexpected revived pair %v", got)
		}
	}
	if !proto.Equal(got.Clock, d.Clock) {
		return fmt.Errorf("derived revival advanced parent clock: got %v want %v", got.Clock, d.Clock)
	}
	return e.Client.TerminateWorkflow(ctx, run.GetID(), run.GetRunID(), "revival verified")
}

func matchingQueueWrites(ctx context.Context, e *Env, m matching.MatchingServiceClient, id string) error {
	q := "writes-" + uuid.NewString()
	build := "build-" + uuid.NewString()
	add := &wf.UpdateWorkerBuildIdCompatibilityRequest{Namespace: e.Namespace, TaskQueue: q, Operation: &wf.UpdateWorkerBuildIdCompatibilityRequest_AddNewBuildIdInNewDefaultSet{AddNewBuildIdInNewDefaultSet: build}}
	_, err := m.UpdateWorkerBuildIdCompatibility(ctx, &matching.UpdateWorkerBuildIdCompatibilityRequest{NamespaceId: id, TaskQueue: q, Operation: &matching.UpdateWorkerBuildIdCompatibilityRequest_ApplyPublicRequest_{ApplyPublicRequest: &matching.UpdateWorkerBuildIdCompatibilityRequest_ApplyPublicRequest{Request: add}}})
	if err != nil {
		return err
	}
	compat, err := m.GetWorkerBuildIdCompatibility(ctx, &matching.GetWorkerBuildIdCompatibilityRequest{NamespaceId: id, Request: &wf.GetWorkerBuildIdCompatibilityRequest{Namespace: e.Namespace, TaskQueue: q}})
	sets := compat.GetResponse().GetMajorVersionSets()
	if err != nil || len(sets) != 1 || !slices.Equal(sets[0].GetBuildIds(), []string{build}) {
		return fmt.Errorf("compatibility %v: %v", sets, err)
	}
	mapping, err := m.GetBuildIdTaskQueueMapping(ctx, &matching.GetBuildIdTaskQueueMappingRequest{NamespaceId: id, BuildId: build})
	if err != nil || !slices.Equal(mapping.GetTaskQueues(), []string{q}) {
		return fmt.Errorf("mapping %v: %v", mapping, err)
	}

	// Write through the namespace owner before loading this queue into the root cache.
	q = "cas-" + uuid.NewString()
	data := &p.TaskQueueUserData{Clock: &clock.HybridLogicalClock{WallClock: 1700000000000, ClusterId: 1}}
	write := &matching.UpdateTaskQueueUserDataRequest{NamespaceId: id, TaskQueue: q, UserData: &p.VersionedTaskQueueUserData{Data: data}}
	if _, err := m.UpdateTaskQueueUserData(ctx, write); err != nil {
		return err
	}
	write.UserData = &p.VersionedTaskQueueUserData{Data: &p.TaskQueueUserData{Clock: &clock.HybridLogicalClock{WallClock: 1700000000001, ClusterId: 1}}}
	if _, err := m.UpdateTaskQueueUserData(ctx, write); status.Code(err) != codes.InvalidArgument {
		return fmt.Errorf("stale create: %v", err)
	}
	if _, err := m.ReplicateTaskQueueUserData(ctx, &matching.ReplicateTaskQueueUserDataRequest{NamespaceId: id, TaskQueue: q, UserData: write.UserData.Data}); err != nil {
		return err
	}
	read, err := m.GetTaskQueueUserData(ctx, &matching.GetTaskQueueUserDataRequest{NamespaceId: id, TaskQueue: q, TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW})
	if err != nil || read.GetUserData().GetVersion() != 1 || !proto.Equal(read.GetUserData().GetData(), data) {
		return fmt.Errorf("stale write or publication changed local data %v: %v", read, err)
	}

	q = "rules-" + uuid.NewString()
	get := &matching.GetWorkerVersioningRulesRequest{NamespaceId: id, TaskQueue: q, Command: &matching.GetWorkerVersioningRulesRequest_Request{Request: &wf.GetWorkerVersioningRulesRequest{Namespace: e.Namespace, TaskQueue: q}}}
	before, err := m.GetWorkerVersioningRules(ctx, get)
	if err != nil {
		return err
	}
	token := before.GetResponse().GetConflictToken()
	rule := &tq.BuildIdAssignmentRule{TargetBuildId: build}
	insert := &wf.UpdateWorkerVersioningRulesRequest{Namespace: e.Namespace, TaskQueue: q, ConflictToken: token, Operation: &wf.UpdateWorkerVersioningRulesRequest_InsertAssignmentRule{InsertAssignmentRule: &wf.UpdateWorkerVersioningRulesRequest_InsertBuildIdAssignmentRule{Rule: rule}}}
	update := &matching.UpdateWorkerVersioningRulesRequest{NamespaceId: id, TaskQueue: q, Command: &matching.UpdateWorkerVersioningRulesRequest_Request{Request: insert}}
	changed, err := m.UpdateWorkerVersioningRules(ctx, update)
	if err != nil || len(changed.GetResponse().GetAssignmentRules()) != 1 || bytes.Equal(token, changed.GetResponse().GetConflictToken()) {
		return fmt.Errorf("insert %v: %v", changed, err)
	}
	if _, err := m.UpdateWorkerVersioningRules(ctx, update); status.Code(err) != codes.FailedPrecondition {
		return fmt.Errorf("stale token: %v", err)
	}
	after, err := m.GetWorkerVersioningRules(ctx, get)
	rules := after.GetResponse().GetAssignmentRules()
	if err != nil || !bytes.Equal(changed.Response.ConflictToken, after.GetResponse().GetConflictToken()) || len(rules) != 1 || rules[0].GetRule().GetTargetBuildId() != build || rules[0].GetRule().GetPercentageRamp().GetRampPercentage() != 100 || !proto.Equal(rules[0], changed.Response.GetAssignmentRules()[0]) {
		return fmt.Errorf("rules after stale update %v: %v", after, err)
	}

	q = "sync-" + uuid.NewString()
	const kind = enums.TASK_QUEUE_TYPE_WORKFLOW
	for _, rev := range []int64{3, 2, 4} {
		v := &dep.WorkerDeploymentVersionData{RevisionNumber: rev, Status: enums.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT}
		synced, err := m.SyncDeploymentUserData(ctx, &matching.SyncDeploymentUserDataRequest{NamespaceId: id, TaskQueue: q, TaskQueueTypes: []enums.TaskQueueType{kind}, DeploymentName: "fleet", UpsertVersionsData: map[string]*dep.WorkerDeploymentVersionData{build: v}})
		if err != nil {
			return err
		}
		if rev != 2 {
			if synced.Version <= 0 {
				return fmt.Errorf("missing propagation version %v", synced)
			}
			if _, err := m.CheckTaskQueueUserDataPropagation(ctx, &matching.CheckTaskQueueUserDataPropagationRequest{NamespaceId: id, TaskQueue: q, Version: synced.Version}); err != nil {
				return err
			}
		}
		member, err := m.CheckTaskQueueVersionMembership(ctx, &matching.CheckTaskQueueVersionMembershipRequest{NamespaceId: id, TaskQueue: q, TaskQueueType: kind, Version: &dep.WorkerDeploymentVersion{DeploymentName: "fleet", BuildId: build}})
		if err != nil || !member.IsMember || !member.ShouldSkipReactivation || member.RevisionNumber != max(3, rev) {
			return fmt.Errorf("sync revision %d membership %v: %v", rev, member, err)
		}
	}
	return nil
}
