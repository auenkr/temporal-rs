package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	deployment "go.temporal.io/api/deployment/v1"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	dep "go.temporal.io/server/api/deployment/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	serverqueue "go.temporal.io/server/api/taskqueue/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func MatchingEagerRamp() Scenario {
	return matchingPollScenario("matching_eager_ramp", pollProbe.eagerRamp)
}

type eagerRampCase struct {
	pollProbe
	percent float32
	backlog string
}

func (probe pollProbe) eagerRamp(ctx context.Context) error {
	var cases []eagerRampCase
	for _, percent := range []float32{0, 50, 100} {
		for _, backlog := range []string{"default", "current", "ramping"} {
			probe.queue = &tq.TaskQueue{Name: "ramp-" + uuid.NewString(), Kind: enums.TASK_QUEUE_KIND_NORMAL}
			c := eagerRampCase{probe, percent, backlog}
			if err := c.enqueue(ctx); err != nil {
				return fmt.Errorf("setup %g/%s: %w", percent, backlog, err)
			}
			cases = append(cases, c)
		}
	}
	// Age all nine independent backlogs past the five-second threshold.
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(6 * time.Second):
	}
	for _, c := range cases {
		if err := c.grant(ctx); err != nil {
			return fmt.Errorf("grant %g/%s: %w", c.percent, c.backlog, err)
		}
	}
	return nil
}

func (c eagerRampCase) enqueue(ctx context.Context) error {
	now := timestamppb.Now()
	routing := &deployment.RoutingConfig{
		RevisionNumber: 1, CurrentVersionChangedTime: now, RampingVersionChangedTime: now,
		RampingVersionPercentageChangedTime: now, RampingVersionPercentage: c.percent,
		CurrentDeploymentVersion: &deployment.WorkerDeploymentVersion{DeploymentName: "fleet", BuildId: "current"},
		RampingDeploymentVersion: &deployment.WorkerDeploymentVersion{DeploymentName: "fleet", BuildId: "ramping"},
	}
	versions := map[string]*dep.WorkerDeploymentVersionData{
		"current": {RevisionNumber: 1, Status: enums.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT, UpdateTime: now},
		"ramping": {RevisionNumber: 1, Status: enums.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING, UpdateTime: now},
	}
	synced, err := c.service.SyncDeploymentUserData(ctx, &matching.SyncDeploymentUserDataRequest{
		NamespaceId: c.ns, TaskQueue: c.queue.Name, DeploymentName: "fleet", TaskQueueTypes: []enums.TaskQueueType{c.kind},
		UpdateRoutingConfig: routing, UpsertVersionsData: versions,
	})
	if err != nil || synced.GetVersion() <= 0 {
		return fmt.Errorf("sync %v: %v", synced, err)
	}
	read, err := c.service.GetTaskQueueUserData(ctx, &matching.GetTaskQueueUserDataRequest{
		NamespaceId: c.ns, TaskQueue: c.queue.Name, TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW,
	})
	data := read.GetUserData().GetData().GetPerType()[int32(c.kind)].GetDeploymentData().GetDeploymentsData()["fleet"]
	if err != nil || read.GetUserData().GetVersion() != synced.Version || !proto.Equal(data.GetRoutingConfig(), routing) {
		return fmt.Errorf("routing %v: %v", read, err)
	}
	for build, want := range versions {
		if !proto.Equal(data.GetVersions()[build], want) {
			return fmt.Errorf("version %s: %v", build, data)
		}
	}
	req := &matching.AddActivityTaskRequest{
		NamespaceId: c.ns, TaskQueue: c.queue, ScheduledEventId: 5,
		Execution: &common.WorkflowExecution{WorkflowId: "backlog", RunId: uuid.NewString()},
		Priority:  &common.Priority{PriorityKey: 3},
	}
	if c.backlog != "default" {
		req.VersionDirective = &serverqueue.TaskVersionDirective{
			Behavior: enums.VERSIONING_BEHAVIOR_PINNED, RevisionNumber: 1,
			DeploymentVersion: &dep.WorkerDeploymentVersion{DeploymentName: "fleet", BuildId: c.backlog},
		}
	}
	_, err = c.service.AddActivityTask(ctx, req)
	return err
}

func (c eagerRampCase) grant(ctx context.Context) error {
	type item = matching.GrantEagerDispatchRequest_Item
	makeItem := func(build string, priority, count int32) *item {
		i := &item{Count: count, Priority: &common.Priority{PriorityKey: priority}}
		if build != "" {
			i.Version = &dep.WorkerDeploymentVersion{DeploymentName: "fleet", BuildId: build}
		}
		return i
	}
	// Four initial tokens at 3/s. The last item must win ahead of the
	// unrelated version, which can spend only the remaining tokens.
	items := []*item{makeItem("", 3, 1), makeItem("current", 3, 1), makeItem("ramping", 3, 1), makeItem("old", 3, 4), makeItem("ramping", 1, 1)}
	want := []int32{0, 0, 0, 3, 1}
	switch c.backlog {
	case "default":
		if c.percent == 0 {
			want = []int32{0, 0, 1, 2, 1}
		}
	case "current":
		want = []int32{1, 0, 1, 1, 1}
	case "ramping":
		want = []int32{1, 1, 0, 1, 1}
	}
	start := time.Now()
	for _, counts := range [][]int32{want, {0, 0, 0, 0, 0}} {
		got, err := c.service.GrantEagerDispatch(ctx, &matching.GrantEagerDispatchRequest{
			NamespaceId: c.ns, TaskQueuePartition: c.partition(false), Items: items,
		})
		expected := &matching.GrantEagerDispatchResponse{}
		for _, count := range counts {
			expected.Items = append(expected.Items, &matching.GrantEagerDispatchResponse_Item{GrantedCount: count})
		}
		if err != nil || !proto.Equal(got, expected) {
			return fmt.Errorf("got %v want %v after %s: %v", got, counts, time.Since(start), err)
		}
	}
	if elapsed := time.Since(start); elapsed >= time.Second/3 {
		return fmt.Errorf("refill interval exceeded: %s", elapsed)
	}
	fmt.Printf("verified ramp=%g backlog=%s grants=%v exhausted queue=%s\n", c.percent, c.backlog, want, c.queue.Name)
	return nil
}
