package scenarios

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	deployment "go.temporal.io/api/deployment/v1"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	dep "go.temporal.io/server/api/deployment/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func MatchingEagerRouting() Scenario {
	return matchingPollScenario("matching_eager_routing", pollProbe.eagerRouting)
}

func (probe pollProbe) eagerRouting(ctx context.Context) error {
	for _, mode := range []string{"start", "stop", "swap"} {
		probe.queue = &tq.TaskQueue{Name: "routing-" + uuid.NewString(), Kind: enums.TASK_QUEUE_KIND_NORMAL}
		c := eagerRampCase{probe, 0, "default"}
		if mode == "stop" {
			c.percent = 50
		}
		if err := c.enqueue(ctx); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(6 * time.Second):
		}
		if err := c.changeRouting(ctx, mode); err != nil {
			return fmt.Errorf("%s: %w", mode, err)
		}
	}
	return nil
}

func (c eagerRampCase) revise(ctx context.Context, mode string) error {
	current, ramp := "current", "ramping"
	if mode == "swap" {
		current, ramp = ramp, current
	}
	now := timestamppb.Now()
	routing := &deployment.RoutingConfig{
		RevisionNumber: 2, CurrentVersionChangedTime: now, RampingVersionChangedTime: now,
		RampingVersionPercentageChangedTime: now,
		CurrentDeploymentVersion:            &deployment.WorkerDeploymentVersion{DeploymentName: "fleet", BuildId: current},
		RampingDeploymentVersion:            &deployment.WorkerDeploymentVersion{DeploymentName: "fleet", BuildId: ramp},
	}
	if mode == "start" {
		routing.RampingVersionPercentage = 50
	}
	versions := map[string]*dep.WorkerDeploymentVersionData{
		current: {RevisionNumber: 2, Status: enums.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT, UpdateTime: now},
		ramp:    {RevisionNumber: 2, Status: enums.WORKER_DEPLOYMENT_VERSION_STATUS_RAMPING, UpdateTime: now},
	}
	synced, err := c.service.SyncDeploymentUserData(ctx, &matching.SyncDeploymentUserDataRequest{
		NamespaceId: c.ns, TaskQueue: c.queue.Name, DeploymentName: "fleet", TaskQueueTypes: []enums.TaskQueueType{c.kind},
		UpdateRoutingConfig: routing, UpsertVersionsData: versions,
	})
	if err != nil || synced.GetVersion() < 2 {
		return fmt.Errorf("revision update %v: %v", synced, err)
	}
	return eventually(ctx, 10*time.Second, func() error {
		read, err := c.service.GetTaskQueueUserData(ctx, &matching.GetTaskQueueUserDataRequest{
			NamespaceId: c.ns, TaskQueue: c.queue.Name, TaskQueueType: c.kind, OnlyIfLoaded: true,
		})
		data := read.GetUserData().GetData().GetPerType()[int32(c.kind)].GetDeploymentData().GetDeploymentsData()["fleet"]
		if err != nil || read.GetUserData().GetVersion() != synced.Version || !proto.Equal(data.GetRoutingConfig(), routing) {
			return fmt.Errorf("activity routing %v: %v", read, err)
		}
		for build, want := range versions {
			if !proto.Equal(data.GetVersions()[build], want) {
				return fmt.Errorf("activity version %s: %v", build, data)
			}
		}
		return nil
	})
}

func (c eagerRampCase) changeRouting(ctx context.Context, mode string) error {
	dir := os.Getenv("EAGER_BARRIER")
	if dir == "" {
		return fmt.Errorf("missing EAGER_BARRIER")
	}
	ready, release := filepath.Join(dir, "ready"), filepath.Join(dir, "release")
	defer os.Remove(ready)
	defer os.Remove(release)
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	type item = matching.GrantEagerDispatchRequest_Item
	version := func(build string, key, count int32) *item {
		return &item{Count: count, Priority: &common.Priority{PriorityKey: key}, Version: &dep.WorkerDeploymentVersion{DeploymentName: "fleet", BuildId: build}}
	}
	plain := &item{Count: 1, Priority: &common.Priority{PriorityKey: 3}}
	current, ramp, old := version("current", 4, 1), version("ramping", 4, 1), version("old", 5, 5)
	check := func(items []*item, counts []int32) error {
		got, err := c.service.GrantEagerDispatch(ctx, &matching.GrantEagerDispatchRequest{
			NamespaceId: c.ns, TaskQueuePartition: c.partition(false), Items: items,
		})
		want := &matching.GrantEagerDispatchResponse{}
		for _, count := range counts {
			want.Items = append(want.Items, &matching.GrantEagerDispatchResponse_Item{GrantedCount: count})
		}
		if err != nil || !proto.Equal(got, want) {
			return fmt.Errorf("got %v want %v: %v", got, counts, err)
		}
		return nil
	}
	held, witness := []int32{0, 0, 1, 3}, []int32{0, 0, 4}
	switch mode {
	case "stop":
		held, witness = []int32{0, 0, 0, 4}, []int32{0, 1, 3}
	case "swap":
		witness = []int32{1, 0, 3}
	}
	done := make(chan error, 1)
	go func() { done <- check([]*item{plain, current, ramp, old}, held) }()
	if err := eventually(ctx, 8*time.Second, func() error {
		_, err := os.Stat(ready)
		return err
	}); err != nil {
		return err
	}
	if err := c.revise(ctx, mode); err != nil {
		return err
	}
	if err := check([]*item{current, ramp, old}, witness); err != nil {
		return fmt.Errorf("new revision during hold: %w", err)
	}
	// Restore all four tokens after the witness exhausted the partition.
	select {
	case err := <-done:
		return fmt.Errorf("returned before release: %v", err)
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(2 * time.Second):
	}
	start := time.Now()
	if err := os.WriteFile(release, nil, 0600); err != nil {
		return err
	}
	if err := <-done; err != nil {
		return fmt.Errorf("held: %w", err)
	}
	if err := check([]*item{old}, []int32{0}); err != nil {
		return fmt.Errorf("exhaustion: %w", err)
	}
	if time.Since(start) >= time.Second/3 {
		return fmt.Errorf("release exceeded refill interval")
	}
	fmt.Printf("verified routing=%s held=%v concurrent=%v exhausted queue=%s\n", mode, held, witness, c.queue.Name)
	return nil
}
