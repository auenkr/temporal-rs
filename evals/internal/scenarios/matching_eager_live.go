package scenarios

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	dep "go.temporal.io/server/api/deployment/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	"google.golang.org/protobuf/proto"
)

func (probe pollProbe) eagerLive(ctx context.Context) error {
	for _, first := range []string{"default", "version"} {
		probe.queue.Name = "live-" + uuid.NewString()
		if err := probe.eagerChange(ctx, first); err != nil {
			return fmt.Errorf("%s first: %w", first, err)
		}
	}
	return nil
}

func (probe pollProbe) eagerChange(ctx context.Context, first string) error {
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
	plain := &item{Count: 1, Priority: &common.Priority{PriorityKey: 3}}
	version := &item{Count: 1, Priority: plain.Priority, Version: &dep.WorkerDeploymentVersion{DeploymentName: "fleet", BuildId: "isolated"}}
	check := func(items []*item, counts ...int32) error {
		got, err := probe.service.GrantEagerDispatch(ctx, &matching.GrantEagerDispatchRequest{
			NamespaceId: probe.ns, TaskQueuePartition: probe.partition(false), Items: items,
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
	a, b, later := plain, version, int32(1)
	if first == "version" {
		a, b, later = version, plain, 0
	}
	done := make(chan error, 1)
	go func() { done <- check([]*item{a, b, a, b}, 1, later, 1, later) }()
	if err := eventually(ctx, 8*time.Second, func() error {
		_, err := os.Stat(ready)
		return err
	}); err != nil {
		return err
	}
	run := uuid.NewString()
	_, err := probe.service.AddActivityTask(ctx, &matching.AddActivityTaskRequest{
		NamespaceId: probe.ns, TaskQueue: probe.queue, ScheduledEventId: 5,
		Execution: &common.WorkflowExecution{WorkflowId: "backlog", RunId: run},
		Priority:  &common.Priority{PriorityKey: 2},
	})
	if err != nil {
		return err
	}
	witness := func() error { return check([]*item{plain, version}, 0, 1) }
	if err := eventually(ctx, 15*time.Second, witness); err != nil {
		return err
	}
	select {
	case err := <-done:
		return fmt.Errorf("batch returned before release: %v", err)
	default:
	}
	if err := os.WriteFile(release, nil, 0600); err != nil {
		return err
	}
	if err := <-done; err != nil {
		return err
	}
	if err := witness(); err != nil {
		return err
	}
	fmt.Printf("verified live first=%s queue=%s run=%s witness=0/1 held=1/%d/1/%d fresh=0/1\n", first, probe.queue.Name, run, later, later)
	return nil
}
