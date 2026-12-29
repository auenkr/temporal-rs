package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	serverqueue "go.temporal.io/server/api/taskqueue/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func (probe pollProbe) partition(sticky bool) *serverqueue.TaskQueuePartition {
	partition := &serverqueue.TaskQueuePartition{TaskQueue: probe.queue.Name, TaskQueueType: probe.kind}
	if sticky {
		partition.PartitionId = &serverqueue.TaskQueuePartition_StickyName{StickyName: uuid.NewString()}
	}
	return partition
}

func (probe pollProbe) cancelPartition(ctx context.Context) error {
	bounded, stop := context.WithTimeout(ctx, 20*time.Second)
	defer stop()
	request := &matching.CancelOutstandingWorkerPollsPartitionRequest{NamespaceId: probe.ns, TaskQueuePartition: probe.partition(false)}
	var polls []<-chan error
	for range 2 {
		worker := uuid.NewString()
		result, err := probe.start(bounded, uuid.NewString(), worker)
		if err != nil {
			return err
		}
		polls = append(polls, result)
		request.Workers = append(request.Workers, &matching.CancelOutstandingWorkerPollsPartitionRequest_WorkerEntry{WorkerInstanceKey: worker, WorkerIdentity: worker})
	}
	survivor := uuid.NewString()
	remaining, err := probe.start(bounded, uuid.NewString(), survivor)
	if err != nil {
		return err
	}
	for pass, want := range []int32{0, 2, 0} {
		if pass == 1 {
			request.Partitions = []*serverqueue.TaskQueuePartition{request.TaskQueuePartition}
		}
		response, err := probe.service.CancelOutstandingWorkerPollsPartition(ctx, request)
		if err != nil || response.GetCancelledCount() != want {
			return fmt.Errorf("partition cancellation pass %d: got %v, want %d: %v", pass, response, want, err)
		}
	}
	for index, result := range polls {
		if err := awaitEmptyPoll(result); err != nil {
			return err
		}
		if err := probe.history(ctx, request.Workers[index].WorkerIdentity, false); err != nil {
			return err
		}
	}
	if err := probe.history(ctx, survivor, true); err != nil {
		return err
	}
	if err := probe.shutdown(ctx, survivor, 1); err != nil {
		return err
	}
	fmt.Printf("%s verified partition cancel counts 0/2/0, removed identities and surviving poll\n", probe.kind)
	return awaitEmptyPoll(remaining)
}

func (probe pollProbe) drain(ctx context.Context) error {
	request := &matching.DrainSessionWorkerQueueRequest{NamespaceId: probe.ns, TaskQueuePartition: probe.partition(false)}
	_, err := probe.service.DrainSessionWorkerQueue(ctx, request)
	if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "only a sticky task queue partition can be drained" {
		return fmt.Errorf("normal partition drain: %v", err)
	}
	request.TaskQueuePartition = probe.partition(true)
	describe := &matching.DescribeTaskQueuePartitionRequest{
		NamespaceId: probe.ns, TaskQueuePartition: request.TaskQueuePartition,
		Versions: &tq.TaskQueueVersionSelection{Unversioned: true}, OnlyIfLoaded: true,
	}
	for range 2 {
		response, err := probe.service.DrainSessionWorkerQueue(ctx, request)
		if err != nil || proto.Size(response) != 0 {
			return fmt.Errorf("sticky drain: %v: %v", response, err)
		}
	}
	if _, err := probe.service.DescribeTaskQueuePartition(ctx, describe); err != nil {
		return fmt.Errorf("drain did not load partition: %w", err)
	}
	if err := eventually(ctx, 15*time.Second, func() error {
		_, err := probe.service.DescribeTaskQueuePartition(ctx, describe)
		if status.Code(err) == codes.FailedPrecondition && status.Convert(err).Message() == "partition was not loaded" {
			return nil
		}
		return fmt.Errorf("sticky partition did not unload: %v", err)
	}); err != nil {
		return err
	}
	fmt.Println("verified normal drain rejection and empty sticky partition unload")
	return nil
}

func (probe pollProbe) grants(ctx context.Context) error {
	request := &matching.GrantEagerDispatchRequest{
		NamespaceId: probe.ns, TaskQueuePartition: probe.partition(true),
		Items: []*matching.GrantEagerDispatchRequest_Item{{Count: 2}, {Count: 1, Priority: &common.Priority{PriorityKey: 1}}},
	}
	_, err := probe.service.GrantEagerDispatch(ctx, request)
	if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "eager dispatch grants only support normal task queue partitions" {
		return fmt.Errorf("sticky grant: %v", err)
	}
	request.TaskQueuePartition = probe.partition(false)
	for _, count := range []int32{0, -1} {
		request.Items[1].Count = count
		_, err := probe.service.GrantEagerDispatch(ctx, request)
		if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "eager dispatch count must be greater than zero" {
			return fmt.Errorf("invalid grant count %d: %v", count, err)
		}
	}
	request.Items[1].Count = 1
	response, err := probe.service.GrantEagerDispatch(ctx, request)
	want := &matching.GrantEagerDispatchResponse{Items: []*matching.GrantEagerDispatchResponse_Item{{GrantedCount: 2}, {GrantedCount: 1}}}
	if err != nil || !proto.Equal(response, want) {
		return fmt.Errorf("empty queue grants %v, want %v: %v", response, want, err)
	}
	fmt.Println("verified eager partition/count validation and ordered grants 2/1")
	return nil
}

// Each fresh partition has two initial tokens at one dispatch per second.
func (probe pollProbe) eagerBudget(ctx context.Context) error {
	type item = matching.GrantEagerDispatchRequest_Item
	for _, test := range []struct {
		name string
		keys []int32
		want []int32
	}{
		{"priority", []int32{5, 1, 1}, []int32{0, 1, 1}},
		{"stable", []int32{2, 2, 2}, []int32{2, 0, 0}},
		{"default", []int32{0, 1, 5}, []int32{1, 1, 0}},
	} {
		partition := probe.partition(false)
		partition.TaskQueue = "eager-" + uuid.NewString()
		req := &matching.GrantEagerDispatchRequest{NamespaceId: probe.ns, TaskQueuePartition: partition}
		for i, key := range test.keys {
			count := int32(1)
			if i == 0 {
				count = 4
			}
			req.Items = append(req.Items, &item{Count: count, Priority: &common.Priority{PriorityKey: key}})
		}
		req.Items[2].Count = 0
		_, err := probe.service.GrantEagerDispatch(ctx, req)
		if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "eager dispatch count must be greater than zero" {
			return fmt.Errorf("%s invalid batch: %v", test.name, err)
		}
		req.Items[2].Count = 1
		start := time.Now()
		for _, counts := range [][]int32{test.want, {0, 0, 0}} {
			want := &matching.GrantEagerDispatchResponse{}
			for _, count := range counts {
				want.Items = append(want.Items, &matching.GrantEagerDispatchResponse_Item{GrantedCount: count})
			}
			got, err := probe.service.GrantEagerDispatch(ctx, req)
			if err != nil || !proto.Equal(got, want) {
				return fmt.Errorf("%s got %v want %v after %s: %v", test.name, got, counts, time.Since(start), err)
			}
		}
		if elapsed := time.Since(start); elapsed >= time.Second {
			return fmt.Errorf("%s exceeded refill interval: %s", test.name, elapsed)
		}
		fmt.Printf("verified eager %s grants=%v exhausted=[0 0 0]\n", test.name, test.want)
	}
	return nil
}
