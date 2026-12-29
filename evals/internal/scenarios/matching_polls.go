package scenarios

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func MatchingPolls() Scenario {
	return matchingPollScenario("matching_polls", nil)
}

func MatchingEagerBudget() Scenario {
	return matchingPollScenario("matching_eager_budget", pollProbe.eagerBudget)
}

func MatchingEagerLive() Scenario {
	return matchingPollScenario("matching_eager_live", pollProbe.eagerLive)
}

func matchingPollScenario(name string, eager func(pollProbe, context.Context) error) Scenario {
	return Scenario{Name: name, Run: func(ctx context.Context, env *Env) error {
		ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: env.Namespace})
		if err != nil {
			return err
		}
		conn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		var failures []error
		for _, kind := range []enums.TaskQueueType{enums.TASK_QUEUE_TYPE_WORKFLOW, enums.TASK_QUEUE_TYPE_ACTIVITY} {
			probe := pollProbe{
				service: matching.NewMatchingServiceClient(conn), namespace: env.Namespace, ns: ns.GetNamespaceInfo().GetId(),
				queue: &tq.TaskQueue{Name: "poll-" + uuid.NewString(), Kind: enums.TASK_QUEUE_KIND_NORMAL}, kind: kind,
			}
			checks := []func(context.Context) error{probe.deadlines, probe.cancellation, probe.disconnect, probe.cancelPartition}
			if eager != nil {
				if kind == enums.TASK_QUEUE_TYPE_ACTIVITY {
					return eager(probe, ctx)
				}
				continue
			}
			if kind == enums.TASK_QUEUE_TYPE_ACTIVITY {
				checks = append(checks, probe.drain, probe.grants)
			}
			for _, check := range checks {
				if err := check(ctx); err != nil {
					failures = append(failures, fmt.Errorf("%s: %w", kind, err))
				}
			}
		}
		return errors.Join(failures...)
	}}
}

type pollProbe struct {
	service   matching.MatchingServiceClient
	namespace string
	ns        string
	queue     *tq.TaskQueue
	kind      enums.TaskQueueType
}

func (probe pollProbe) poll(ctx context.Context, id, worker string) error {
	var response proto.Message
	var err error
	if probe.kind == enums.TASK_QUEUE_TYPE_WORKFLOW {
		response, err = probe.service.PollWorkflowTaskQueue(ctx, &matching.PollWorkflowTaskQueueRequest{
			NamespaceId: probe.ns, PollerId: id,
			PollRequest: &wf.PollWorkflowTaskQueueRequest{Namespace: probe.namespace, TaskQueue: probe.queue, Identity: worker, WorkerInstanceKey: worker},
		})
	} else if probe.kind == enums.TASK_QUEUE_TYPE_NEXUS {
		response, err = probe.service.PollNexusTaskQueue(ctx, &matching.PollNexusTaskQueueRequest{
			NamespaceId: probe.ns, PollerId: id,
			Request: &wf.PollNexusTaskQueueRequest{Namespace: probe.namespace, TaskQueue: probe.queue, Identity: worker, WorkerInstanceKey: worker},
		})
	} else {
		response, err = probe.service.PollActivityTaskQueue(ctx, &matching.PollActivityTaskQueueRequest{
			NamespaceId: probe.ns, PollerId: id,
			PollRequest: &wf.PollActivityTaskQueueRequest{Namespace: probe.namespace, TaskQueue: probe.queue, Identity: worker, WorkerInstanceKey: worker},
		})
	}
	if err == nil && proto.Size(response) != 0 {
		return fmt.Errorf("expected empty poll, got %v", response)
	}
	return err
}

func (probe pollProbe) history(ctx context.Context, worker string, want bool) error {
	return eventually(ctx, 5*time.Second, func() error {
		response, err := probe.service.DescribeTaskQueue(ctx, &matching.DescribeTaskQueueRequest{
			NamespaceId: probe.ns,
			DescRequest: &wf.DescribeTaskQueueRequest{Namespace: probe.namespace, TaskQueue: probe.queue, TaskQueueType: probe.kind},
		})
		if err != nil {
			return err
		}
		found := false
		for _, poller := range response.GetDescResponse().GetPollers() {
			found = found || poller.Identity == worker
		}
		return equal("poller history for "+worker, found, want)
	})
}

func (probe pollProbe) shutdown(ctx context.Context, worker string, count int32) error {
	response, err := probe.service.CancelOutstandingWorkerPolls(ctx, &matching.CancelOutstandingWorkerPollsRequest{
		NamespaceId: probe.ns, TaskQueue: probe.queue, TaskQueueType: probe.kind, WorkerInstanceKey: worker, WorkerIdentity: worker,
	})
	if err != nil {
		return err
	}
	if response.CancelledCount != count {
		return fmt.Errorf("shutdown canceled %d, want %d", response.CancelledCount, count)
	}
	return probe.history(ctx, worker, false)
}

func (probe pollProbe) deadlines(ctx context.Context) error {
	for _, limit := range []time.Duration{2500 * time.Millisecond, 800 * time.Millisecond} {
		worker := uuid.NewString()
		bounded, cancel := context.WithTimeout(ctx, limit)
		start := time.Now()
		err := probe.poll(bounded, uuid.NewString(), worker)
		elapsed := time.Since(start)
		cancel()
		if err != nil || elapsed < limit-1400*time.Millisecond || elapsed > limit-300*time.Millisecond {
			return fmt.Errorf("deadline %s returned after %s: %v", limit, elapsed, err)
		}
		if err := probe.shutdown(ctx, worker, 0); err != nil {
			return err
		}
	}
	unbounded, cancel := context.WithCancel(context.WithoutCancel(ctx))
	defer cancel()
	watchdog := time.AfterFunc(3*time.Second, cancel)
	defer watchdog.Stop()
	err := probe.poll(unbounded, uuid.NewString(), uuid.NewString())
	if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "Context timeout is not set." {
		return fmt.Errorf("missing deadline: %v", err)
	}
	fmt.Printf("%s verified buffered, sub-second and absent deadlines\n", probe.kind)
	return nil
}

func (probe pollProbe) start(ctx context.Context, id, worker string) (<-chan error, error) {
	result := make(chan error, 1)
	go func() { result <- probe.poll(ctx, id, worker) }()
	return result, probe.history(ctx, worker, true)
}

func awaitEmptyPoll(result <-chan error) error {
	select {
	case err := <-result:
		return err
	case <-time.After(3 * time.Second):
		return errors.New("poll did not return after cancellation")
	}
}

func (probe pollProbe) cancellation(ctx context.Context) error {
	bounded, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	id, older, newer := uuid.NewString(), uuid.NewString(), uuid.NewString()
	first, err := probe.start(bounded, id, older)
	if err != nil {
		return err
	}
	second, err := probe.start(bounded, id, newer)
	if err != nil {
		return err
	}
	for range 2 {
		_, err := probe.service.CancelOutstandingPoll(ctx, &matching.CancelOutstandingPollRequest{
			NamespaceId: probe.ns, TaskQueue: probe.queue, TaskQueueType: probe.kind, PollerId: id,
		})
		if err != nil {
			return err
		}
	}
	if err := awaitEmptyPoll(second); err != nil {
		return err
	}
	if err := probe.history(ctx, newer, true); err != nil {
		return err
	}
	if err := probe.shutdown(ctx, newer, 0); err != nil {
		return err
	}
	if err := probe.shutdown(ctx, older, 1); err != nil {
		return fmt.Errorf("earlier poll sharing ID: %w", err)
	}
	if err := awaitEmptyPoll(first); err != nil {
		return err
	}
	late, stop := context.WithTimeout(ctx, 6*time.Second)
	defer stop()
	start := time.Now()
	if err := probe.poll(late, id, older); err != nil || time.Since(start) > 2*time.Second {
		return fmt.Errorf("late worker poll: %v", err)
	}
	fmt.Printf("%s verified poll ID cancellation, worker shutdown and late rejection\n", probe.kind)
	return probe.shutdown(ctx, older, 0)
}

func (probe pollProbe) disconnect(ctx context.Context) error {
	worker := uuid.NewString()
	bounded, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	result, err := probe.start(bounded, uuid.NewString(), worker)
	if err != nil {
		return err
	}
	cancel()
	if err := awaitEmptyPoll(result); status.Code(err) != codes.Canceled {
		return fmt.Errorf("client cancellation: %v", err)
	}
	if err := probe.history(ctx, worker, true); err != nil {
		return err
	}
	return probe.shutdown(ctx, worker, 0)
}
