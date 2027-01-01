package scenarios

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	command "go.temporal.io/api/command/v1"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	matching "go.temporal.io/server/api/matchingservice/v1"
	queuepb "go.temporal.io/server/api/taskqueue/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Separate namespace so early polls cannot mask a missing receipt or change
// the exact per-operation counters in the post-connectivity control.
type reconnectProbe struct {
	env   *Env
	ns    string
	queue string
	check func() error
}

func (e *Env) prepareReconnect(ctx context.Context, route func(string, string, string, int, enums.TaskQueueType) (string, error), root, child string) (*reconnectProbe, error) {
	env, err := setupNamespace(ctx, e.Cluster, "reconnect-"+uuid.NewString(), false)
	if err != nil {
		return nil, err
	}
	ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		env.Close()
		return nil, err
	}
	p := &reconnectProbe{env: env, ns: ns.GetNamespaceInfo().GetId()}
	p.check = func() error {
		for part, want := range []string{root, child} {
			got, err := route(env.Namespace, p.ns, p.queue, part, enums.TASK_QUEUE_TYPE_WORKFLOW)
			if err != nil || got != want {
				return fmt.Errorf("early partition %d owner %q want %q: %v", part, got, want, err)
			}
		}
		return nil
	}
	if err := eventually(ctx, 45*time.Second, func() error {
		p.queue = "early" + strings.ReplaceAll(uuid.NewString(), "-", "")
		return p.check()
	}); err != nil {
		env.Close()
		return nil, err
	}
	return p, nil
}

// Alternate an untouched queue with one that already forwarded a poll before
// drain. The latter must have a root receipt and a clean empty cancellation.
func (p *reconnectProbe) preload(ctx context.Context, root, child matching.MatchingServiceClient) error {
	trial := os.Getenv("MATCHING_RECONNECT_TRIAL")
	if os.Getenv("MATCHING_RECONNECT_BACKLOG") != "true" && os.Getenv("MATCHING_RECONNECT_DIRECT") != "true" && trial != "2" && trial != "4" {
		return nil
	}
	probe := pollProbe{root, p.env.Namespace, p.ns, &tq.TaskQueue{Name: p.queue, Kind: enums.TASK_QUEUE_KIND_NORMAL}, enums.TASK_QUEUE_TYPE_WORKFLOW}
	from := probe
	from.service = child
	from.queue = &tq.TaskQueue{Name: "/_sys/" + p.queue + "/1", Kind: enums.TASK_QUEUE_KIND_NORMAL}
	return endForwardedPoll(ctx, probe, from, 1, true)
}

func (p *reconnectProbe) compareRoutes(ctx context.Context, direct *reconnectProbe, control *pollClient, root, child matching.MatchingServiceClient, pair string, drain time.Time) error {
	if err := eventually(ctx, 30*time.Second, p.check); err != nil {
		return err
	}
	if direct != nil {
		if err := eventually(ctx, 30*time.Second, direct.check); err != nil {
			return err
		}
	}
	joined := time.Now()
	if direct == nil {
		return p.measure(ctx, control, root, child, pair, "forwarded", drain, joined)
	}
	done := make(chan error, 1)
	go func() { done <- direct.measure(ctx, control, root, root, pair, "direct", drain, joined) }()
	err := p.measure(ctx, control, root, child, pair, "forwarded", drain, joined)
	return errors.Join(err, <-done)
}

func (p *reconnectProbe) measure(ctx context.Context, control *pollClient, root, target matching.MatchingServiceClient, pair, path string, drain, joined time.Time) error {
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	queue := "/_sys/" + p.queue + "/1"
	if path == "direct" {
		queue = p.queue
	}
	watch, finish := context.WithCancel(ctx)
	defer finish()
	load := make(chan loadObservation, 1)
	if os.Getenv("MATCHING_RECONNECT_DIRECT") == "true" {
		go func() { load <- p.observeLoad(watch, root, joined) }()
	} else {
		load <- loadObservation{loaded: -1, backlog: -1}
	}
	type observation struct {
		at  time.Time
		err error
	}
	connected := make(chan observation, 1)
	go func() {
		err := eventually(ctx, 30*time.Second, func() error { return control.checkRootConnection(ctx) })
		connected <- observation{time.Now(), err}
	}()
	id := uuid.NewString()
	submitted := time.Now()
	run, err := p.env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID: id, TaskQueue: p.queue, WorkflowTaskTimeout: lostTaskTimeout, WorkflowExecutionTimeout: 2 * time.Minute,
	}, completeWorkflow, id)
	if err != nil {
		return err
	}
	accepted := time.Now()
	// Distinguish a confirmed missing marker after acceptance from a
	// connection already observed before the first delivery poll.
	marker := control.checkRootConnection(ctx)
	if marker != nil && !strings.HasPrefix(marker.Error(), "no child user data request") {
		return marker
	}
	fmt.Printf("reconnect pair=%s marker_at_acceptance=%t\n", pair, marker == nil)
	var firstPoll time.Time
	for attempt := 1; ; attempt++ {
		start := time.Now()
		if attempt == 1 {
			firstPoll = start
		}
		// Matching reserves a second for its empty reply. Each poll must
		// finish within the original five seconds, even during recovery.
		bounded, stop := context.WithTimeout(ctx, livePollLimit+900*time.Millisecond)
		task, err := target.PollWorkflowTaskQueue(bounded, &matching.PollWorkflowTaskQueueRequest{
			NamespaceId: p.ns, PollerId: uuid.NewString(),
			PollRequest: &wf.PollWorkflowTaskQueueRequest{Namespace: p.env.Namespace, Identity: "early", TaskQueue: &tq.TaskQueue{Name: queue, Kind: enums.TASK_QUEUE_KIND_NORMAL}},
		})
		stop()
		received := time.Now()
		if err != nil || received.Sub(start) > livePollLimit {
			return fmt.Errorf("%s early poll %d after %s: %v", pair, attempt, received.Sub(start), err)
		}
		if proto.Size(task) == 0 {
			fmt.Printf("reconnect empty pair=%s path=%s poll=%d elapsed=%s\n", pair, path, attempt, received.Sub(start))
			continue
		}
		finish()
		sample := <-load
		if sample.err != nil {
			return sample.err
		}
		if task.GetWorkflowExecution().GetWorkflowId() != id || task.GetWorkflowExecution().GetRunId() != run.GetRunID() || task.GetAttempt() != 1 || task.GetStartedEventId() != 3 || len(task.GetTaskToken()) == 0 {
			return fmt.Errorf("%s invalid early receipt %v attempt=%d started=%d", pair, task.GetWorkflowExecution(), task.GetAttempt(), task.GetStartedEventId())
		}
		_, err = p.env.Client.WorkflowService().RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{
			Namespace: p.env.Namespace, TaskToken: task.TaskToken, Identity: "early",
			Commands: []*command.Command{{CommandType: enums.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
				Attributes: &command.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &command.CompleteWorkflowExecutionCommandAttributes{}},
			}},
		})
		if err != nil {
			return err
		}
		for _, event := range []enums.EventType{enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, enums.EVENT_TYPE_WORKFLOW_TASK_STARTED, enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED} {
			if err := p.env.wantEvents(ctx, run, event, 1); err != nil {
				return err
			}
		}
		obs := <-connected
		if obs.err != nil {
			return obs.err
		}
		fmt.Printf("reconnect pair=%s trial=%s path=%s loaded_ms=%d backlog_ms=%d marker_at_acceptance=%t submit_ms=%d accepted_ms=%d poll_ms=%d observed_ms=%d first_within_5s=%t polls=%d receipt_ms=%d since_join_ms=%d interruption_ms=%d starts=1\n",
			pair, os.Getenv("MATCHING_RECONNECT_TRIAL"), path, sample.loaded, sample.backlog, marker == nil, submitted.Sub(joined).Milliseconds(), accepted.Sub(joined).Milliseconds(), firstPoll.Sub(joined).Milliseconds(), obs.at.Sub(joined).Milliseconds(),
			attempt == 1 && received.Sub(accepted) <= livePollLimit, attempt, received.Sub(start).Milliseconds(), received.Sub(joined).Milliseconds(), received.Sub(drain).Milliseconds())
		return nil
	}
}

type loadObservation struct {
	loaded, backlog int64
	err             error
}

// OnlyIfLoaded avoids creating the partition being timed. A sync match can
// finish between samples without a visible positive backlog.
func (p *reconnectProbe) observeLoad(ctx context.Context, root matching.MatchingServiceClient, joined time.Time) loadObservation {
	obs := loadObservation{loaded: -1, backlog: -1}
	req := &matching.DescribeTaskQueuePartitionRequest{
		NamespaceId: p.ns, OnlyIfLoaded: true, ReportStats: true,
		TaskQueuePartition: &queuepb.TaskQueuePartition{
			TaskQueue: p.queue, TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW,
			PartitionId: &queuepb.TaskQueuePartition_NormalPartitionId{NormalPartitionId: 0},
		},
		Versions: &tq.TaskQueueVersionSelection{Unversioned: true},
	}
	for ctx.Err() == nil {
		res, err := root.DescribeTaskQueuePartition(ctx, req)
		if ctx.Err() != nil {
			break
		}
		if err != nil && status.Code(err) != codes.FailedPrecondition {
			obs.err = err
			break
		}
		if err == nil {
			stats := res.VersionsInfoInternal[""].GetPhysicalTaskQueueInfo().GetTaskQueueStats()
			if stats != nil && obs.loaded < 0 {
				obs.loaded = time.Since(joined).Milliseconds()
			}
			if stats.GetApproximateBacklogCount() > 0 {
				obs.backlog = time.Since(joined).Milliseconds()
				break
			}
		}
		select {
		case <-ctx.Done():
		case <-time.After(25 * time.Millisecond):
		}
	}
	return obs
}
