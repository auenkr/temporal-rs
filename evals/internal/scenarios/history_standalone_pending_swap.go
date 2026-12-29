package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	tokenpb "go.temporal.io/server/api/token/v1"
	activitypb "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

func HistoryStandalonePendingSwap(original string) Scenario {
	return standaloneReplacement(original, "history_standalone_pending_swap")
}

func HistoryStandaloneUnsentSwap(original string) Scenario {
	return standaloneReplacement(original, "history_standalone_unsent_swap")
}

func HistoryStandaloneLostAckPartitions(original string) Scenario {
	return standaloneReplacement(original, "history_standalone_lost_ack_partitions")
}

func HistoryStandaloneReuseSwap(original string) Scenario {
	return standaloneReplacement(original, "history_standalone_reuse_swap")
}

func HistoryStandaloneLostAckCancel(original string) Scenario {
	return standaloneReplacement(original, "history_standalone_lost_ack_cancel")
}

func HistoryStandaloneLostAck(original string) Scenario {
	return standaloneReplacement(original, "history_standalone_lost_ack")
}

func standaloneReplacement(original, name string) Scenario {
	return Scenario{Name: name, Once: true, Run: func(ctx context.Context, env *Env) error {
		conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
		if err != nil {
			return err
		}
		defer conn.Close()
		api := wf.NewWorkflowServiceClient(conn)
		_, err = chainSQL(ctx, "", `CREATE TABLE pending_attempt_audit(seq bigserial PRIMARY KEY, activity text, run bytea, attempt bytea);
CREATE FUNCTION capture_pending_attempt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF TG_OP='INSERT' OR NEW.data IS DISTINCT FROM OLD.data THEN
  INSERT INTO pending_attempt_audit(activity,run,attempt) VALUES(NEW.workflow_id,NEW.run_id,NEW.data);
 END IF;
 RETURN NEW;
END; $$;
CREATE TRIGGER pending_attempt AFTER INSERT OR UPDATE ON chasm_node_maps FOR EACH ROW
WHEN (NEW.workflow_id LIKE 'pending-swap-%' AND NEW.chasm_path=convert_to('LastAttempt','UTF8')) EXECUTE FUNCTION capture_pending_attempt();`)
		if err != nil {
			return err
		}
		from := original
		replacements := []string{original, cluster.Go, original}
		if os.Getenv("MATCHING_CROSS_ONLY") == "true" {
			if name != "history_standalone_lost_ack" || os.Getenv("MATCHING_DRAIN") != "spaced" {
				return fmt.Errorf("cross-only requires spaced lost-ack polling")
			}
			replacements = []string{cluster.Go}
			if original == cluster.Go {
				replacements[0] = cluster.Rust
			}
		}
		for _, to := range replacements {
			if err := pendingSwapCase(ctx, env, api, from, to, name); err != nil {
				return fmt.Errorf("pending %s -> %s: %w", from, to, err)
			}
			from = to
		}
		return nil
	}}
}

func pendingSwapCase(ctx context.Context, env *Env, api wf.WorkflowServiceClient, from, to, scenario string) error {
	id := "pending-swap-" + uuid.NewString()
	route := os.Getenv("PARTITION_THREE_ROUTE")
	if route != "" {
		if (route != "local" && route != "forward") || os.Getenv("ACK_TRACE") != "true" || os.Getenv("MATCHING_RECEIVER") == "" || os.Getenv("GITHUB_ACTIONS") != "true" {
			return fmt.Errorf("invalid partition three case")
		}
		id = "pending-swap-p3-" + route + "-" + uuid.NewString()
	}
	queue := &taskqueuepb.TaskQueue{Name: id}
	input := &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte(id)}}}
	request := &wf.StartActivityExecutionRequest{
		Namespace: env.Namespace, ActivityId: id, RequestId: uuid.NewString(), Identity: "pending-submitter",
		TaskQueue: queue, ActivityType: &commonpb.ActivityType{Name: "pending"}, Input: input,
		StartToCloseTimeout: durationpb.New(time.Minute), RetryPolicy: &commonpb.RetryPolicy{MaximumAttempts: 1},
	}
	durablePrefix := os.Getenv("PARTITION_THREE_ACK1") == "true"
	if durablePrefix {
		if route != "forward" || os.Getenv("PARTITION_THREE_CRASH") != "true" || scenario != "history_standalone_lost_ack" {
			return fmt.Errorf("durable prefix requires forwarded lost acknowledgement and crash")
		}
		request.StartToCloseTimeout = durationpb.New(2 * time.Minute)
	}
	var old *retiredActivity
	waitSwap := scenario == "history_standalone_wait_swap"
	if scenario == "history_standalone_reuse_swap" || waitSwap {
		var err error
		old, err = retireActivity(ctx, api, request)
		if err != nil {
			return err
		}
		request.IdReusePolicy = enumspb.ACTIVITY_ID_REUSE_POLICY_ALLOW_DUPLICATE
	}
	start, err := api.StartActivityExecution(ctx, request)
	if err != nil || !start.GetStarted() || start.GetRunId() == "" || start.GetEagerActivityTask() != nil {
		return fmt.Errorf("start %v: %v", start, err)
	}
	query := &wf.DescribeActivityExecutionRequest{Namespace: env.Namespace, ActivityId: id, RunId: start.GetRunId(), IncludeOutcome: true}
	gated := scenario != "history_standalone_pending_swap" && old == nil
	if !gated {
		if err := wantStoredTask(ctx, queue.Name); err != nil {
			return fmt.Errorf("Matching backlog: %w", err)
		}
	}
	if old != nil {
		if err := old.checkQueues(ctx, query); err != nil {
			return err
		}
	}
	before, err := api.DescribeActivityExecution(ctx, query)
	if err != nil || !pendingScheduled(before, query) {
		return fmt.Errorf("not scheduled before replacement %v: %v", before, err)
	}
	previous := env.Cluster.PIDs()
	var partitions []pollProbe
	partitionCheck := scenario == "history_standalone_lost_ack_partitions"
	if gated {
		if err := replaceGated(ctx, env, query, to, scenario == "history_standalone_lost_ack" || partitionCheck || scenario == "history_standalone_lost_ack_cancel"); err != nil {
			return err
		}
		if partitionCheck {
			matchingConn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
			if err != nil {
				return err
			}
			defer matchingConn.Close()
			partitions, err = deliveryPartitions(ctx, query, matchingConn)
			if err != nil {
				return err
			}
		}
	} else if err := env.Cluster.SwapHistory(ctx, to); err != nil {
		return err
	}
	current := env.Cluster.PIDs()
	for _, service := range []string{"history", "frontend", "matching", "worker"} {
		if previous[service] <= 0 || current[service] <= 0 || (current[service] != previous[service]) != (service == "history") {
			return fmt.Errorf("unexpected replacement %v -> %v", previous, current)
		}
	}
	var after *wf.DescribeActivityExecutionResponse
	if err := eventually(ctx, 15*time.Second, func() error {
		var probeErr error
		after, probeErr = api.DescribeActivityExecution(ctx, query)
		return probeErr
	}); err != nil {
		return err
	}
	if !pendingScheduled(after, query) || !proto.Equal(before.GetInfo().GetScheduleTime(), after.GetInfo().GetScheduleTime()) {
		return fmt.Errorf("scheduled state changed %v -> %v", before, after)
	}
	fmt.Printf("%s %s->%s run=%s history=%d->%d scheduled=true\n", scenario, from, to, query.RunId, previous["history"], current["history"])
	if scenario == "history_standalone_lost_ack_cancel" {
		return cancelBeforePickup(ctx, api, query)
	}
	if old != nil {
		if err := old.rejectStale(ctx, api, query); err != nil {
			return err
		}
	}
	if waitSwap {
		if err := unchangedActivityWait(ctx, api, old.query, old.closed); err != nil {
			return err
		}
	}
	mode := os.Getenv("MATCHING_DRAIN")
	receiver := os.Getenv("MATCHING_RECEIVER")
	trace := os.Getenv("ACK_TRACE") == "true"
	if trace && (os.Getenv("GITHUB_ACTIONS") != "true" || mode != "spaced" || (receiver != "" && route == "") || scenario != "history_standalone_lost_ack") {
		return fmt.Errorf("invalid FIFO trace fixture")
	}
	seen := 0
	traceEvents := func(phase string) error {
		events, err := env.Cluster.MatchingFIFO(id)
		if err != nil || len(events) < seen {
			return fmt.Errorf("reading FIFO trace: %v", err)
		}
		for _, event := range events[seen:] {
			fmt.Printf("%s %s\n", phase, event)
		}
		seen = len(events)
		return nil
	}
	if receiver != "" && (mode != "spaced" || os.Getenv("MATCHING_CROSS_ONLY") != "true" || (receiver != cluster.Go && receiver != cluster.Rust)) {
		return fmt.Errorf("invalid Matching replacement %q", receiver)
	}
	var deliveries []matchingDelivery
	if mode != "" {
		if scenario != "history_standalone_lost_ack" || (mode != "observe" && mode != "spaced") {
			return fmt.Errorf("invalid drain mode %q for %s", mode, scenario)
		}
		deliveries, err = lostAckRows(ctx, id)
		if err != nil || len(deliveries) != 2 || deliveries[0].Key == deliveries[1].Key {
			return fmt.Errorf("expected two physical rows before pickup, got %d: %v", len(deliveries), err)
		}
		if trace {
			prefix := func(key string) string { return key[:strings.LastIndexByte(key, ':')] }
			fmt.Printf("placement same=%t queue=%s\n", prefix(deliveries[0].Key) == prefix(deliveries[1].Key), id)
			if route != "" {
				ids := map[int64]bool{deliveries[0].ID: true, deliveries[1].ID: true}
				if prefix(deliveries[0].Key) != prefix(deliveries[1].Key) || !strings.Contains(deliveries[0].Key, hex.EncodeToString([]byte("/_sys/"+id+"/3"))) || !ids[1] || !ids[2] {
					return fmt.Errorf("expected partition 3 IDs 1 and 2")
				}
				if err := partitionThreeLevels(ctx, id, "staged"); err != nil {
					return err
				}
			}
		}
		if mode == "spaced" {
			if err := drainInterval(ctx); err != nil {
				return err
			}
		}
	}
	poll := &wf.PollActivityTaskQueueRequest{Namespace: env.Namespace, TaskQueue: queue, Identity: "pending-worker"}
	pollCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
	task, err := api.PollActivityTaskQueue(pollCtx, poll)
	cancel()
	if err != nil || task.GetActivityId() != id || task.GetActivityRunId() != query.RunId || task.GetAttempt() != 1 || task.GetStartedTime() == nil || !proto.Equal(task.GetInput(), input) {
		return fmt.Errorf("pickup %v: %v", task, err)
	}
	var token tokenpb.Task
	if err := proto.Unmarshal(task.GetTaskToken(), &token); err != nil || len(token.GetComponentRef()) == 0 || token.GetActivityAttemptStamp() != 1 || token.GetActivityId() != id {
		return fmt.Errorf("invalid poll token: %v", err)
	}
	started, err := api.DescribeActivityExecution(ctx, query)
	if err != nil || started.GetInfo().GetRunState() != enumspb.PENDING_ACTIVITY_STATE_STARTED || !proto.Equal(started.GetInfo().GetLastStartedTime(), task.GetStartedTime()) || started.GetInfo().GetLastWorkerIdentity() != poll.Identity {
		return fmt.Errorf("pickup state %v: %v", started, err)
	}
	if trace {
		if _, err := physicalSnapshot(ctx, query, deliveries, "pickup"); err != nil {
			return err
		}
	}
	if mode == "spaced" {
		if err := drainInterval(ctx); err != nil {
			return err
		}
		remaining, err := physicalRows(ctx, query, deliveries, "started")
		if err != nil || (!trace && receiver == "" && len(remaining) != 1) {
			return fmt.Errorf("expected one row before second poll, got %d: %v", len(remaining), err)
		}
		if trace {
			if err := traceEvents("first"); err != nil {
				return err
			}
		}
		if receiver != "" {
			if route != "" {
				if err := partitionThreeLevels(ctx, id, "started"); err != nil {
					return err
				}
				seen = 0
			}
			// Actions checks exact counts independently after both public delivery cases.
			deliveries = remaining
			if route != "" && os.Getenv("PARTITION_THREE_CRASH") == "true" {
				pid := current["matching"]
				if durablePrefix {
					if len(deliveries) != 1 || deliveries[0].ID != 2 {
						return fmt.Errorf("expected only ID 2 before durable prefix")
					}
					if err := eventually(ctx, 65*time.Second, func() error {
						info, lease, err := partitionThreeInfo(ctx, id)
						if err != nil {
							return err
						}
						if lease != "1" || info.AckLevel != 1 || len(info.Subqueues) == 0 || info.Subqueues[0].GetAckLevel() != 1 {
							return fmt.Errorf("waiting for persisted prefix lease=%s ack=%d", lease, info.AckLevel)
						}
						return nil
					}); err != nil {
						return err
					}
					stored, err := physicalRows(ctx, query, deliveries, "durable")
					if err != nil || len(stored) != 1 {
						return fmt.Errorf("expected unchanged ID 2 at durable prefix: %v", err)
					}
					if err := partitionThreeLevels(ctx, id, "durable"); err != nil {
						return err
					}
				}
				if err := env.Cluster.CrashMatching(pid); err != nil {
					return err
				}
				stored, err := physicalRows(ctx, query, deliveries, "dead")
				if err != nil || len(stored) != len(deliveries) {
					return fmt.Errorf("rows after Matching death %d, expected %d: %v", len(stored), len(deliveries), err)
				}
				if err := partitionThreeLevels(ctx, id, "dead"); err != nil {
					return err
				}
				if err := env.Cluster.StartMatchingReplacement(ctx, receiver, pid); err != nil {
					return err
				}
			} else if err := env.Cluster.SwapMatching(ctx, receiver); err != nil {
				return err
			}
			next := env.Cluster.PIDs()
			for _, service := range []string{"history", "frontend", "worker"} {
				if next[service] != current[service] {
					return fmt.Errorf("unexpected peer replacement %v -> %v", current, next)
				}
			}
			deliveries, err = physicalRows(ctx, query, deliveries, "replaced")
			if err != nil {
				return err
			}
			if route != "" {
				if err := partitionThreeLevels(ctx, id, "replaced"); err != nil {
					return err
				}
				if err := loadPartitionThree(ctx, id); err != nil {
					return err
				}
				if err := drainInterval(ctx); err != nil {
					return err
				}
			}
		}
	}
	duplicateCtx, stop := context.WithTimeout(ctx, 3*time.Second)
	duplicate, duplicateErr := api.PollActivityTaskQueue(duplicateCtx, &wf.PollActivityTaskQueueRequest{Namespace: env.Namespace, TaskQueue: queue, Identity: "second-worker"})
	stop()
	if ctx.Err() != nil || len(duplicate.GetTaskToken()) != 0 || (duplicateErr != nil && status.Code(duplicateErr) != codes.DeadlineExceeded) {
		return fmt.Errorf("second poll %v: %v", duplicate, duplicateErr)
	}
	if err := rejectPartitionDelivery(ctx, partitions, "started"); err != nil {
		return err
	}
	if old != nil {
		if err := old.probeReusePartitions(ctx, "started"); err != nil {
			return err
		}
	}
	var waiting chan activityWaitResult
	if waitSwap {
		if err := advancedActivityWait(ctx, api, query, before, started); err != nil {
			return err
		}
		waitCtx, cancelWait := context.WithTimeout(ctx, 10*time.Second)
		defer cancelWait()
		waiting = make(chan activityWaitResult, 1)
		go func() { waiting <- describeWithToken(waitCtx, api, query, started) }()
		select {
		case early := <-waiting:
			return fmt.Errorf("Describe returned before completion: %v %v", early.response, early.err)
		case <-time.After(500 * time.Millisecond):
		}
	}
	result := &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte("finished-" + id)}}}
	if _, err := api.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: env.Namespace, TaskToken: task.TaskToken, Identity: poll.Identity, Result: result}); err != nil {
		return err
	}
	var completedRows map[string]string
	if waitSwap {
		completedRows, err = canceledRows(ctx, query)
		if err != nil {
			return err
		}
	}
	closed, err := api.DescribeActivityExecution(ctx, query)
	if err != nil || closed.GetInfo().GetStatus() != enumspb.ACTIVITY_EXECUTION_STATUS_COMPLETED || closed.GetInfo().GetAttempt() != 1 || !proto.Equal(closed.GetOutcome().GetResult(), result) {
		return fmt.Errorf("completion %v: %v", closed, err)
	}
	if err := rejectPartitionDelivery(ctx, partitions, "completed"); err != nil {
		return err
	}
	if waitSwap {
		if err := compareActivityWait(ctx, query, completedRows, true, <-waiting, closed); err != nil {
			return err
		}
		if err := unchangedActivityWait(ctx, api, query, closed); err != nil {
			return err
		}
		fmt.Printf("wait %s->%s canceled=empty scheduled-token=started completion=woke completed=empty\n", from, to)
	}
	if old != nil {
		if err := old.probeReusePartitions(ctx, "completed"); err != nil {
			return err
		}
		if err := old.checkCompletion(ctx, api, query, &token, result); err != nil {
			return err
		}
	}
	if err := pendingAttemptAudit(ctx, query, task); err != nil {
		return err
	}
	fmt.Printf("pending %s->%s run=%s starts=1 completions=1 duplicate=false result=verified\n", from, to, query.RunId)
	if mode != "" {
		n, err := physicalSnapshot(ctx, query, deliveries, "completed")
		if err != nil {
			return err
		}
		if mode == "observe" {
			if err := drainInterval(ctx); err != nil {
				return err
			}
		} else if !trace && receiver == "" && n != 0 {
			return fmt.Errorf("%d rows remain after spaced polls", n)
		}
		left, err := physicalSnapshot(ctx, query, deliveries, "final")
		if err != nil || left > n {
			return fmt.Errorf("physical cleanup %d -> %d: %v", n, left, err)
		}
		if trace {
			if route != "" {
				if err := partitionThreeLevels(ctx, id, "final"); err != nil {
					return err
				}
			}
			return traceEvents("second")
		}
	}
	return nil
}

func pendingScheduled(saved *wf.DescribeActivityExecutionResponse, query *wf.DescribeActivityExecutionRequest) bool {
	info := saved.GetInfo()
	return info.GetRunId() == query.RunId && info.GetActivityId() == query.ActivityId && info.GetScheduleTime() != nil &&
		info.GetRunState() == enumspb.PENDING_ACTIVITY_STATE_SCHEDULED && info.GetAttempt() == 1 && info.GetLastStartedTime() == nil && !info.GetEagerExecutionAccepted()
}

func pendingAttemptAudit(ctx context.Context, query *wf.DescribeActivityExecutionRequest, task *wf.PollActivityTaskQueueResponse) error {
	rows, err := executionRows(ctx, "", query.ActivityId, query.RunId, `SELECT encode(attempt,'hex') FROM pending_attempt_audit WHERE activity=:'wid' AND run=uuid_send(:'rid'::uuid) ORDER BY seq;`)
	if err != nil {
		return err
	}
	changes := strings.Fields(rows)
	if len(changes) != 3 {
		return fmt.Errorf("expected scheduled, started and completed attempt writes, got %d", len(changes))
	}
	var requestID string
	for index, encoded := range changes {
		data, err := hex.DecodeString(encoded)
		if err != nil {
			return err
		}
		var attempt activitypb.ActivityAttemptState
		if err := proto.Unmarshal(data, &attempt); err != nil {
			return err
		}
		if attempt.GetCount() != 1 || attempt.GetStamp() != 1 || (attempt.GetCompleteTime() != nil) != (index == 2) {
			return fmt.Errorf("unexpected attempt change %d: %v", index, &attempt)
		}
		if index == 0 {
			if attempt.GetStartedTime() != nil || attempt.GetStartedStamp() != 0 || attempt.GetStartRequestId() != "" {
				return fmt.Errorf("started before poll: %v", &attempt)
			}
			continue
		}
		if index == 1 {
			requestID = attempt.GetStartRequestId()
		}
		if requestID == "" || attempt.GetStartRequestId() != requestID || attempt.GetStartedStamp() != 1 || !proto.Equal(attempt.GetStartedTime(), task.GetStartedTime()) {
			return fmt.Errorf("pickup changed at %d: %v", index, &attempt)
		}
	}
	return nil
}
