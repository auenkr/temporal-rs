package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	tokenpb "go.temporal.io/server/api/token/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

func HistoryStandaloneReuseRace(original string) Scenario {
	return standaloneReuseScenario(original, "history_standalone_reuse_race", false)
}

func HistoryStandaloneReuseToken(original string) Scenario {
	return standaloneReuseScenario(original, "history_standalone_reuse_token", false)
}

func HistoryStandaloneReuseCanceled(original string) Scenario {
	return standaloneReuseScenario(original, "history_standalone_reuse_canceled", true)
}

func HistoryStandaloneReuseTerminated(original string) Scenario {
	return standaloneReuseScenario(original, "history_standalone_reuse_terminated", false)
}

func standaloneReuseScenario(original, name string, canceled bool) Scenario {
	return Scenario{Name: name, Once: true, Run: func(ctx context.Context, env *Env) error {
		conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
		if err != nil {
			return err
		}
		defer conn.Close()
		api := wf.NewWorkflowServiceClient(conn)
		from := original
		modes := []bool{false}
		if name == "history_standalone_reuse_terminated" {
			modes = []bool{true, false}
			canceled = true
		}
		for _, terminate := range modes {
			for _, to := range []string{original, cluster.Go, original} {
				if err := reuseTokenCase(ctx, env, api, to, canceled && !terminate, terminate, name == "history_standalone_reuse_race"); err != nil {
					return fmt.Errorf("reuse token %s -> %s terminate=%t: %w", from, to, terminate, err)
				}
				fmt.Printf("reuse predecessor %s -> %s terminate=%t canceled=%t preserved=true\n", from, to, terminate, canceled && !terminate)
				from = to
			}
		}
		return nil
	}}
}

func reuseTokenCase(ctx context.Context, env *Env, api wf.WorkflowServiceClient, to string, canceled, terminate, race bool) error {
	id := "token-reuse-" + uuid.NewString()
	request := &wf.StartActivityExecutionRequest{
		Namespace: env.Namespace, ActivityId: id, RequestId: uuid.NewString(), Identity: "reuse-worker", RequestEagerExecution: true,
		TaskQueue: &tq.TaskQueue{Name: id}, ActivityType: &common.ActivityType{Name: "reuse"}, StartToCloseTimeout: durationpb.New(time.Minute),
		IdReusePolicy: enums.ACTIVITY_ID_REUSE_POLICY_ALLOW_DUPLICATE, RetryPolicy: &common.RetryPolicy{MaximumAttempts: 1},
	}
	start := func(concurrent bool) (*wf.PollActivityTaskQueueResponse, error) {
		var response *wf.StartActivityExecutionResponse
		var err error
		if concurrent {
			response, err = raceClosedActivity(ctx, api, request)
		} else {
			response, err = api.StartActivityExecution(ctx, request)
		}
		task := response.GetEagerActivityTask()
		var token tokenpb.Task
		var ref persistence.ChasmComponentRef
		if err != nil || !response.GetStarted() || response.GetRunId() == "" || task.GetActivityRunId() != response.GetRunId() || task.GetAttempt() != 1 ||
			proto.Unmarshal(task.GetTaskToken(), &token) != nil || proto.Unmarshal(token.GetComponentRef(), &ref) != nil ||
			ref.GetBusinessId() != id || ref.GetRunId() != response.GetRunId() || ref.GetNamespaceId() == "" || token.GetActivityAttemptStamp() != 1 {
			return nil, fmt.Errorf("start request=%s run=%s ref=%v: %v", request.RequestId, response.GetRunId(), &ref, err)
		}
		return task, nil
	}
	complete := func(task *wf.PollActivityTaskQueueResponse, value string) error {
		_, err := api.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: env.Namespace, Identity: request.Identity,
			TaskToken: task.TaskToken, Result: &common.Payloads{Payloads: []*common.Payload{{Data: []byte(value)}}}})
		return err
	}
	details := &common.Payloads{Payloads: []*common.Payload{{Data: []byte("worker acknowledgment")}}}
	wantFailure := &failure.Failure{Message: "Activity canceled", FailureInfo: &failure.Failure_CanceledFailureInfo{CanceledFailureInfo: &failure.CanceledFailureInfo{Identity: "operator", Details: details}}}
	var closed *timestamppb.Timestamp
	if terminate {
		wantFailure = &failure.Failure{Message: "stop original", FailureInfo: &failure.Failure_TerminatedFailureInfo{TerminatedFailureInfo: &failure.TerminatedFailureInfo{Identity: "operator"}}}
	}
	verify := func(run, want, result string) error {
		response, err := api.DescribeActivityExecution(ctx, &wf.DescribeActivityExecutionRequest{Namespace: env.Namespace, ActivityId: id, RunId: run, IncludeOutcome: true})
		if err != nil || response.GetInfo().GetRunId() != want || response.GetInfo().GetActivityId() != id || response.GetInfo().GetAttempt() != 1 {
			return fmt.Errorf("describe run=%s want=%s: %v err=%v", run, want, response, err)
		}
		if terminate && result == "old" {
			info := response.Info
			if info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_TERMINATED || info.GetCloseTime() == nil || (closed != nil && !proto.Equal(closed, info.GetCloseTime())) ||
				response.GetOutcome().GetRetryState() != enums.RETRY_STATE_UNSPECIFIED || !proto.Equal(response.GetOutcome().GetFailure(), wantFailure) {
				return fmt.Errorf("wrong terminated predecessor: %v", response)
			}
			closed = info.GetCloseTime()
		} else if canceled && result == "old" {
			info := response.Info
			if info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_CANCELED || info.GetCanceledReason() != "stop original" || info.GetCloseTime() == nil ||
				(closed != nil && !proto.Equal(closed, info.GetCloseTime())) || response.GetOutcome().GetRetryState() != enums.RETRY_STATE_UNSPECIFIED || !proto.Equal(response.GetOutcome().GetFailure(), wantFailure) {
				return fmt.Errorf("wrong canceled predecessor: %v", response)
			}
			closed = info.GetCloseTime()
		} else if result == "" {
			if response.Info.GetRunState() != enums.PENDING_ACTIVITY_STATE_STARTED || response.Outcome != nil {
				return fmt.Errorf("new run not started: %v", response)
			}
		} else if response.Info.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_COMPLETED || !proto.Equal(response.GetOutcome().GetResult(), &common.Payloads{Payloads: []*common.Payload{{Data: []byte(result)}}}) {
			return fmt.Errorf("wrong closed result for %s: %v", want, response)
		}
		return nil
	}
	old, err := start(false)
	if err != nil {
		return err
	}
	ack := func() error {
		_, err := api.RespondActivityTaskCanceled(ctx, &wf.RespondActivityTaskCanceledRequest{Namespace: env.Namespace, TaskToken: old.TaskToken, Identity: request.Identity, Details: details})
		return err
	}
	termination := &wf.TerminateActivityExecutionRequest{Namespace: env.Namespace, ActivityId: id, RunId: old.ActivityRunId, Identity: "operator", Reason: "stop original", RequestId: uuid.NewString()}
	if terminate {
		if _, err := api.TerminateActivityExecution(ctx, termination); err != nil {
			return fmt.Errorf("terminate started activity: %w", err)
		}
		if err := verify(old.ActivityRunId, old.ActivityRunId, "old"); err != nil {
			return err
		}
	} else if canceled {
		_, err = api.RequestCancelActivityExecution(ctx, &wf.RequestCancelActivityExecutionRequest{Namespace: env.Namespace, ActivityId: id, RunId: old.ActivityRunId, Identity: "operator", Reason: "stop original", RequestId: uuid.NewString()})
		if err != nil {
			return fmt.Errorf("request cancellation: %w", err)
		}
		if err := ack(); err != nil {
			return fmt.Errorf("acknowledge cancellation: %w", err)
		}
		if err := verify(old.ActivityRunId, old.ActivityRunId, "old"); err != nil {
			return err
		}
	} else if err := complete(old, "old"); err != nil {
		return err
	}
	if err := env.Cluster.SwapHistory(ctx, to); err != nil {
		return err
	}
	if err := eventually(ctx, 15*time.Second, func() error { return verify(old.ActivityRunId, old.ActivityRunId, "old") }); err != nil {
		return err
	}
	if terminate {
		if _, err := api.TerminateActivityExecution(ctx, termination); err != nil {
			return fmt.Errorf("termination replay: %w", err)
		}
		other := proto.Clone(termination).(*wf.TerminateActivityExecutionRequest)
		other.RequestId = uuid.NewString()
		if _, err := api.TerminateActivityExecution(ctx, other); status.Code(err) != codes.NotFound || status.Convert(err).Message() != "activity not found for ID: "+id {
			return fmt.Errorf("different termination request: %v", err)
		}
		if err := verify(old.ActivityRunId, old.ActivityRunId, "old"); err != nil {
			return err
		}
		fmt.Printf("termination replay=accepted distinct=NotFound preserved=true run=%s\n", old.ActivityRunId)
	}
	before, err := reuseSnapshot(ctx, id, old.ActivityRunId, 1)
	if err != nil {
		return err
	}
	replay, err := api.StartActivityExecution(ctx, request)
	if err != nil || replay.GetStarted() || replay.GetRunId() != old.ActivityRunId || replay.GetEagerActivityTask() != nil {
		return fmt.Errorf("identical closed replay %v: %v", replay, err)
	}
	if after, err := reuseSnapshot(ctx, id, old.ActivityRunId, 1); err != nil || after != before {
		return fmt.Errorf("replay changed old execution or pointer: %v", err)
	}
	fmt.Printf("reuse-token old=%s replay-started=false pointer=unchanged\n", old.ActivityRunId)
	request.RequestId = uuid.NewString()
	fresh, err := start(race)
	if err != nil || fresh.GetActivityRunId() == old.ActivityRunId {
		return fmt.Errorf("distinct ALLOW_DUPLICATE: %v", err)
	}
	for _, result := range []string{"", "new"} {
		if result != "" {
			if err := complete(fresh, result); err != nil {
				return err
			}
		}
		before, err := reuseSnapshot(ctx, id, fresh.ActivityRunId, 2)
		if err != nil {
			return err
		}
		err = complete(old, "stale")
		if status.Code(err) != codes.NotFound || status.Convert(err).Message() != "activity not found for ID: "+id {
			return fmt.Errorf("stale old completion: %v", err)
		}
		if after, err := reuseSnapshot(ctx, id, fresh.ActivityRunId, 2); err != nil || after != before {
			return fmt.Errorf("stale token changed execution or pointer: %v", err)
		}
		if canceled || terminate {
			if err := ack(); status.Code(err) != codes.NotFound || status.Convert(err).Message() != "activity not found for ID: "+id {
				return fmt.Errorf("stale cancellation acknowledgment: %v", err)
			}
			if after, err := reuseSnapshot(ctx, id, fresh.ActivityRunId, 2); err != nil || after != before {
				return fmt.Errorf("stale acknowledgment changed execution or pointer: %v", err)
			}
		}
		if err := verify(old.ActivityRunId, old.ActivityRunId, "old"); err != nil {
			return err
		}
		for _, run := range []string{"", fresh.ActivityRunId} {
			if err := verify(run, fresh.ActivityRunId, result); err != nil {
				return err
			}
		}
		fmt.Printf("reuse-token old=%s new=%s completed=%t stale=NotFound pointer=unchanged\n", old.ActivityRunId, fresh.ActivityRunId, result != "")
	}
	return nil
}

func reuseSnapshot(ctx context.Context, id, current string, count int) (string, error) {
	rows, err := executionRows(ctx, "", id, current, `SELECT jsonb_build_object(
 'pointer',(SELECT to_jsonb(p) || jsonb_build_object('xmin',p.xmin::text) FROM current_chasm_executions p WHERE business_id=:'wid'),
 'runs',(SELECT jsonb_agg(to_jsonb(e) ORDER BY run_id) FROM executions e WHERE workflow_id=:'wid'),
 'nodes',(SELECT jsonb_agg(to_jsonb(n) ORDER BY run_id,chasm_path) FROM chasm_node_maps n WHERE workflow_id=:'wid'))
 WHERE (SELECT run_id FROM current_chasm_executions WHERE business_id=:'wid')=uuid_send(:'rid'::uuid)
 AND (SELECT count(*) FROM executions WHERE workflow_id=:'wid')=`+fmt.Sprint(count)+`;`)
	if err != nil || rows == "" {
		return "", fmt.Errorf("expected current=%s runs=%d: %v", current, count, err)
	}
	return rows, nil
}
