package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	errorpb "go.temporal.io/api/errordetails/v1"
	failure "go.temporal.io/api/failure/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func standaloneTerminals(ctx context.Context, active, standby *restoreCluster, name, ns string, held *failoverActivity, move func(int, int64) error) error {
	var delta *incrementalActivity
	if standby.activityRelay != nil {
		var err error
		delta, err = prepareIncremental(ctx, active, standby, name, ns, held)
		if err != nil {
			return err
		}
	}
	type trial struct {
		issuer string
		task   *wf.PollActivityTaskQueueResponse
		want   enums.ActivityExecutionStatus
	}
	var trials []trial
	for _, cell := range []*restoreCluster{active, standby} {
		if cell == standby {
			if err := move(1, 2); err != nil {
				return err
			}
			if delta != nil {
				if err := delta.verify(ctx, standby); err != nil {
					return err
				}
			}
		}
		for _, want := range []enums.ActivityExecutionStatus{enums.ACTIVITY_EXECUTION_STATUS_COMPLETED, enums.ACTIVITY_EXECUTION_STATUS_FAILED, enums.ACTIVITY_EXECUTION_STATUS_CANCELED} {
			id := uuid.NewString()
			if standby.outbound != nil && cell == standby && want == enums.ACTIVITY_EXECUTION_STATUS_COMPLETED {
				id = "outbound-" + id
			}
			if delta != nil && len(trials) == 0 {
				id = delta.barrier
			}
			start, err := cell.workflow.StartActivityExecution(ctx, &wf.StartActivityExecutionRequest{Namespace: name, ActivityId: id, RequestId: uuid.NewString(), Identity: held.poll.Identity, ActivityType: &common.ActivityType{Name: "terminal"}, TaskQueue: held.poll.TaskQueue, StartToCloseTimeout: durationpb.New(4 * time.Minute), RetryPolicy: &common.RetryPolicy{InitialInterval: durationpb.New(time.Second), MaximumAttempts: 3}, RequestEagerExecution: true})
			t := start.GetEagerActivityTask()
			if err != nil || t.GetActivityId() != id || t.GetActivityRunId() != start.GetRunId() || t.GetAttempt() != 1 || len(t.GetTaskToken()) == 0 {
				return fmt.Errorf("%s eager dispatch %s: %v", cell.name, want, err)
			}
			if _, err := uuid.Parse(t.ActivityRunId); err != nil {
				return err
			}
			trials = append(trials, trial{cell.name, t, want})
			if cell == active {
				if err := awaitRestore(ctx, "Go eager snapshot on standby", func(ctx context.Context) error {
					desc, err := standby.workflow.DescribeActivityExecution(ctx, &wf.DescribeActivityExecutionRequest{Namespace: name, ActivityId: id, RunId: t.ActivityRunId})
					i := desc.GetInfo()
					if err != nil || i.GetStatus() != enums.ACTIVITY_EXECUTION_STATUS_RUNNING || i.GetAttempt() != 1 || i.GetRunId() != t.ActivityRunId || !proto.Equal(i.GetLastStartedTime(), t.StartedTime) {
						return fmt.Errorf("Go snapshot %v: %v", i, err)
					}
					_, err = standaloneRows(ctx, "global_standby", uuid.MustParse(t.ActivityRunId))
					return err
				}); err != nil {
					return err
				}
				if delta != nil && len(trials) == 1 {
					if !standby.activityRelay.activityReplay.Load() {
						return fmt.Errorf("missing replay")
					}
					if err := delta.verify(ctx, standby); err != nil {
						return err
					}
					if err := incrementalBeats(ctx, active, standby, name, t, held); err != nil {
						return err
					}
				}
			}
		}
	}
	var checks []func(context.Context, *restoreCluster) error
	for _, test := range trials {
		t := test.task
		run := uuid.MustParse(t.ActivityRunId)
		worker := held.poll.Identity
		payload := &common.Payloads{Payloads: []*common.Payload{{Data: []byte("terminal-" + t.ActivityRunId)}}}
		var wantFailure *failure.Failure
		var wantRetry enums.RetryState
		client := standby.workflow
		outbound := standby.outbound != nil && test.issuer == standby.name && test.want == enums.ACTIVITY_EXECUTION_STATUS_COMPLETED
		if outbound {
			if err := standby.outbound.acked(ctx, t, 1); err != nil {
				return err
			}
			if err := incrementalBeats(ctx, standby, active, name, t, held); err != nil {
				return err
			}
		}
		if test.want == enums.ACTIVITY_EXECUTION_STATUS_CANCELED {
			_, premature := client.RespondActivityTaskCanceled(ctx, &wf.RespondActivityTaskCanceledRequest{Namespace: name, TaskToken: t.TaskToken, Identity: worker, Details: payload})
			if status.Code(premature) != codes.InvalidArgument {
				return fmt.Errorf("cancel before request: %v", premature)
			}
			_, err := client.RequestCancelActivityExecution(ctx, &wf.RequestCancelActivityExecutionRequest{Namespace: name, ActivityId: t.ActivityId, RunId: t.ActivityRunId, Identity: "requester", RequestId: uuid.NewString(), Reason: "handoff"})
			if err != nil {
				return fmt.Errorf("request cancel: %w", err)
			}
			beat, err := client.RecordActivityTaskHeartbeat(ctx, &wf.RecordActivityTaskHeartbeatRequest{Namespace: name, TaskToken: t.TaskToken, Identity: worker, Details: payload})
			if err != nil || !beat.GetCancelRequested() {
				return fmt.Errorf("missing cancellation heartbeat: %v %v", beat, err)
			}
			wantFailure = &failure.Failure{Message: "Activity canceled", FailureInfo: &failure.Failure_CanceledFailureInfo{CanceledFailureInfo: &failure.CanceledFailureInfo{Details: payload, Identity: "requester"}}}
		} else if test.want == enums.ACTIVITY_EXECUTION_STATUS_FAILED {
			wantRetry = enums.RETRY_STATE_NON_RETRYABLE_FAILURE
			wantFailure = &failure.Failure{Message: "terminal failure", FailureInfo: &failure.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failure.ApplicationFailureInfo{Type: "Terminal", NonRetryable: true, Details: payload}}}
		}
		respond := func() error {
			var err error
			switch test.want {
			case enums.ACTIVITY_EXECUTION_STATUS_COMPLETED:
				_, err = client.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: name, TaskToken: t.TaskToken, Identity: worker, Result: payload})
			case enums.ACTIVITY_EXECUTION_STATUS_FAILED:
				_, err = client.RespondActivityTaskFailed(ctx, &wf.RespondActivityTaskFailedRequest{Namespace: name, TaskToken: t.TaskToken, Identity: worker, Failure: wantFailure})
			case enums.ACTIVITY_EXECUTION_STATUS_CANCELED:
				_, err = client.RespondActivityTaskCanceled(ctx, &wf.RespondActivityTaskCanceledRequest{Namespace: name, TaskToken: t.TaskToken, Identity: worker, Details: payload})
			}
			return err
		}
		if err := respond(); err != nil {
			return fmt.Errorf("issuer=%s outcome=%s: %w", test.issuer, test.want, err)
		}
		check := func(ctx context.Context, cell *restoreCluster) error {
			d, err := cell.workflow.DescribeActivityExecution(ctx, &wf.DescribeActivityExecutionRequest{Namespace: name, ActivityId: t.ActivityId, RunId: t.ActivityRunId, IncludeOutcome: true})
			i, o := d.GetInfo(), d.GetOutcome()
			if outbound && i.GetTotalHeartbeatCount() != 2 {
				return fmt.Errorf("%s lost outbound heartbeats: %v", cell.name, d)
			}
			if err != nil || i.GetRunId() != t.ActivityRunId || i.GetStatus() != test.want || i.GetCloseTime() == nil || i.GetAttempt() != 1 || o.GetRetryState() != wantRetry || !proto.Equal(o.GetFailure(), wantFailure) || (wantFailure == nil && !proto.Equal(o.GetResult(), payload)) {
				return fmt.Errorf("%s expected %s got %v: %v", cell.name, test.want, d, err)
			}
			return nil
		}
		if err := check(ctx, standby); err != nil {
			return err
		}
		checks = append(checks, check)
		if err := awaitRestore(ctx, "Go terminal replica", func(ctx context.Context) error { return check(ctx, active) }); err != nil {
			return err
		}
		before := map[string]string{}
		if outbound {
			if err := standby.outbound.acked(ctx, t, 4); err != nil {
				return err
			}
		}
		for _, db := range []string{"global_active", "global_standby"} {
			rows, err := standaloneRows(ctx, db, run)
			if err != nil {
				return err
			}
			before[db] = rows
		}
		err := respond()
		if outbound {
			checks = append(checks, func(ctx context.Context, _ *restoreCluster) error {
				for db, want := range before {
					got, err := standaloneRows(ctx, db, run)
					if err != nil || got != want {
						return fmt.Errorf("outbound rows changed after failback %s: %v", db, err)
					}
				}
				return nil
			})
		}
		replay := status.Convert(err)
		fmt.Printf("terminal issuer=%s run=%s status=%s replay=%v details=%#v\n", test.issuer, run, test.want, err, replay.Details())
		if status.Code(err) != codes.NotFound || replay.Message() != "activity not found for ID: "+t.ActivityId || len(replay.Details()) != 1 || !replay.Proto().Details[0].MessageIs(&errorpb.NotFoundFailure{}) || len(replay.Proto().Details[0].Value) != 0 {
			return fmt.Errorf("terminal replay: %v", err)
		}
		for db, rows := range before {
			after, err := standaloneRows(ctx, db, run)
			if err != nil || after != rows {
				return fmt.Errorf("replay changed %s %s: %v", db, run, err)
			}
		}
	}
	if os.Getenv("FAILBACK_RECONNECT") == "true" {
		check, err := reconnectActivity(ctx, standby, active, name, ns, held)
		if err != nil {
			return err
		}
		checks = append(checks, check)
	}
	if err := move(0, 11); err != nil {
		return err
	}
	if delta != nil {
		if err := delta.verify(ctx, active); err != nil {
			return err
		}
	}
	for _, check := range checks {
		if err := check(ctx, active); err != nil {
			return err
		}
	}
	fmt.Println("returning Go verified six exact terminal outcomes after takeover")
	return nil
}
