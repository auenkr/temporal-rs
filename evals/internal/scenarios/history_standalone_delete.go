package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

var HistoryStandaloneDelete = Scenario{Name: "history_standalone_delete", Once: true, Run: func(ctx context.Context, env *Env) error {
	api := env.Client.WorkflowService()
	id := "delete-" + uuid.NewString()
	start := func(eager bool) (*wf.StartActivityExecutionResponse, error) {
		r, err := api.StartActivityExecution(ctx, &wf.StartActivityExecutionRequest{
			Namespace: env.Namespace, ActivityId: id, RequestId: uuid.NewString(), Identity: "delete-worker", RequestEagerExecution: eager,
			TaskQueue: &tq.TaskQueue{Name: id}, ActivityType: &common.ActivityType{Name: "delete"}, StartToCloseTimeout: durationpb.New(3 * time.Minute),
			IdReusePolicy: enums.ACTIVITY_ID_REUSE_POLICY_ALLOW_DUPLICATE, RetryPolicy: &common.RetryPolicy{MaximumAttempts: 1},
		})
		if err != nil || !r.GetStarted() || r.GetRunId() == "" || (len(r.GetEagerActivityTask().GetTaskToken()) > 0) != eager {
			return nil, fmt.Errorf("start eager=%t: %v %v", eager, r, err)
		}
		return r, nil
	}
	remove := func(run string) error {
		_, err := api.DeleteActivityExecution(ctx, &wf.DeleteActivityExecutionRequest{Namespace: env.Namespace, ActivityId: id, RunId: run})
		return err
	}
	missing := func(err error) error {
		want := serviceerror.ToStatus(serviceerror.NewNotFound("activity not found for ID: " + id))
		if err == nil || !proto.Equal(serviceerror.ToStatus(err).Proto(), want.Proto()) {
			return fmt.Errorf("expected %v, got %v", want.Proto(), serviceerror.ToStatus(err).Proto())
		}
		return nil
	}
	gone := func(run, survivor string) error {
		return eventually(ctx, 30*time.Second, func() error {
			rows, err := executionRows(ctx, "", id, run, `SELECT
 (SELECT count(*) FROM executions WHERE workflow_id=:'wid' AND run_id=uuid_send(:'rid'::uuid)),
 (SELECT count(*) FROM chasm_node_maps WHERE workflow_id=:'wid' AND run_id=uuid_send(:'rid'::uuid)),
 coalesce((SELECT encode(run_id,'hex') FROM current_chasm_executions WHERE business_id=:'wid'),'-');`)
			want := "0 0 -"
			if survivor != "" {
				want = fmt.Sprintf("0 0 %x", [16]byte(uuid.MustParse(survivor)))
			}
			if err != nil || rows != want {
				return fmt.Errorf("delete %s rows=%q want=%q: %v", run, rows, want, err)
			}
			return nil
		})
	}
	if err := missing(remove("")); err != nil {
		return err
	}
	old, err := start(true)
	if err != nil {
		return err
	}
	if _, err := api.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{
		Namespace: env.Namespace, Identity: "delete-worker", TaskToken: old.EagerActivityTask.TaskToken,
	}); err != nil {
		return err
	}
	live, err := start(true)
	if err != nil {
		return err
	}
	if _, err := reuseSnapshot(ctx, id, live.RunId, 2); err != nil {
		return err
	}
	if err := missing(remove(uuid.NewString())); err != nil {
		return err
	}
	if err := remove(old.RunId); err != nil {
		return err
	}
	if err := gone(old.RunId, live.RunId); err != nil {
		return err
	}
	if err := missing(remove(old.RunId)); err != nil {
		return err
	}
	current, err := api.DescribeActivityExecution(ctx, &wf.DescribeActivityExecutionRequest{Namespace: env.Namespace, ActivityId: id})
	if err != nil || current.GetInfo().GetRunId() != live.RunId || current.GetInfo().GetRunState() != enums.PENDING_ACTIVITY_STATE_STARTED {
		return fmt.Errorf("current after predecessor delete: %v %v", current, err)
	}
	fmt.Println("standalone delete closed predecessor removed, current started, exact missing and repeat statuses")
	if err := remove(""); err != nil {
		return err
	}
	if err := gone(live.RunId, ""); err != nil {
		return err
	}
	for _, run := range []string{live.RunId, ""} {
		_, err := api.DescribeActivityExecution(ctx, &wf.DescribeActivityExecutionRequest{Namespace: env.Namespace, ActivityId: id, RunId: run})
		if err := missing(err); err != nil {
			return fmt.Errorf("describe deleted run %q: %w", run, err)
		}
	}
	_, err = api.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{
		Namespace: env.Namespace, Identity: "delete-worker", TaskToken: live.EagerActivityTask.TaskToken,
	})
	if err := missing(err); err != nil {
		return fmt.Errorf("late completion: %w", err)
	}
	fmt.Println("standalone delete started current removed, stale completion rejected")
	scheduled, err := start(false)
	if err != nil {
		return err
	}
	if err := remove(scheduled.RunId); err != nil {
		return err
	}
	if err := gone(scheduled.RunId, ""); err != nil {
		return err
	}
	fmt.Println("standalone delete scheduled explicit removed after ID reuse")
	return missing(remove(""))
}}
