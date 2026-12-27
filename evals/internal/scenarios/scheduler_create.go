package scenarios

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func SchedulerCreate() []Scenario {
	id, requestID := "eval-paused-"+uuid.NewString(), uuid.NewString()
	var run string
	var original *workflowservice.DescribeScheduleResponse
	check := func(ctx context.Context, env *Env) error {
		c := env.Client.WorkflowService()
		ns, err := c.DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
		if err != nil {
			return err
		}
		request := &workflowservice.CreateScheduleRequest{Namespace: env.Namespace, ScheduleId: id, RequestId: requestID, Schedule: &schedulepb.Schedule{
			Spec:  &schedulepb.ScheduleSpec{Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(time.Hour)}}},
			State: &schedulepb.ScheduleState{Paused: true, Notes: "paused at creation"},
			Action: &schedulepb.ScheduleAction{Action: &schedulepb.ScheduleAction_StartWorkflow{StartWorkflow: &workflowpb.NewWorkflowExecutionInfo{
				WorkflowId: id + "-target", WorkflowType: &commonpb.WorkflowType{Name: "waiting"}, TaskQueue: &taskqueuepb.TaskQueue{Name: "sentinel-test"},
			}}},
		}}
		token := []byte{1, 0, 0, 0, 0, 0, 0, 0}
		for n := 0; n < 2; n++ {
			deadline := time.Now().Add(8 * time.Second)
			created, err := c.CreateSchedule(ctx, request)
			for original != nil && n == 0 && serviceerror.ToStatus(err).Code() == codes.Unavailable && strings.Contains(err.Error(), "127.0.0.1:7234: connect: connection refused") && time.Now().Before(deadline) {
				fmt.Printf("waiting for Frontend to reconnect to History: %v\n", err)
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(200 * time.Millisecond):
				}
				created, err = c.CreateSchedule(ctx, request)
			}
			if err != nil || !bytes.Equal(created.GetConflictToken(), token) {
				return fmt.Errorf("create/replay %d: %v %v", n, created, err)
			}
		}
		request.RequestId = uuid.NewString()
		if _, err := c.CreateSchedule(ctx, request); serviceerror.ToStatus(err).Code() != codes.AlreadyExists || serviceerror.ToStatus(err).Message() != fmt.Sprintf("schedule %q is already registered", id) {
			return fmt.Errorf("conflicting create: %v", err)
		}
		d, err := c.DescribeSchedule(ctx, &workflowservice.DescribeScheduleRequest{Namespace: env.Namespace, ScheduleId: id})
		if err != nil {
			return err
		}
		rid, root, err := migrationRows(ctx, ns.NamespaceInfo.Id, id)
		if err != nil || rid == "" || run != "" && rid != run || root.GetConflictToken() != 1 || root.GetSentinel() || root.GetClosed() || root.GetScheduleId() != id || root.GetNamespaceId() != ns.NamespaceInfo.Id || !proto.Equal(root.GetSchedule().GetState(), request.Schedule.State) || !proto.Equal(root.GetSchedule().GetAction(), d.GetSchedule().GetAction()) || !proto.Equal(root.GetInfo().GetCreateTime(), d.GetInfo().GetCreateTime()) {
			return fmt.Errorf("persisted schedule %s prior=%s root=%v err=%v", rid, run, root, err)
		}
		run = rid
		i, p := d.GetInfo(), d.GetSchedule().GetPolicies()
		if !bytes.Equal(d.ConflictToken, token) || !proto.Equal(d.GetSchedule().GetState(), request.Schedule.State) || d.GetSchedule().GetAction().GetStartWorkflow().GetWorkflowId() != id+"-target" || p.GetOverlapPolicy() != enumspb.SCHEDULE_OVERLAP_POLICY_SKIP || p.GetCatchupWindow().AsDuration() != 365*24*time.Hour || i.GetCreateTime() == nil || i.GetStateSizeBytes() <= 0 || i.GetActionCount() != 0 || len(i.GetRunningWorkflows()) != 0 || len(i.GetFutureActionTimes()) != 10 {
			return fmt.Errorf("describe fields: %v", d)
		}
		for n, at := range i.FutureActionTimes {
			if !at.AsTime().Equal(i.CreateTime.AsTime().Truncate(time.Hour).Add(time.Duration(n+1) * time.Hour)) {
				return fmt.Errorf("future time %d: %v", n, at)
			}
		}
		i.StateSizeBytes = 0 // Physical encoding sizes are implementation-specific.
		if original != nil && !proto.Equal(original, d) {
			return fmt.Errorf("describe changed after restart: %v vs %v", original, d)
		}
		original = d
		fmt.Printf("public paused schedule run=%s token=1 future=10 targets=0\n", run)
		return nil
	}
	return []Scenario{{Name: "scheduler_create", Once: true, Run: check}, {Name: "scheduler_replay", Once: true, Run: check}}
}
