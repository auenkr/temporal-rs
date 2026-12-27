package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	history "go.temporal.io/server/api/historyservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	tokenpb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/chasm"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

var HistoryActivityValidity = Scenario{Name: "history_activity_validity", Once: true, Run: func(ctx context.Context, env *Env) error {
	const addr = "127.0.0.1:7234"
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	h := history.NewHistoryServiceClient(conn)
	api := env.Client.WorkflowService()
	ns, err := api.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	nsid := ns.GetNamespaceInfo().GetId()
	check := func(stage string, req *history.IsActivityTaskValidRequest, valid bool, code codes.Code, message string) error {
		var p peer.Peer
		resp, err := h.IsActivityTaskValid(ctx, req, grpc.Peer(&p))
		s := status.Convert(err)
		if p.Addr == nil || p.Addr.String() != addr || s.Code() != code || s.Message() != message || resp.GetIsValid() != valid || (resp != nil) != (code == codes.OK) {
			return fmt.Errorf("%s peer=%v response=%v error=%v, want %v %v %q", stage, p.Addr, resp, err, valid, code, message)
		}
		fmt.Printf(`{"method":%q,"peer":%q,"stage":%q,"code":%q,"message":%q,"valid":%t}`+"\n", history.HistoryService_IsActivityTaskValid_FullMethodName, addr, stage, s.Code().String(), s.Message(), resp.GetIsValid())
		return nil
	}
	stamps := func(stage string, req *history.IsActivityTaskValidRequest) error {
		stamp := req.Stamp
		for _, delta := range []int32{0, -1, 1, 0} {
			req.Stamp = stamp + delta
			if err := check(fmt.Sprintf("%s/stamp%+d", stage, delta), req, delta == 0, codes.OK, ""); err != nil {
				return err
			}
		}
		return nil
	}
	if err := check("empty-namespace", &history.IsActivityTaskValidRequest{}, false, codes.InvalidArgument, "Namespace not set on request."); err != nil {
		return err
	}
	queue := "validity-" + uuid.NewString()
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: queue}, "validity")
	if err != nil {
		return err
	}
	w := pausedWorkflow{resetWorkflow: resetWorkflow{env: env, namespaceID: nsid, id: run.GetID(), queue: queue}, runID: run.GetRunID()}
	schedule := &commandpb.ScheduleActivityTaskCommandAttributes{
		ActivityId: "a", ActivityType: &commonpb.ActivityType{Name: "activity"}, TaskQueue: &taskqueuepb.TaskQueue{Name: queue},
		StartToCloseTimeout: durationpb.New(time.Minute), RetryPolicy: &commonpb.RetryPolicy{MaximumAttempts: 1},
	}
	if err := w.sendCommands(ctx, w.runID, &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
		Attributes:  &commandpb.Command_ScheduleActivityTaskCommandAttributes{ScheduleActivityTaskCommandAttributes: schedule},
	}); err != nil {
		return err
	}
	read := &history.DescribeMutableStateRequest{NamespaceId: nsid, Execution: w.execution(w.runID)}
	before, err := h.DescribeMutableState(ctx, read)
	ai := before.GetDatabaseMutableState().GetActivityInfos()[5]
	if err != nil || ai == nil || ai.GetActivityId() != "a" || ai.GetStartedEventId() != 0 {
		return fmt.Errorf("scheduled activity missing: %v", err)
	}
	req := &history.IsActivityTaskValidRequest{NamespaceId: nsid, Execution: read.Execution, ScheduledEventId: 5, Stamp: ai.Stamp}
	if err := stamps("workflow", req); err != nil {
		return err
	}
	req.ScheduledEventId++
	if err := check("workflow/missing", req, false, codes.OK, ""); err != nil {
		return err
	}
	req.ScheduledEventId--
	after, err := h.DescribeMutableState(ctx, read)
	if err != nil || !proto.Equal(before.GetDatabaseMutableState(), after.GetDatabaseMutableState()) {
		return fmt.Errorf("workflow state changed during validation: %v", err)
	}
	task, err := w.pollActivity(ctx)
	if err != nil {
		return err
	}
	complete := func(task *wf.PollActivityTaskQueueResponse) error {
		_, err := api.RespondActivityTaskCompleted(ctx, &wf.RespondActivityTaskCompletedRequest{Namespace: env.Namespace, TaskToken: task.GetTaskToken(), Identity: "validity"})
		return err
	}
	if err := check("workflow/started", req, false, codes.OK, ""); err != nil {
		return err
	}
	if err := complete(task); err != nil {
		return err
	}
	if err := check("workflow/completed", req, false, codes.OK, ""); err != nil {
		return err
	}
	if err := w.completeTask(ctx, w.runID, true); err != nil {
		return err
	}
	if err := check("workflow/closed", req, false, codes.NotFound, "workflow execution already completed"); err != nil {
		return err
	}

	id := uuid.NewString()
	q := &taskqueuepb.TaskQueue{Name: "standalone-" + id}
	start, err := api.StartActivityExecution(ctx, &wf.StartActivityExecutionRequest{
		Namespace: env.Namespace, ActivityId: id, Identity: "submitter", RequestId: uuid.NewString(),
		TaskQueue: q, ActivityType: &commonpb.ActivityType{Name: "validity"},
		StartToCloseTimeout: durationpb.New(time.Minute), RetryPolicy: &commonpb.RetryPolicy{MaximumAttempts: 1},
	})
	if err != nil || !start.GetStarted() || start.GetRunId() == "" || start.GetEagerActivityTask() != nil {
		return fmt.Errorf("standalone start %v: %v", start, err)
	}
	query := &wf.DescribeActivityExecutionRequest{Namespace: env.Namespace, ActivityId: id, RunId: start.GetRunId()}
	saved, err := api.DescribeActivityExecution(ctx, query)
	if err != nil || saved.GetInfo().GetRunState() != enumspb.PENDING_ACTIVITY_STATE_SCHEDULED {
		return fmt.Errorf("standalone scheduled: %v", err)
	}
	ref := &persistence.ChasmComponentRef{NamespaceId: nsid, BusinessId: id, RunId: start.GetRunId(), ArchetypeId: chasm.GenerateTypeID("activity.activity")}
	root, err := proto.Marshal(ref)
	if err != nil {
		return err
	}
	r := &history.IsActivityTaskValidRequest{NamespaceId: nsid, ComponentRef: root, Stamp: 1}
	if err := stamps("standalone", r); err != nil {
		return err
	}
	var failures []error
	vt := func(version, count int64) *persistence.VersionedTransition {
		return &persistence.VersionedTransition{NamespaceFailoverVersion: version, TransitionCount: count}
	}
	missing := "activity not found for ID: " + id
	for _, tc := range []struct {
		stage, child       string
		execution, initial *persistence.VersionedTransition
		code               codes.Code
		message            string
	}{
		{"attempt", "LastAttempt", nil, nil, codes.Internal, "component value is not of type Component: *activitypb.ActivityAttemptState"},
		{"request", "RequestData", nil, nil, codes.Internal, "component value is not of type Component: *activitypb.ActivityRequestData"},
		{"outcome", "Outcome", nil, nil, codes.Internal, "expect chasm node to have ComponentAttributes: actual attributes: &{}"},
		{"visibility", "Visibility", nil, nil, codes.Internal, "interface conversion: chasm.Component is *chasm.Visibility, not *activity.Activity"},
		{"stale-child", "Visibility", nil, vt(0, 999), codes.NotFound, missing},
		{"root-initial", "", nil, vt(0, 999), codes.OK, ""},
		{"current", "", vt(0, 1), nil, codes.OK, ""},
		{"old-version", "", vt(-99, 1), nil, codes.NotFound, missing},
		{"old-count", "", vt(0, -1), nil, codes.NotFound, missing},
		{"future-count", "", vt(0, 999), nil, codes.Unavailable, "stale state, please retry"},
		{"future-version", "", vt(999, 1), nil, codes.Unavailable, "stale state, please retry"},
		{"future-missing", "missing", vt(999, 1), nil, codes.Unavailable, "stale state, please retry"},
		{"after-reload", "", nil, nil, codes.OK, ""},
		{"cold-outcome", "Outcome", nil, nil, codes.Internal, "expect chasm node to have ComponentAttributes: actual attributes: &{}"},
	} {
		ref.ComponentPath = nil
		if tc.child != "" {
			ref.ComponentPath = []string{tc.child}
		}
		ref.ExecutionVersionedTransition = tc.execution
		ref.ComponentInitialVersionedTransition = tc.initial
		r.ComponentRef, err = proto.Marshal(ref)
		if err != nil {
			return err
		}
		if err := check("standalone/"+tc.stage, r, tc.code == codes.OK, tc.code, tc.message); err != nil {
			fmt.Println(err)
			failures = append(failures, err)
		}
	}
	if len(failures) != 0 {
		return fmt.Errorf("standalone component checks failed: %v", failures)
	}
	ref.ComponentPath = []string{"missing"}
	r.ComponentRef, err = proto.Marshal(ref)
	if err != nil {
		return err
	}
	if err := check("standalone/missing", r, false, codes.NotFound, "activity not found for ID: "+id); err != nil {
		return err
	}
	r.ComponentRef = []byte{0xff}
	if err := check("standalone/malformed", r, false, codes.InvalidArgument, "malformed component ref"); err != nil {
		return err
	}
	ref.BusinessId = ""
	r.ComponentRef, err = proto.Marshal(ref)
	if err != nil {
		return err
	}
	if err := check("standalone/invalid", r, false, codes.InvalidArgument, "invalid component ref"); err != nil {
		return err
	}
	current, err := api.DescribeActivityExecution(ctx, query)
	if err != nil || !proto.Equal(saved, current) {
		return fmt.Errorf("standalone changed during validation: %v", err)
	}
	pollCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	task, err = api.PollActivityTaskQueue(pollCtx, &wf.PollActivityTaskQueueRequest{Namespace: env.Namespace, TaskQueue: q, Identity: "validity"})
	var token tokenpb.Task
	if err != nil || task.GetActivityId() != id || task.GetActivityRunId() != start.GetRunId() || proto.Unmarshal(task.GetTaskToken(), &token) != nil || len(token.GetComponentRef()) == 0 || token.GetActivityAttemptStamp() != 1 {
		return fmt.Errorf("standalone pickup: %v", err)
	}
	r.ComponentRef = token.GetComponentRef()
	if err := check("standalone/started", r, false, codes.OK, ""); err != nil {
		return err
	}
	if err := complete(task); err != nil {
		return err
	}
	return check("standalone/completed", r, false, codes.OK, "")
}}
