package main

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	nexus "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/workflowservice/v1/workflowservicenexus"
	hs "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// The History system registry has only a synchronous operation. A workflow
// worker token does not add an asynchronous target to that registry.
func nexusSystemCancel(ctx context.Context, db *workerCluster, ns, run string) error {
	key := uuid.MustParse(run)
	snapshot := func() (string, error) {
		return db.sql(ctx, fmt.Sprintf(`SELECT shard_id,db_record_version,next_event_id,encode(data,'hex') FROM executions WHERE run_id=decode('%x','hex')`, key[:]))
	}
	before, err := snapshot()
	if err != nil {
		return err
	}
	var shard int32
	if _, err := fmt.Sscanf(before, "%d|", &shard); err != nil || shard <= 0 {
		return fmt.Errorf("missing shard for %s: %v", run, err)
	}
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	client := hs.NewHistoryServiceClient(conn)
	service := workflowservicenexus.TemporalAPIWorkflowserviceV1WorkflowService.ServiceName
	for _, probe := range []struct{ service, operation, want string }{
		{"test", "echo", `handler error (NOT_FOUND): service "test" not found`},
		{service, "echo", `handler error (NOT_FOUND): operation "echo" not found`},
		{service, "SignalWithStartWorkflowExecution", "handler error (NOT_IMPLEMENTED): not implemented"},
	} {
		for range 2 {
			_, err := client.CancelNexusOperation(ctx, &hs.CancelNexusOperationRequest{
				NamespaceId: ns, ShardId: shard,
				Request: &nexus.CancelOperationRequest{Service: probe.service, Operation: probe.operation, OperationToken: "test-token"},
			})
			if status.Code(err) != codes.Unknown || status.Convert(err).Message() != probe.want {
				return fmt.Errorf("system cancel want %s, got %v", probe.want, err)
			}
		}
	}
	after, err := snapshot()
	if err != nil || before != after {
		return fmt.Errorf("system cancellation changed workflow %s: %v", run, err)
	}
	fmt.Printf("Nexus system cancel unchanged run=%s calls=6\n", run)
	return nil
}

func nexusCancelCommands(ctx context.Context, phase, target string, scheduled *history.NexusOperationScheduledEventAttributes,
	read func() (*history.History, error), sendCancel, ack, finish, empty, system func() error, replace func(string, int) error) error {
	started, requested, completed, count := 6, 10, 9, 12
	if phase == "command-before" {
		started, requested, completed, count = 7, 6, 4, 9
	}
	if err := awaitRestoreFor(ctx, 10*time.Second, "Nexus start accepted", func(context.Context) error {
		h, err := read()
		if err != nil || len(h.GetEvents()) != started+1 || h.Events[started].GetWorkflowTaskScheduledEventAttributes() == nil {
			return fmt.Errorf("start history %v: %v", h, err)
		}
		a := h.Events[started-1].GetNexusOperationStartedEventAttributes()
		if a.GetScheduledEventId() != 5 || a.GetOperationToken() != "test-token" || a.GetRequestId() != scheduled.RequestId {
			return fmt.Errorf("bad start linkage %v", a)
		}
		return nil
	}); err != nil {
		return err
	}
	checkSwap := func(h *history.History, next int) error {
		if err := system(); err != nil {
			return err
		}
		if err := replace(target, next); err != nil {
			return err
		}
		if err := system(); err != nil {
			return err
		}
		after, err := read()
		if err != nil || !proto.Equal(h, after) {
			return fmt.Errorf("cancel history changed across restart: %v %v", after, err)
		}
		return nil
	}
	message := "cancelation was already requested for an operation with scheduled event ID 5"
	if phase == "command-late" {
		if err := finish(); err != nil {
			return err
		}
		count = 8
		message = "requested cancelation for a non-existing or already completed operation with scheduled event ID of 5"
	} else {
		if phase == "command-after" {
			if err := sendCancel(); err != nil {
				return err
			}
		}
		if err := ack(); err != nil {
			return err
		}
		if err := awaitRestoreFor(ctx, 10*time.Second, "Nexus cancellation acknowledged", func(context.Context) error {
			h, err := read()
			if err != nil || len(h.GetEvents()) != count {
				return fmt.Errorf("ack history %v: %v", h, err)
			}
			r := h.Events[requested-1].GetNexusOperationCancelRequestedEventAttributes()
			a := h.Events[max(requested, started+1)].GetNexusOperationCancelRequestCompletedEventAttributes()
			if r.GetScheduledEventId() != 5 || r.GetWorkflowTaskCompletedEventId() != int64(completed) || a.GetScheduledEventId() != 5 || a.GetRequestedEventId() != int64(requested) {
				return fmt.Errorf("bad request or ack %v %v", r, a)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	before, err := read()
	if err != nil || len(before.GetEvents()) != count {
		return fmt.Errorf("before cancellation rejection %v: %v", before, err)
	}
	if phase == "command-late" {
		if err := nexusTerminalFailure(before.Events[count-1], scheduled, "canceled"); err != nil {
			return err
		}
	} else if err := checkSwap(before, count+1); err != nil {
		return err
	}
	err = sendCancel()
	if status.Code(err) != codes.InvalidArgument || !strings.HasSuffix(status.Convert(err).Message(), message) {
		return fmt.Errorf("expected %s, got %v", message, err)
	}
	h, err := read()
	if err != nil || len(h.GetEvents()) != count+3 || !proto.Equal(before, &history.History{Events: h.Events[:count]}) || h.Events[count].GetWorkflowTaskStartedEventAttributes() == nil || h.Events[count+1].GetWorkflowTaskFailedEventAttributes().GetCause() != enums.WORKFLOW_TASK_FAILED_CAUSE_BAD_REQUEST_CANCEL_NEXUS_OPERATION_ATTRIBUTES || h.Events[count+2].GetWorkflowTaskScheduledEventAttributes() == nil {
		return fmt.Errorf("cancel rejection history %v: %v", h, err)
	}
	fmt.Printf("Nexus cancel rejected phase=%s message=%s\n", phase, message)
	// The retry schedule is exposed in public history but is transient.
	// Its ID is still the next durable ID and can be used by the callback.
	if phase == "command-late" {
		if err := checkSwap(h, count+3); err != nil {
			return err
		}
	} else {
		if err := finish(); err != nil {
			return err
		}
		final, err := read()
		if err != nil || len(final.GetEvents()) != count+3 || !proto.Equal(final.Events[count+1], h.Events[count+1]) {
			return fmt.Errorf("terminal history %v: %v", final, err)
		}
		if err := nexusTerminalFailure(final.Events[count+2], scheduled, "canceled"); err != nil {
			return err
		}
	}
	return empty()
}
