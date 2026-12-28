package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"maps"
	"os"
	"strings"
	"time"

	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	serverenums "go.temporal.io/server/api/enums/v1"
	h "go.temporal.io/server/api/historyservice/v1"
	p "go.temporal.io/server/api/persistence/v1"
	callbackpb "go.temporal.io/server/chasm/lib/callback/gen/callbackpb/v1"
	nexuspb "go.temporal.io/server/chasm/lib/nexusoperation/gen/nexusoperationpb/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

func NexusBackoff(owner, scenario string) Scenario {
	return Scenario{Name: scenario, Once: true, Run: func(ctx context.Context, env *Env) error {
		if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("DBNAME") != "temporal_baseline" && os.Getenv("DBNAME") != "temporal_rust_history" {
			return fmt.Errorf("requires disposable History databases")
		}
		if err := backoffRound(ctx, env, owner, cluster.Go, scenario); err != nil {
			return fmt.Errorf("%s to Go: %w", owner, err)
		}
		if owner != cluster.Go {
			if scenario == "nexus_overdue" || scenario == "nexus_cancel_pending" {
				if err := backoffRound(ctx, env, owner, owner, scenario); err != nil {
					return fmt.Errorf("%s to %s: %w", owner, owner, err)
				}
			}
			return backoffRound(ctx, env, cluster.Go, owner, scenario)
		}
		return nil
	}}
}

func retryTimer(ctx context.Context, key nexusSyncKey, due time.Time) (string, error) {
	rows, err := chainSQL(ctx, key.run, timersInQueue)
	if err != nil {
		return "", err
	}
	var found string
	for _, raw := range strings.Fields(rows) {
		data, err := hex.DecodeString(raw)
		if err != nil {
			return "", err
		}
		var t p.TimerTaskInfo
		if err := proto.Unmarshal(data, &t); err != nil {
			return "", err
		}
		if t.TaskType != serverenums.TASK_TYPE_CHASM_PURE || t.RunId != key.run || t.WorkflowId != key.id || t.NamespaceId != key.ns {
			continue
		}
		if t.VisibilityTime.AsTime().UnixMilli() != due.UnixMilli()+1 {
			continue
		}
		if found != "" || t.TaskId <= 0 {
			return "", fmt.Errorf("duplicate or invalid callback timer")
		}
		found = raw
	}
	if found == "" {
		return "", fmt.Errorf("missing persisted timer for %s", due)
	}
	return found, nil
}

func awaitBackoff(ctx context.Context, q *nexusSyncProbe) (nexusSyncRow, time.Time, error) {
	wait, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	for {
		row, err := q.key.read(wait)
		if err != nil {
			return row, time.Time{}, err
		}
		for path, node := range row.Nodes {
			if !strings.HasPrefix(path, "Callbacks#") {
				continue
			}
			cb, err := decodeCallback(node.Data)
			if err != nil {
				return row, time.Time{}, err
			}
			if cb.Status != callbackpb.CALLBACK_STATUS_BACKING_OFF {
				continue
			}
			if cb.Attempt != 1 || cb.LastAttemptFailure == nil || cb.LastAttemptCompleteTime == nil || cb.NextAttemptScheduleTime == nil || row.Version != q.before.Version+2 || row.transition.TransitionCount != q.before.transition.TransitionCount+2 {
				return row, time.Time{}, fmt.Errorf("invalid first persisted backoff version=%d attempt=%d", row.Version, cb.Attempt)
			}
			due := cb.NextAttemptScheduleTime.AsTime()
			if !due.After(cb.LastAttemptCompleteTime.AsTime()) {
				return row, due, fmt.Errorf("retry deadline precedes failure")
			}
			return row, due, nil
		}
		select {
		case <-wait.Done():
			return row, time.Time{}, fmt.Errorf("missing callback backoff: %w", wait.Err())
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func backoffRound(ctx context.Context, env *Env, from, to, scenario string) error {
	overdue := scenario == "nexus_overdue"
	cancelPending := scenario == "nexus_cancel_pending"
	if err := env.Cluster.SwapHistory(ctx, from); err != nil {
		return err
	}
	receiver, err := newDeliveryReceiver()
	if err != nil {
		return err
	}
	defer receiver.server.Close()
	const completed = enums.NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED
	const failed = enums.NEXUS_OPERATION_EXECUTION_STATUS_FAILED
	req, err := standaloneRequest(ctx, env, completed, nil, receiver.callbacks(completed), true)
	if err != nil {
		return err
	}
	sibling, err := standaloneRequest(ctx, env, failed, nil, nil, true)
	if err != nil {
		return err
	}
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	svc := h.NewHistoryServiceClient(conn)
	q, err := beginNexusSync(ctx, svc, req, map[enums.NexusOperationExecutionStatus]*h.CompleteNexusOperationChasmRequest{completed: req, failed: sibling})
	if err != nil {
		return err
	}
	if _, err := svc.CompleteNexusOperationChasm(ctx, req); err != nil {
		return err
	}
	row, due, err := awaitBackoff(ctx, q)
	if err != nil {
		return err
	}
	timer, err := retryTimer(ctx, q.key, due)
	if err != nil {
		return err
	}
	if len(receiver.received) != 1 {
		return fmt.Errorf("expected one HTTP request before takeover")
	}
	if cancelPending {
		if err := describeDelivery(ctx, conn, env.Namespace, q.key, req, due); err != nil {
			return err
		}
		if err := rejectPendingCancel(ctx, env.Namespace, conn, q.key, row, timer, due, from); err != nil {
			return err
		}
	}
	old := env.Cluster.PIDs()["history"]
	if overdue {
		if err := env.Cluster.StopService("history"); err != nil {
			return err
		}
		stopped := time.Now().UTC()
		if !stopped.Before(due) || env.Cluster.PIDs()["history"] != 0 {
			return fmt.Errorf("owner did not stop before %s", due)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Until(due.Add(2 * time.Second))):
		}
		offline, err := q.key.read(ctx)
		if err != nil {
			return err
		}
		physical, err := retryTimer(ctx, q.key, due)
		if err != nil {
			return err
		}
		if env.Cluster.PIDs()["history"] != 0 || offline.raw != row.raw || physical != timer || len(receiver.received) != 1 {
			return fmt.Errorf("pending retry changed during downtime pid=%d rowEqual=%t version=%d->%d infoEqual=%t stateEqual=%t nodesEqual=%t timerEqual=%t requests=%d",
				env.Cluster.PIDs()["history"], offline.raw == row.raw, row.Version, offline.Version, offline.Info == row.Info, offline.State == row.State, maps.Equal(row.Nodes, offline.Nodes), physical == timer, len(receiver.received))
		}
		receiver.restartAfter = time.Now().UTC()
		fmt.Printf("Nexus offline %s->%s stopped=%s due=%s restartAfter=%s overdue=%s timer=identical requests=1\n", from, to, stopped, due, receiver.restartAfter, receiver.restartAfter.Sub(due))
		if err := env.Cluster.StartStoppedHistory(ctx, to); err != nil {
			return err
		}
	} else {
		if err := env.Cluster.SwapHistory(ctx, to); err != nil {
			return err
		}
	}
	next := env.Cluster.PIDs()["history"]
	if old == next || next <= 0 {
		return fmt.Errorf("History process did not change")
	}
	fresh, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer fresh.Close()
	svc = h.NewHistoryServiceClient(fresh)
	if cancelPending {
		if err := describeDelivery(ctx, fresh, env.Namespace, q.key, req, due); err != nil {
			return err
		}
		if err := rejectPendingCancel(ctx, env.Namespace, fresh, q.key, row, timer, due, to); err != nil {
			return err
		}
	}
	if !overdue {
		if err := q.key.snapshots(ctx, svc, row); err != nil {
			return err
		}
		resumed, err := q.key.read(ctx)
		if err != nil {
			return err
		}
		physical, err := retryTimer(ctx, q.key, due)
		if err != nil {
			return err
		}
		if !time.Now().Before(due) || physical != timer || resumed.raw != row.raw || len(receiver.received) != 1 {
			return fmt.Errorf("backoff changed or elapsed during takeover due=%s", due)
		}
	}
	fmt.Printf("Nexus retry owner=%s->%s pid=%d->%d db=%d transition=%d timer=identical due=%s\n", from, to, old, next, row.Version, row.transition.TransitionCount, due)
	receiver.retryDue = due
	if err := receiver.verify(ctx, map[enums.NexusOperationExecutionStatus]*h.CompleteNexusOperationChasmRequest{completed: req}); err != nil {
		return err
	}
	if err := q.finishDelivery(ctx, svc, 2); err != nil {
		return err
	}
	end, err := q.key.read(ctx)
	if err != nil {
		return err
	}
	if cancelPending {
		if err := describeDelivery(ctx, fresh, env.Namespace, q.key, req, time.Time{}); err != nil {
			return err
		}
	}
	if end.transition.TransitionCount != row.transition.TransitionCount+2 {
		return fmt.Errorf("unexpected final transition")
	}
	if err := env.Cluster.StopService("history"); err != nil {
		return err
	}
	stopped := time.Now()
	if err := env.Cluster.StartStoppedHistory(ctx, cluster.Go); err != nil {
		return err
	}
	goConn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer goConn.Close()
	if _, err := h.NewHistoryServiceClient(goConn).CompleteNexusOperationChasm(ctx, req); status.Code(err) != codes.FailedPrecondition {
		return fmt.Errorf("duplicate completion: %v", err)
	}
	fmt.Printf("Nexus reload %d direct duplicate=FailedPrecondition\n", time.Now().UnixNano())
	if overdue || cancelPending {
		if err := env.Cluster.WaitForHistoryDial(ctx, stopped); err != nil {
			return err
		}
	}
	public, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer public.Close()
	frontend := workflowservice.NewWorkflowServiceClient(public)
	for _, rid := range []string{q.key.run, ""} {
		read := &workflowservice.DescribeNexusOperationExecutionRequest{Namespace: env.Namespace, OperationId: q.key.id, RunId: rid, IncludeOutcome: true}
		fmt.Printf("Nexus reload %d public explicit=%t\n", time.Now().UnixNano(), rid != "")
		desc, err := frontend.DescribeNexusOperationExecution(ctx, read)
		fmt.Printf("Nexus reload %d public result=%s\n", time.Now().UnixNano(), status.Code(err))
		if err != nil {
			// Diagnose the listener independently. A successful diagnostic never replaces the failed public call.
			direct, dialErr := historyConn(ctx)
			if dialErr == nil {
				defer direct.Close()
				_, dialErr = nexuspb.NewNexusOperationServiceClient(direct).DescribeNexusOperation(ctx, &nexuspb.DescribeNexusOperationRequest{NamespaceId: q.key.ns, FrontendRequest: read})
			}
			return fmt.Errorf("public Describe failed (fresh 7234 result %v): %w", dialErr, err)
		}
		cbs := desc.GetCompletionCallbacks()
		if desc.RunId != q.key.run || desc.GetInfo().GetStatus() != completed || !proto.Equal(desc.GetResult(), req.GetSuccess()) || len(cbs) != 1 || cbs[0].GetInfo().GetState() != enums.CALLBACK_STATE_SUCCEEDED || cbs[0].GetInfo().GetAttempt() != 2 {
			return fmt.Errorf("Go readback failed")
		}
	}
	select {
	case extra := <-receiver.received:
		return fmt.Errorf("duplicate after Go reload: %s", extra.path)
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(3 * time.Second):
	}
	final, err := q.key.read(ctx)
	if err != nil || final.raw != end.raw {
		return fmt.Errorf("post-retry row changed: %v", err)
	}
	fmt.Printf("Nexus backoff %s->%s db=%d->%d->%d requests=2 duplicate=0 Go reload stable\n", from, to, q.before.Version, row.Version, final.Version)
	return nil
}

// A terminal operation can still have a live callback. Replay the same cancel
// across the swap and also try a distinct request against the explicit run.
func rejectPendingCancel(ctx context.Context, namespace string, conn grpc.ClientConnInterface, key nexusSyncKey, row nexusSyncRow, timer string, due time.Time, owner string) error {
	client := nexuspb.NewNexusOperationServiceClient(conn)
	for _, run := range []string{"", key.run} {
		_, err := client.RequestCancelNexusOperation(ctx, &nexuspb.RequestCancelNexusOperationRequest{
			NamespaceId: key.ns,
			FrontendRequest: &workflowservice.RequestCancelNexusOperationExecutionRequest{
				Namespace: namespace, OperationId: key.id, RunId: run, RequestId: "late-" + key.id + run, Reason: cancelReason,
			},
		})
		if status.Code(err) != codes.FailedPrecondition || status.Convert(err).Message() != "operation already completed" {
			return fmt.Errorf("%s pending cancel explicit=%t: %v", owner, run != "", err)
		}
		after, err := key.read(ctx)
		if err != nil {
			return err
		}
		physical, err := retryTimer(ctx, key, due)
		if err != nil {
			return err
		}
		if after.raw != row.raw || physical != timer || !time.Now().Before(due) {
			return fmt.Errorf("%s pending cancel rowEqual=%t timerEqual=%t due=%s", owner, after.raw == row.raw, physical == timer, due)
		}
		fmt.Printf("Nexus pending cancel owner=%s explicit=%t FailedPrecondition operation already completed row=identical timer=identical\n", owner, run != "")
	}
	return nil
}

func describeDelivery(ctx context.Context, conn grpc.ClientConnInterface, namespace string, key nexusSyncKey, req *h.CompleteNexusOperationChasmRequest, due time.Time) error {
	client := nexuspb.NewNexusOperationServiceClient(conn)
	for _, include := range []bool{false, true} {
		response, err := client.DescribeNexusOperation(ctx, &nexuspb.DescribeNexusOperationRequest{NamespaceId: key.ns, FrontendRequest: &workflowservice.DescribeNexusOperationExecutionRequest{
			Namespace: namespace, OperationId: key.id, IncludeOutcome: include,
		}})
		desc := response.GetFrontendResponse()
		if err != nil || desc.GetRunId() != key.run || desc.GetInfo().GetStatus() != enums.NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED || len(desc.GetCompletionCallbacks()) != 1 {
			return fmt.Errorf("describe delivery: %v", err)
		}
		if include && !proto.Equal(desc.GetResult(), req.GetSuccess()) || !include && desc.GetOutcome() != nil {
			return fmt.Errorf("incorrect outcome projection include=%t", include)
		}
		cb := desc.CompletionCallbacks[0]
		info := cb.GetInfo()
		if cb.GetTrigger().GetOperationCompleted() == nil || info.GetCallback().GetNexus() == nil || info.GetRegistrationTime() == nil || info.GetLastAttemptCompleteTime() == nil {
			return fmt.Errorf("missing callback details")
		}
		if due.IsZero() {
			if info.GetState() != enums.CALLBACK_STATE_SUCCEEDED || info.Attempt != 2 || info.NextAttemptScheduleTime != nil {
				return fmt.Errorf("missing callback success")
			}
		} else if info.GetState() != enums.CALLBACK_STATE_BACKING_OFF || info.Attempt != 1 || info.LastAttemptFailure == nil || !info.NextAttemptScheduleTime.AsTime().Equal(due) {
			return fmt.Errorf("missing callback backoff")
		}
	}
	return nil
}
