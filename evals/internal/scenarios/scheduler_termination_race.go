package scenarios

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	errordetailspb "go.temporal.io/api/errordetails/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/headers"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
)

func raceTermination() bool {
	return os.Getenv("SCHEDULER_RACE_TERMINATION") == "true"
}

func busyWorkflow(err error) error {
	failure := status.Convert(err)
	if failure.Code() != codes.ResourceExhausted || failure.Message() != "Workflow is busy." || len(failure.Details()) != 1 {
		return fmt.Errorf("expected busy workflow, got %v", err)
	}
	detail, ok := failure.Details()[0].(*errordetailspb.ResourceExhaustedFailure)
	if !ok || detail.Cause != enumspb.RESOURCE_EXHAUSTED_CAUSE_BUSY_WORKFLOW || detail.Scope != enumspb.RESOURCE_EXHAUSTED_SCOPE_NAMESPACE {
		return fmt.Errorf("wrong busy failure: %v", failure.Details())
	}
	fmt.Printf("lock timeout cause=%s scope=%s\n", detail.Cause, detail.Scope)
	return nil
}

func shorterDeadline(ctx context.Context, host historyservice.HistoryServiceClient, ns, namespace string, run client.WorkflowRun, caller string, budget time.Duration) error {
	probe, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	probe = metadata.AppendToOutgoingContext(probe, headers.CallerTypeHeaderName, caller, headers.CallerNameHeaderName, namespace)
	if caller == headers.CallerTypeAPI {
		probe = metadata.AppendToOutgoingContext(probe, headers.CallOriginHeaderName, "TerminateWorkflowExecution")
	}
	started := time.Now()
	response, err := host.TerminateWorkflowExecution(probe, &historyservice.TerminateWorkflowExecutionRequest{NamespaceId: ns, TerminateRequest: &workflowservice.TerminateWorkflowExecutionRequest{
		Namespace: namespace, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()},
		Identity: "short-waiter", Reason: "must not win",
	}})
	elapsed := time.Since(started)
	fmt.Printf("short deadline %s budget=%v elapsed=%v result=%v\n", caller, budget, elapsed, err)
	if response != nil {
		return errors.New("short waiter unexpectedly succeeded")
	}
	if caller == headers.CallerTypeAPI && budget > 500*time.Millisecond {
		if elapsed < 650*time.Millisecond || elapsed > 1050*time.Millisecond {
			return fmt.Errorf("expected 500ms API reserve, got %v after %v", err, elapsed)
		}
		return busyWorkflow(err)
	}
	if status.Code(err) != codes.DeadlineExceeded || elapsed < 250*time.Millisecond || elapsed > 600*time.Millisecond {
		return fmt.Errorf("expected caller deadline before lock timeout, got %v after %v", err, elapsed)
	}
	return nil
}

type terminationSends chan string

func (sent terminationSends) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}
func (sent terminationSends) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}
func (sent terminationSends) HandleConn(context.Context, stats.ConnStats) {}
func (sent terminationSends) HandleRPC(_ context.Context, event stats.RPCStats) {
	if payload, ok := event.(*stats.OutPayload); ok {
		sent <- payload.Payload.(*historyservice.TerminateWorkflowExecutionRequest).TerminateRequest.Identity
	}
}

func raceBlocker(ctx context.Context, ns, namespace string, run client.WorkflowRun, caller string) (winner string, result error) {
	if os.Getenv("GITHUB_ACTIONS") != "true" {
		return "", errors.New("termination race requires disposable Actions database")
	}
	if _, err := chainSQL(ctx, run.GetID(), `SET lock_timeout='5s'; BEGIN;
CREATE FUNCTION eval_termination_pause() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN PERFORM pg_advisory_xact_lock(4198,773); PERFORM pg_sleep(2); RETURN NEW; END $$;
CREATE TRIGGER eval_termination_close AFTER UPDATE ON executions
FOR EACH ROW WHEN (NEW.workflow_id=:'wid' AND OLD.next_event_id<>NEW.next_event_id)
EXECUTE FUNCTION eval_termination_pause(); COMMIT;`); err != nil {
		return "", err
	}
	defer func() {
		_, err := chainSQL(ctx, run.GetID(), `SET lock_timeout='5s'; DROP TRIGGER eval_termination_close ON executions; DROP FUNCTION eval_termination_pause();`)
		result = errors.Join(result, err)
	}()
	sent := make(terminationSends, 2)
	conn, err := grpc.NewClient("passthrough:///127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry(), grpc.WithStatsHandler(sent))
	if err != nil {
		return "", err
	}
	defer conn.Close()
	host := historyservice.NewHistoryServiceClient(conn)
	attempt, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	rpc := metadata.AppendToOutgoingContext(attempt, headers.CallerTypeHeaderName, caller, headers.CallerNameHeaderName, namespace)
	if caller == headers.CallerTypeAPI {
		rpc = metadata.AppendToOutgoingContext(rpc, headers.CallOriginHeaderName, "TerminateWorkflowExecution")
	}
	type reply struct {
		identity string
		response *historyservice.TerminateWorkflowExecutionResponse
		err      error
		elapsed  time.Duration
	}
	start := make(chan struct{})
	replies := make(chan reply, 2)
	for _, identity := range []string{"caller-A", "caller-B"} {
		details, err := converter.GetDefaultDataConverter().ToPayloads("details "+identity, run.GetRunID())
		if err != nil {
			return "", err
		}
		request := &historyservice.TerminateWorkflowExecutionRequest{NamespaceId: ns, TerminateRequest: &workflowservice.TerminateWorkflowExecutionRequest{
			Namespace: namespace, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()},
			Identity: identity, Reason: "reason " + identity, Details: details,
		}}
		go func() {
			<-start
			started := time.Now()
			response, err := host.TerminateWorkflowExecution(rpc, request)
			replies <- reply{identity, response, err, time.Since(started)}
		}()
	}
	close(start)
	seen := make(map[string]bool)
	for range 2 {
		select {
		case identity := <-sent:
			seen[identity] = true
		case <-attempt.Done():
			return "", attempt.Err()
		}
	}
	if err := eventually(attempt, 4*time.Second, func() error {
		locked, err := chainSQL(attempt, run.GetID(), `SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND classid=4198 AND objid=773 AND objsubid=2 AND granted AND database=(SELECT oid FROM pg_database WHERE datname=current_database());`)
		if err != nil || locked != "1" || len(seen) != 2 || len(replies) != 0 {
			return fmt.Errorf("missing termination overlap: sent=%v lock=%s replies=%d err=%v", seen, locked, len(replies), err)
		}
		return nil
	}); err != nil {
		return "", err
	}
	fmt.Println("termination overlap: two payloads sent, close uncommitted, zero replies")
	minimum := 400 * time.Millisecond
	var probeErr error
	if os.Getenv("SCHEDULER_LOCK_DEADLINES") == "true" {
		minimum = 950 * time.Millisecond
		if caller == headers.CallerTypeBackgroundHigh {
			probeErr = shorterDeadline(attempt, host, ns, namespace, run, headers.CallerTypeAPI, 1250*time.Millisecond)
		} else {
			for _, kind := range []string{headers.CallerTypeBackgroundHigh, headers.CallerTypeAPI} {
				probeErr = errors.Join(probeErr, shorterDeadline(attempt, host, ns, namespace, run, kind, 300*time.Millisecond))
			}
		}
	}
	for range 2 {
		call := <-replies
		fmt.Printf("termination race %s %s after %v: %v\n", caller, call.identity, call.elapsed, call.err)
		if call.err == nil && call.response != nil && winner == "" {
			winner = call.identity
		} else if caller == headers.CallerTypeBackgroundHigh {
			if call.response != nil || call.elapsed < minimum || call.elapsed > 1500*time.Millisecond {
				return "", fmt.Errorf("unexpected background lock timeout: %v in %v", call.err, call.elapsed)
			}
			if err := busyWorkflow(call.err); err != nil {
				return "", err
			}
		} else if call.response != nil || status.Code(call.err) != codes.NotFound || status.Convert(call.err).Message() != "workflow execution already completed" || call.elapsed < 2*time.Second {
			return "", fmt.Errorf("unexpected termination result %s: %v %v", call.identity, call.response, call.err)
		}
	}
	if winner == "" {
		return "", errors.New("no termination succeeded")
	}
	return winner, probeErr
}
