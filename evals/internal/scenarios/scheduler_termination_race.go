package scenarios

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	commonpb "go.temporal.io/api/common/v1"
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

func raceBlocker(ctx context.Context, ns, namespace string, run client.WorkflowRun) (winner string, result error) {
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
	api := metadata.AppendToOutgoingContext(attempt, headers.CallerTypeHeaderName, headers.CallerTypeAPI, headers.CallerNameHeaderName, namespace, headers.CallOriginHeaderName, "TerminateWorkflowExecution")
	type reply struct {
		identity string
		response *historyservice.TerminateWorkflowExecutionResponse
		err      error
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
			response, err := host.TerminateWorkflowExecution(api, request)
			replies <- reply{identity, response, err}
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
	for range 2 {
		call := <-replies
		fmt.Printf("termination race %s: %v\n", call.identity, call.err)
		if call.err == nil && call.response != nil && winner == "" {
			winner = call.identity
		} else if call.response != nil || status.Code(call.err) != codes.NotFound || status.Convert(call.err).Message() != "workflow execution already completed" {
			return "", fmt.Errorf("unexpected termination result %s: %v %v", call.identity, call.response, call.err)
		}
	}
	if winner == "" {
		return "", errors.New("no termination succeeded")
	}
	return winner, nil
}
