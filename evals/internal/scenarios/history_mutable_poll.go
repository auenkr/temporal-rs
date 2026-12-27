package scenarios

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	historypb "go.temporal.io/server/api/history/v1"
	"go.temporal.io/server/api/historyservice/v1"
	servererror "go.temporal.io/server/common/serviceerror"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

var HistoryMutablePoll = Scenario{Name: "history_mutable_poll", Once: true, Run: historyMutablePoll}

func historyMutablePoll(ctx context.Context, env *Env) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" {
		return fmt.Errorf("requires disposable Actions postgres")
	}
	description, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	ns := description.GetNamespaceInfo().GetId()
	ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(os.Stdout))
	for _, target := range []string{cluster.Go, os.Getenv("HISTORY_IMPL")} {
		run, err := env.start(ctx, waitWorkflow)
		if err != nil {
			return err
		}
		if err := env.waitForState(ctx, run, waiting); err != nil {
			return err
		}
		execution := &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}
		before, err := inspectRun(ctx, ns, run)
		if err != nil {
			return err
		}
		baseline, err := mutableWait(ctx, ns, execution, before.next, nil, nil)
		if err != nil {
			return fmt.Errorf("idle poll: %w", err)
		}
		peers := env.Cluster.PIDs()
		if err := env.Cluster.SwapHistory(ctx, target); err != nil {
			return err
		}
		current := env.Cluster.PIDs()
		for _, service := range cluster.Services {
			if (current[service] != peers[service]) != (service == "history") {
				return fmt.Errorf("unexpected takeover: %v -> %v", peers, current)
			}
		}
		wake := func() error {
			return env.Client.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), finishSignal, "wake")
		}
		if _, err := mutableWait(ctx, ns, execution, before.next, baseline, wake); err != nil {
			return fmt.Errorf("%s takeover wake: %w", target, err)
		}
		if err := wantResult(ctx, run, "wake"); err != nil {
			return err
		}
		after, err := inspectRun(ctx, ns, run)
		if err != nil {
			return err
		}
		if after.shard != before.shard || after.epoch <= before.epoch || after.next <= before.next {
			return fmt.Errorf("invalid persisted takeover: shard %d -> %d range %d -> %d next %d -> %d", before.shard, after.shard, before.epoch, after.epoch, before.next, after.next)
		}
	}
	return nil
}

func mutableWait(ctx context.Context, ns string, execution *commonpb.WorkflowExecution, next int64, prior *historyservice.GetMutableStateResponse, wake func() error) (*historyservice.GetMutableStateResponse, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	conn, err := historyConn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	history := historyservice.NewHistoryServiceClient(conn)
	base, err := history.GetMutableState(ctx, &historyservice.GetMutableStateRequest{NamespaceId: ns, Execution: execution})
	if err != nil || base.GetNextEventId() != next || !proto.Equal(base.GetExecution(), execution) || base.GetWorkflowStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING || len(base.GetCurrentBranchToken()) == 0 {
		return nil, fmt.Errorf("unexpected initial mutable state: %v, %v", base, err)
	}
	if prior != nil && (!bytes.Equal(prior.CurrentBranchToken, base.CurrentBranchToken) || !proto.Equal(prior.VersionHistories, base.VersionHistories)) {
		return nil, fmt.Errorf("branch changed during takeover")
	}
	histories := base.GetVersionHistories()
	index := int(histories.GetCurrentVersionHistoryIndex())
	if index < 0 || index >= len(histories.GetHistories()) {
		return nil, fmt.Errorf("missing current history")
	}
	items := histories.Histories[index].GetItems()
	if len(items) == 0 || items[len(items)-1].GetEventId() != next-1 {
		return nil, fmt.Errorf("invalid version boundary %v for next=%d", items, next)
	}
	item := items[len(items)-1]
	bad := &historypb.VersionHistoryItem{EventId: item.EventId, Version: item.Version - 1}
	token := []byte("wrong-branch")
	_, getErr := history.GetMutableState(ctx, &historyservice.GetMutableStateRequest{NamespaceId: ns, Execution: execution, VersionHistoryItem: bad, CurrentBranchToken: token})
	_, pollErr := history.PollMutableState(ctx, &historyservice.PollMutableStateRequest{NamespaceId: ns, Execution: execution, VersionHistoryItem: bad, CurrentBranchToken: token})
	want, ok := servererror.NewCurrentBranchChanged(base.CurrentBranchToken, token, nil, nil).(*servererror.CurrentBranchChanged)
	if !ok {
		return nil, fmt.Errorf("pinned Go returned an unexpected branch error type")
	}
	if transitions := base.GetTransitionHistory(); len(transitions) > 0 {
		want.CurrentVersionedTransition = transitions[len(transitions)-1]
	}
	for _, callErr := range []error{getErr, pollErr} {
		if callErr == nil || !proto.Equal(status.Convert(callErr).Proto(), want.Status().Proto()) {
			return nil, fmt.Errorf("branch error %v, want %v", status.Convert(callErr).Proto(), want.Status().Proto())
		}
	}
	type outcome struct {
		method string
		state  interface {
			GetExecution() *commonpb.WorkflowExecution
			GetNextEventId() int64
			GetCurrentBranchToken() []byte
			GetVersionHistories() *historypb.VersionHistories
			GetWorkflowStatus() enumspb.WorkflowExecutionStatus
		}
		elapsed time.Duration
		err     error
	}
	results := make(chan outcome, 2)
	go func() {
		start := time.Now()
		response, err := history.GetMutableState(ctx, &historyservice.GetMutableStateRequest{NamespaceId: ns, Execution: execution, ExpectedNextEventId: next, CurrentBranchToken: base.CurrentBranchToken, VersionHistoryItem: item})
		results <- outcome{"Get", response, time.Since(start), err}
	}()
	go func() {
		start := time.Now()
		response, err := history.PollMutableState(ctx, &historyservice.PollMutableStateRequest{NamespaceId: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: execution.WorkflowId}, ExpectedNextEventId: next, CurrentBranchToken: base.CurrentBranchToken, VersionHistoryItem: item})
		results <- outcome{"Poll", response, time.Since(start), err}
	}()
	if wake != nil {
		select {
		case early := <-results:
			return nil, fmt.Errorf("%s returned before signal: %v", early.method, early.err)
		case <-time.After(500 * time.Millisecond):
		}
		if err := wake(); err != nil {
			return nil, err
		}
	}
	for range 2 {
		result := <-results
		state := result.state
		if result.err != nil || !proto.Equal(state.GetExecution(), execution) || !bytes.Equal(state.GetCurrentBranchToken(), base.CurrentBranchToken) {
			return nil, fmt.Errorf("%s incorrect run or branch: %v", result.method, result.err)
		}
		fmt.Printf("%s wake=%t elapsed=%v next=%d -> %d status=%v\n", result.method, wake != nil, result.elapsed, next, state.GetNextEventId(), state.GetWorkflowStatus())
		updated := state.GetVersionHistories()
		branch := int(updated.GetCurrentVersionHistoryIndex())
		if branch < 0 || branch >= len(updated.GetHistories()) {
			return nil, fmt.Errorf("%s missing current branch", result.method)
		}
		boundary := updated.Histories[branch].GetItems()
		if len(boundary) == 0 || boundary[len(boundary)-1].GetEventId() != state.GetNextEventId()-1 || !bytes.Equal(updated.Histories[branch].GetBranchToken(), base.CurrentBranchToken) {
			return nil, fmt.Errorf("%s returned inconsistent version history", result.method)
		}
		if wake == nil {
			if result.elapsed < 3500*time.Millisecond || result.elapsed >= 6*time.Second || state.GetNextEventId() != next || state.GetWorkflowStatus() != base.WorkflowStatus || !proto.Equal(state.GetVersionHistories(), histories) {
				return nil, fmt.Errorf("%s did not expire with unchanged state", result.method)
			}
		} else if result.elapsed < 400*time.Millisecond || result.elapsed >= 3500*time.Millisecond || state.GetNextEventId() <= next {
			return nil, fmt.Errorf("%s did not wake on progress", result.method)
		}
	}
	return base, nil
}
