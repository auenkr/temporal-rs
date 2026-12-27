package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

var HistoryInspection = Scenario{Name: "history_inspection", Once: true, Run: historyInspection}

func historyInspection(ctx context.Context, env *Env) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" {
		return fmt.Errorf("requires disposable Actions postgres")
	}
	namespace, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	ns := namespace.GetNamespaceInfo().GetId()
	workflowID := uuid.NewString()
	for common.WorkflowIDToHistoryShard(ns, workflowID, 4) != 3 {
		workflowID = uuid.NewString()
	}
	run, err := env.startID(ctx, workflowID, waitWorkflow)
	if err != nil {
		return err
	}
	if err := env.Client.SignalWorkflow(ctx, workflowID, run.GetRunID(), finishSignal, "inspect"); err != nil {
		return err
	}
	if err := wantResult(ctx, run, "inspect"); err != nil {
		return err
	}
	ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(os.Stdout))
	execution := &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: run.GetRunID()}
	original := os.Getenv("HISTORY_IMPL")
	peers := env.Cluster.PIDs()
	var previous storedRun
	var snapshot *persistencepb.WorkflowMutableState
	for index, impl := range []string{original, cluster.Go, original} {
		if index > 0 {
			if err := env.Cluster.SwapHistory(ctx, impl); err != nil {
				return err
			}
			current := env.Cluster.PIDs()
			for _, service := range cluster.Services {
				if (current[service] != peers[service]) != (service == "history") {
					return fmt.Errorf("unexpected PID transition: %v -> %v", peers, current)
				}
			}
			peers = current
		}
		state, err := inspectHistoryHost(ctx, ns, execution)
		if err != nil {
			return fmt.Errorf("phase %d %s: %w", index, impl, err)
		}
		row, err := inspectRun(ctx, ns, run)
		if err != nil {
			return err
		}
		if row.shard != 3 || row.epoch <= previous.epoch || row.next != state.NextEventId || !proto.Equal(row.root, state.ChasmNodes[""].GetMetadata()) {
			return fmt.Errorf("%s inspection disagrees with SQL shard=%d epoch=%d prior=%d next=%d", impl, row.shard, row.epoch, previous.epoch, row.next)
		}
		if snapshot != nil && (!proto.Equal(snapshot, state) || previous.nodeBytes != row.nodeBytes) {
			return fmt.Errorf("%s takeover changed the closed run or persisted CHASM tree", impl)
		}
		snapshot, previous = state, row
		fmt.Printf("inspection phase=%d impl=%s peers=%v shard=%d epoch=%d next=%d\n", index, impl, peers, row.shard, row.epoch, row.next)
	}
	return nil
}

func inspectHistoryHost(ctx context.Context, ns string, execution *commonpb.WorkflowExecution) (*persistencepb.WorkflowMutableState, error) {
	conn, err := historyConn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	history := historyservice.NewHistoryServiceClient(conn)
	for _, request := range []*historyservice.DescribeHistoryHostRequest{{ShardId: 5}, {ShardId: 5, NamespaceId: ns}, {ShardId: 5, WorkflowExecution: execution}} {
		_, err := history.DescribeHistoryHost(ctx, request)
		if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "shard Id cannot be larger than max shard count" {
			return nil, fmt.Errorf("expected shard bound error for %v: %v", request, err)
		}
	}
	for _, request := range []*historyservice.DescribeHistoryHostRequest{{}, {ShardId: 3}, {ShardId: 5, NamespaceId: ns, WorkflowExecution: execution}} {
		host, err := history.DescribeHistoryHost(ctx, request)
		if err != nil {
			return nil, err
		}
		ids := slices.Sorted(slices.Values(host.ShardIds))
		cache := host.GetNamespaceCache()
		if !slices.Equal(ids, []int32{1, 2, 3, 4}) || host.ShardsNumber != 4 || host.Address == "" || cache.GetItemsInCacheByIdCount() == 0 || cache.GetItemsInCacheByNameCount() == 0 {
			return nil, fmt.Errorf("invalid host snapshot %v", host)
		}
	}
	for id, message := range map[string]string{"": "Namespace not set on request.", "bad": "Invalid namespace UUID."} {
		_, err := history.DescribeMutableState(ctx, &historyservice.DescribeMutableStateRequest{NamespaceId: id, Execution: execution})
		if _, ok := serviceerror.FromStatus(status.Convert(err)).(*serviceerror.InvalidArgument); !ok || status.Convert(err).Message() != message {
			return nil, fmt.Errorf("namespace %q expected InvalidArgument %q: %v", id, message, err)
		}
	}
	missing := &commonpb.WorkflowExecution{WorkflowId: execution.WorkflowId, RunId: uuid.NewString()}
	_, err = history.DescribeMutableState(ctx, &historyservice.DescribeMutableStateRequest{NamespaceId: ns, Execution: missing})
	if _, ok := serviceerror.FromStatus(status.Convert(err)).(*serviceerror.NotFound); !ok {
		return nil, fmt.Errorf("expected missing run NotFound: %v", err)
	}
	var snapshot *persistencepb.WorkflowMutableState
	for _, request := range []*historyservice.DescribeMutableStateRequest{
		{NamespaceId: ns, Execution: execution},
		{NamespaceId: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: execution.WorkflowId}, SkipForceReload: true},
	} {
		response, err := history.DescribeMutableState(ctx, request)
		if err != nil {
			return nil, err
		}
		state := response.GetDatabaseMutableState()
		info := state.GetExecutionInfo()
		if info.GetNamespaceId() != ns || info.GetWorkflowId() != execution.WorkflowId || state.GetExecutionState().GetRunId() != execution.RunId || state.GetExecutionState().GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED {
			return nil, fmt.Errorf("wrong closed execution for %v", request)
		}
		if !proto.Equal(response.CurrentStorageUsage, info.GetExecutionStats().GetStorageUsage()) || !proto.Equal(state, response.CacheMutableState) || snapshot != nil && !proto.Equal(snapshot, state) {
			return nil, fmt.Errorf("storage, cache or current-run mismatch for %v", request)
		}
		snapshot = state
	}
	return snapshot, nil
}
