package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	replication "go.temporal.io/api/replication/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

type continuityFixture struct {
	canceledHistory *history.History

	inflight *failoverActivity
	dir      string
	loss     *reverseLoss
	stall    *readerStall
	name, ns string
	runs     []*common.WorkflowExecution
}

func (f *continuityFixture) start(ctx context.Context, active *restoreCluster) error {
	req := smokeStartRequest(f.name)
	req.WorkflowId = shardOnePrefixed(f.ns, "continuity-")
	req.WorkflowExecutionTimeout = durationpb.New(15 * time.Minute)
	if err := awaitRestore(ctx, "continuity start", func(call context.Context) error {
		resp, err := active.workflow.StartWorkflowExecution(call, req)
		if err == nil {
			f.runs = append(f.runs, &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: resp.RunId})
		}
		return err
	}); err != nil {
		return err
	}
	return nil
}

func (f *continuityFixture) seed(ctx context.Context, active *restoreCluster) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || active.address != "127.0.0.1:7233" {
		return fmt.Errorf("continuity requires isolated Actions clusters")
	}
	f.name = "continuity-" + uuid.NewString()
	_, err := active.workflow.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{
		Namespace: f.name, WorkflowExecutionRetentionPeriod: durationpb.New(72 * time.Hour),
	})
	if err != nil {
		return err
	}
	desc, err := active.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: f.name})
	if err != nil {
		return err
	}
	f.ns = desc.NamespaceInfo.Id
	for range 2 {
		if err := f.start(ctx, active); err != nil {
			return err
		}
	}
	_, err = active.workflow.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{
		Namespace: f.name, WorkflowExecution: f.runs[1], Reason: "pre-reader close",
	})
	return err
}

func (f *continuityFixture) verify(ctx context.Context, active, standby *restoreCluster) error {
	_, err := active.workflow.UpdateNamespace(ctx, &wf.UpdateNamespaceRequest{
		Namespace: f.name, PromoteNamespace: true, ReplicationConfig: &replication.NamespaceReplicationConfig{
			Clusters: []*replication.ClusterReplicationConfig{{ClusterName: active.name}, {ClusterName: standby.name}},
		},
	})
	if err != nil {
		return err
	}
	if err := standby.waitState(ctx, f.name, enums.NAMESPACE_STATE_REGISTERED, ""); err != nil {
		return err
	}
	local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
	desc, err := standby.workflow.DescribeNamespace(local, &wf.DescribeNamespaceRequest{Namespace: f.name})
	if err != nil || desc.GetNamespaceInfo().GetId() != f.ns {
		return fmt.Errorf("destination namespace identity mismatch: %v", err)
	}
	if err := f.start(local, active); err != nil {
		return err
	}
	// Capture the retained task bound independently of the durable ACK.
	db := &workerCluster{restoreCluster: active}
	value, err := db.sql(local, "SELECT max(task_id) FROM replication_tasks WHERE shard_id=1")
	if err != nil {
		return err
	}
	last, err := strconv.ParseInt(value, 10, 64)
	if err != nil || last <= 0 {
		return fmt.Errorf("missing retained shard-1 task: %q", value)
	}
	if err := awaitRestore(local, "control delivered past shard cutoff", func(call context.Context) error {
		_, next, err := pollCheckpoint(call)
		if err != nil || next <= last {
			return fmt.Errorf("reader next=%d last=%d: %v", next, last, err)
		}
		got, err := fullLocalHistory(call, standby.workflow, f.name, f.runs[2])
		if err != nil || len(got.GetEvents()) != 2 {
			return fmt.Errorf("control history: %v", err)
		}
		fmt.Printf("control durable next=%d last=%d\n", next, last)
		return nil
	}); err != nil {
		return err
	}
	var pairs []historyPair
	target := &workerCluster{restoreCluster: standby}
	for i, run := range f.runs {
		source, err := fullLocalHistory(local, active.workflow, f.name, run)
		if err != nil || len(source.GetEvents()) != []int{2, 3, 2}[i] {
			return fmt.Errorf("source run %d: %v %v", i, source, err)
		}
		id, err := uuid.Parse(run.RunId)
		if err != nil {
			return err
		}
		key := fmt.Sprintf("decode('%x','hex')", id[:])
		value, err := db.sql(local, "SELECT next_event_id FROM executions WHERE run_id="+key)
		if err != nil {
			return err
		}
		next, err := strconv.ParseInt(value, 10, 64)
		if err != nil {
			return fmt.Errorf("invalid source boundary %q", value)
		}
		pair := historyPair{NamespaceID: f.ns, WorkflowID: run.WorkflowId, RunID: run.RunId, SourceNext: next}
		if pair.Source, err = proto.Marshal(source); err != nil {
			return err
		}
		destination, err := fullLocalHistory(local, standby.workflow, f.name, run)
		switch status.Code(err) {
		case codes.NotFound, codes.InvalidArgument:
			if status.Code(err) == codes.InvalidArgument && status.Convert(err).Message() != "Requested workflow history not found, may have passed retention period." {
				return err
			}
			// Frontend also uses this error for retention. Require independent
			// absence of the fresh run and its history in the local database.
			rows, err := target.sql(local, fmt.Sprintf(`SELECT
 (SELECT count(*) FROM executions WHERE run_id=%[1]s),
 (SELECT count(*) FROM current_executions WHERE run_id=%[1]s),
 (SELECT count(*) FROM history_tree WHERE tree_id=%[1]s),
 (SELECT count(*) FROM history_node WHERE tree_id=%[1]s)`, key))
			if err != nil || rows != "0|0|0|0" {
				return fmt.Errorf("ambiguous destination absence rows=%q: %v", rows, err)
			}
			pair.DestinationNotFound = true
		case codes.OK:
			if pair.Destination, err = proto.Marshal(destination); err != nil {
				return err
			}
		default:
			return err
		}
		pairs = append(pairs, pair)
	}
	raw, err := json.Marshal(pairs)
	if err != nil {
		return err
	}
	var report bytes.Buffer
	err = historyContinuity(bytes.NewReader(raw), &report)
	fmt.Printf("continuity report %s", report.String())
	var results []continuityResult
	if err == nil || json.Unmarshal(report.Bytes(), &results) != nil || len(results) != 3 {
		return fmt.Errorf("expected blocked continuity: %v", err)
	}
	for i, result := range results {
		if len(result.Different) != 0 || (i == 2 && len(result.Missing) != 0) ||
			(i < 2 && (len(result.Missing) != 1 || result.Missing[0] != [2]int64{1, int64(i + 2)})) {
			return fmt.Errorf("unexpected history ranges: %+v", result)
		}
	}
	fmt.Println("continuity blocked despite caught-up readers")
	if os.Getenv("READER_BACKFILL") == "true" {
		return f.backfill(local, active, standby, pairs)
	}
	return nil
}
