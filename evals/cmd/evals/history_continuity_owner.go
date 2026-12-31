package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"github.com/google/uuid"
	admin "go.temporal.io/server/api/adminservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// The relay keeps native delivery paused across receiver reconnection.
func (f *continuityFixture) suffixTakeover(ctx context.Context, standby *restoreCluster, target admin.AdminServiceClient, req *admin.ImportWorkflowExecutionRequest) error {
	if len(standby.peers) != 2 || standby.peers[0] == nil || len(req.Token) == 0 || len(req.HistoryBatches) != 0 {
		return fmt.Errorf("expected isolated standby and pending suffix commit")
	}
	id, err := uuid.Parse(req.Execution.RunId)
	if err != nil {
		return err
	}
	db := &workerCluster{restoreCluster: standby}
	snapshot := func() (string, error) {
		return db.sql(ctx, fmt.Sprintf(`WITH k AS (SELECT decode('%x','hex') AS id)
SELECT (SELECT xmin FROM executions WHERE run_id=id AND next_event_id=3),
 (SELECT xmin FROM current_executions WHERE run_id=id AND workflow_id='%s'),
 (SELECT encode(branch_id,'hex') || ':' || xmin::text FROM history_tree WHERE tree_id=id),
 (SELECT string_agg(node_id::text,',' ORDER BY node_id) FROM history_node WHERE tree_id=id),
 (SELECT string_agg(xmin::text,',' ORDER BY node_id) FROM history_node WHERE tree_id=id)
FROM k`, id[:], req.Execution.WorkflowId))
	}
	rows, err := snapshot()
	fields := strings.Split(rows, "|")
	if err != nil || len(fields) != 5 || fields[0] == "" || fields[1] == "" || fields[2] == "" || fields[3] != "1,3,4" {
		return fmt.Errorf("expected staged suffix rows=%q: %v", rows, err)
	}
	before, err := standbyRange(ctx)
	if err != nil {
		return err
	}
	old := standby.peers[0]
	binary := old.Path
	switch os.Getenv("RESTORE_RUST_PEERS") {
	case "sender":
		binary = os.Getenv("RUST_SERVER")
	case "sender-rust":
		binary = os.Getenv("GO_SERVER")
	}
	if err := killUpdateReceiver(old); err != nil {
		return err
	}
	standby.peers[0] = nil
	fresh, err := standby.launch(ctx, binary, "suffix-takeover", "history")
	if err != nil {
		return err
	}
	standby.peers[0] = fresh
	if fresh.Process.Pid == old.Process.Pid {
		return fmt.Errorf("receiver PID unchanged")
	}
	var after int64
	if err := awaitRestore(ctx, "new standby shard owner", func(call context.Context) error {
		control, err := fullLocalHistory(call, standby.workflow, f.name, f.runs[2])
		if err != nil || len(control.GetEvents()) != 2 {
			return fmt.Errorf("takeover control: %v", err)
		}
		after, err = standbyRange(call)
		if err != nil || after <= before {
			return fmt.Errorf("range %d -> %d: %v", before, after, err)
		}
		return nil
	}); err != nil {
		return err
	}
	if binary == os.Getenv("RUST_SERVER") {
		if err := rejectSiblingCommit(ctx, target, req); err != nil {
			return err
		}
	}
	if got, err := snapshot(); err != nil || got != rows {
		return fmt.Errorf("staged suffix changed during takeover %q -> %q: %v", rows, got, err)
	}
	fmt.Printf("suffix takeover range=%d->%d pid=%d->%d binary=%s->%s\n", before, after, old.Process.Pid, fresh.Process.Pid, old.Path, binary)
	return nil
}

// Exercise Rust's persisted-prefix check with an unrelated physical branch
// of the same tree. Keep the original request intact for the real commit.
func rejectSiblingCommit(ctx context.Context, target admin.AdminServiceClient, req *admin.ImportWorkflowExecutionRequest) error {
	var token struct {
		ExistsInDB      bool
		DBRecordVersion int64
		DBHistorySize   int64
		MutableStateRow []byte
	}
	var state pb.WorkflowMutableState
	if json.Unmarshal(req.Token, &token) != nil || !token.ExistsInDB || proto.Unmarshal(token.MutableStateRow, &state) != nil || state.NextEventId != 5 {
		return fmt.Errorf("expected existing execution with staged suffix")
	}
	histories := state.GetExecutionInfo().GetVersionHistories()
	if len(histories.GetHistories()) != 1 {
		return fmt.Errorf("expected one staged history")
	}
	h := histories.Histories[0]
	var branch pb.HistoryBranch
	if proto.Unmarshal(h.BranchToken, &branch) != nil || branch.TreeId != req.Execution.RunId {
		return fmt.Errorf("unexpected staged tree")
	}
	branch.BranchId = uuid.NewString()
	var err error
	if h.BranchToken, err = proto.Marshal(&branch); err != nil {
		return err
	}
	if token.MutableStateRow, err = proto.Marshal(&state); err != nil {
		return err
	}
	other := proto.Clone(req).(*admin.ImportWorkflowExecutionRequest)
	if other.Token, err = json.Marshal(token); err != nil {
		return err
	}
	_, err = target.ImportWorkflowExecution(ctx, other)
	if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "Invalid import token." {
		return fmt.Errorf("expected rejection of conflicting branch: %v", err)
	}
	fmt.Println("conflicting suffix branch rejected")
	return nil
}
