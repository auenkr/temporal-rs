package main

import (
	"context"
	"fmt"
	"strings"

	"github.com/google/uuid"
	admin "go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Interrupt only after the first successful Admin response. The client
// retains the opaque token while the receiver loses all in-memory state.
func (f *continuityFixture) resumeImport(ctx context.Context, standby *restoreCluster, target admin.AdminServiceClient, i int, req *admin.ImportWorkflowExecutionRequest) error {
	if len(standby.peers) != 2 || standby.peers[0] == nil || len(req.Token) == 0 {
		return fmt.Errorf("expected isolated standby History and saved import token")
	}
	control, err := fullLocalHistory(ctx, standby.workflow, f.name, f.runs[2])
	if err != nil {
		return err
	}
	id, err := uuid.Parse(req.Execution.RunId)
	if err != nil {
		return err
	}
	db := &workerCluster{restoreCluster: standby}
	var staged string
	check := func(live bool) error {
		if live {
			_, err := fullLocalHistory(ctx, standby.workflow, f.name, req.Execution)
			if status.Code(err) != codes.NotFound && !(status.Code(err) == codes.InvalidArgument && status.Convert(err).Message() == "Requested workflow history not found, may have passed retention period.") {
				return fmt.Errorf("expected unpublished import: %v", err)
			}
		}
		rows, err := db.sql(ctx, fmt.Sprintf(`WITH k AS (SELECT decode('%x','hex') AS id)
SELECT (SELECT count(*) FROM executions WHERE run_id=id),
 (SELECT count(*) FROM current_executions WHERE run_id=id OR workflow_id='%s'),
 (SELECT xmin FROM history_tree WHERE tree_id=id),
 (SELECT node_id::text || ':' || xmin::text FROM history_node WHERE tree_id=id)
FROM k`, id[:], req.Execution.WorkflowId))
		fields := strings.Split(rows, "|")
		if err != nil || len(fields) != 4 || fields[0] != "0" || fields[1] != "0" || fields[2] == "" || !strings.HasPrefix(fields[3], "1:") || (staged != "" && rows != staged) {
			return fmt.Errorf("unexpected staged rows before=%q now=%q: %v", staged, rows, err)
		}
		staged = rows
		return nil
	}
	if err := check(true); err != nil {
		return err
	}
	old := standby.peers[0]
	if err := killUpdateReceiver(old); err != nil {
		return err
	}
	standby.peers[0] = nil
	if err := check(false); err != nil {
		return err
	}
	fresh, err := standby.launch(ctx, old.Path, fmt.Sprintf("resume-%d", i), "history")
	if err != nil {
		return err
	}
	standby.peers[0] = fresh
	if old.Process.Pid == fresh.Process.Pid {
		return fmt.Errorf("expected new standby History PID")
	}
	if err := awaitRestore(ctx, "read control after History restart", func(call context.Context) error {
		got, err := fullLocalHistory(call, standby.workflow, f.name, f.runs[2])
		if err != nil || !proto.Equal(control, got) {
			return fmt.Errorf("control history after restart: %v", err)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := check(true); err != nil {
		return err
	}
	resp, err := target.ImportWorkflowExecution(ctx, req)
	if err != nil || len(resp.GetToken()) == 0 {
		return fmt.Errorf("repeat staged batch after restart: %v", err)
	}
	req.Token = resp.Token
	if err := check(true); err != nil {
		return err
	}
	fmt.Printf("resumed unpublished history run=%d binary=%s pid=%d->%d rows=%s\n", i, old.Path, old.Process.Pid, fresh.Process.Pid, staged)
	return nil
}
