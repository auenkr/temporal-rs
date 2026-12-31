package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"

	"github.com/google/uuid"
	admin "go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

var errLostImportToken = errors.New("discarded staging token")

// Account for the original uncommitted branch separately. Every other
// node must belong to exactly one replacement tree.
func publishedNodes(trees, nodes, abandoned string) ([]string, error) {
	branches := strings.Split(trees, ",")
	all := strings.Split(nodes, ",")
	if abandoned != "" {
		original := strings.Split(abandoned, "|")
		if len(branches) != 2 || !slices.Contains(branches, original[2]) || !slices.Contains(all, original[3]) {
			return nil, fmt.Errorf("lost staged evidence %q trees=%s nodes=%s", abandoned, trees, nodes)
		}
		branches = slices.DeleteFunc(branches, func(s string) bool { return s == original[2] })
		index := slices.Index(all, original[3])
		all = slices.Delete(all, index, index+1)
	}
	if len(branches) != 1 || len(all) == 0 {
		return nil, fmt.Errorf("unexpected trees=%s nodes=%s", trees, nodes)
	}
	branch, _, _ := strings.Cut(branches[0], ":")
	for _, node := range all {
		if !strings.Contains(node, ":"+branch+":") {
			return nil, fmt.Errorf("node outside replacement tree: %s", node)
		}
	}
	return all, nil
}

func (f *continuityFixture) checkRestaged(ctx context.Context, standby *restoreCluster, i int, abandoned string) error {
	run := f.runs[i]
	_, err := fullLocalHistory(ctx, standby.workflow, f.name, run)
	if status.Code(err) != codes.NotFound && !(status.Code(err) == codes.InvalidArgument && status.Convert(err).Message() == "Requested workflow history not found, may have passed retention period.") {
		return fmt.Errorf("expected hidden restaged history: %v", err)
	}
	id, err := uuid.Parse(run.RunId)
	if err != nil {
		return err
	}
	db := &workerCluster{restoreCluster: standby}
	rows, err := db.sql(ctx, fmt.Sprintf(`WITH k AS (SELECT decode('%x','hex') AS id)
SELECT (SELECT count(*) FROM executions WHERE run_id=id),
 (SELECT count(*) FROM current_executions WHERE run_id=id OR workflow_id='%s'),
 (SELECT string_agg(encode(branch_id,'hex') || ':' || xmin::text, ',' ORDER BY branch_id) FROM history_tree WHERE tree_id=id),
 (SELECT string_agg(node_id::text || ':' || encode(branch_id,'hex') || ':' || xmin::text, ',' ORDER BY node_id,branch_id) FROM history_node WHERE tree_id=id)
FROM k`, id[:], run.WorkflowId))
	parts := strings.Split(rows, "|")
	if err != nil || len(parts) != 4 || parts[0] != "0" || parts[1] != "0" {
		return fmt.Errorf("restaged rows=%q: %v", rows, err)
	}
	nodes, err := publishedNodes(parts[2], parts[3], abandoned)
	if err != nil || len(nodes) != 1 || !strings.HasPrefix(nodes[0], "1:") {
		return fmt.Errorf("restaged nodes=%q: %v", rows, err)
	}
	fmt.Printf("resumed unpublished history run=%d from source rows=%s\n", i, rows)
	return nil
}

// Interrupt only after the first successful Admin response.
func (f *continuityFixture) resumeImport(ctx context.Context, standby *restoreCluster, target admin.AdminServiceClient, i int, req *admin.ImportWorkflowExecutionRequest, abandoned *string) error {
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
 (SELECT encode(branch_id,'hex') || ':' || xmin::text FROM history_tree WHERE tree_id=id),
 (SELECT node_id::text || ':' || encode(branch_id,'hex') || ':' || xmin::text FROM history_node WHERE tree_id=id)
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
	if os.Getenv("READER_TOKEN_LOSS") == "true" {
		req.Token = nil
		*abandoned = staged
		fmt.Printf("discarded token for unpublished run=%d pid=%d->%d rows=%s\n", i, old.Process.Pid, fresh.Process.Pid, staged)
		return errLostImportToken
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
