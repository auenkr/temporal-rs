package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	enum "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	api "go.temporal.io/api/workflowservice/v1"
	server "go.temporal.io/server/api/enums/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

func checkReset(dir string) error {
	arm := filepath.Base(dir)
	if (arm != "gggg" && arm != "rrrr" && arm != "rggg" && arm != "grgg" && arm != "rrgg") || os.Getenv("DBNAME") != "canary_"+arm {
		return fmt.Errorf("wrong reset database")
	}
	var ids map[string]string
	var req api.ResetWorkflowExecutionRequest
	if err := read(dir, "runs.json", &ids); err != nil {
		return err
	}
	if err := read(dir, "request.json", &req); err != nil {
		return err
	}
	old, next, point := ids["base"], ids["reset"], req.WorkflowTaskFinishEventId
	if len(ids) != 2 || old == next || uuid.Validate(old) != nil || uuid.Validate(next) != nil ||
		req.WorkflowExecution.GetRunId() != old || req.WorkflowExecution.GetWorkflowId() != "reset-signals" || point <= 1 {
		return fmt.Errorf("reset request mismatch")
	}
	l := &ledger{Namespace: req.Namespace, Runs: map[string]run{}}
	for id, status := range map[string]enum.WorkflowExecutionStatus{
		old:  enum.WORKFLOW_EXECUTION_STATUS_TERMINATED,
		next: enum.WORKFLOW_EXECUTION_STATUS_COMPLETED,
	} {
		var h history.History
		if err := read(dir, id+".json", &h); err != nil {
			return err
		}
		if int64(len(h.Events)) <= point {
			return fmt.Errorf("short reset history")
		}
		l.Runs[id] = run{"reset-signals", "ResetSignals", status, h.Events}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s, err := collect(ctx, l)
	if err != nil {
		return err
	}
	if err := validateReset(l, s, old, next, point); err != nil {
		return err
	}
	if os.Getenv("CANARY_RESET_HANDOFF") == "true" {
		var held openProof
		if err := read(dir, "live/reset-signals-after-sql.json", &held); err != nil {
			return err
		}
		if held.Run != old || held.Namespace != s.Namespace || held.Next != 13 ||
			held.Shard != s.Current[0].Shard || held.Branch != s.Nodes[old][0].Branch {
			return fmt.Errorf("held branch changed before reset")
		}
		var fork string
		for _, b := range s.Nodes[old] {
			if b.Branch != held.Branch {
				fork = b.Branch
				break
			}
		}
		fmt.Fprintf(os.Stderr, "reset tree=%s original=%s forked=%s\n", old, held.Branch, fork)
	}
	s.Current[0].ID = old
	if err := validateReset(l, s, old, next, point); err == nil || err.Error() != "reset current" {
		return fmt.Errorf("stale current control: %v", err)
	}
	s.Current[0].ID = next
	if err := validateReset(l, s, old, next, point+1); err == nil || err.Error() != "reset ancestry" {
		return fmt.Errorf("fork point control: %v", err)
	}
	fmt.Printf("%s SQL namespace=%s base=%s reset=%s current=%s fork=%d executions=2 visibility=2 controls=2\n", arm, s.Namespace, old, next, s.Current[0].ID, point)
	return nil
}

// A reset shares the original tree. Compare the inherited prefix and both
// physical suffixes without weakening validateClosed's single-branch checks.
func validateReset(l *ledger, s *snapshot, old, next string, point int64) error {
	if len(s.Executions) != 2 || len(s.Current) != 1 || len(s.Visibility) != 2 || len(s.Nodes[next]) != 0 {
		return fmt.Errorf("reset row counts")
	}
	c := s.Current[0]
	if c.ID != next || c.Workflow != "reset-signals" || c.State != int32(server.WORKFLOW_EXECUTION_STATE_COMPLETED) || c.Status != int32(l.Runs[next].Status) {
		return fmt.Errorf("reset current")
	}
	branches := map[string]*persistence.HistoryBranch{}
	for _, x := range s.Executions {
		r, ok := l.Runs[x.ID]
		var info persistence.WorkflowExecutionInfo
		var state persistence.WorkflowExecutionState
		if !ok || branches[x.ID] != nil || x.Workflow != r.Workflow || x.Shard != c.Shard || x.Next != int64(len(r.Events)+1) ||
			proto.Unmarshal(x.Data, &info) != nil || proto.Unmarshal(x.State, &state) != nil ||
			state.RunId != x.ID || state.Status != r.Status || state.State != server.WORKFLOW_EXECUTION_STATE_COMPLETED ||
			info.NamespaceId != s.Namespace || info.WorkflowId != r.Workflow || info.WorkflowTypeName != r.Kind || info.CloseTime == nil {
			return fmt.Errorf("reset execution %s", x.ID)
		}
		if x.ID == old && info.ResetRunId != next {
			return fmt.Errorf("base reset ID %q", info.ResetRunId)
		}
		if x.ID == next && (info.BaseExecutionInfo.GetRunId() != old || info.BaseExecutionInfo.GetLowestCommonAncestorEventId() != point-1) {
			return fmt.Errorf("reset ancestry")
		}
		vh := info.VersionHistories
		var b persistence.HistoryBranch
		if len(vh.GetHistories()) != 1 || vh.CurrentVersionHistoryIndex != 0 ||
			proto.Unmarshal(vh.Histories[0].BranchToken, &b) != nil || b.TreeId != old || uuid.Validate(b.BranchId) != nil {
			return fmt.Errorf("reset tree %s", x.ID)
		}
		branches[x.ID] = &b
	}
	base, fork := branches[old], branches[next]
	if len(base.Ancestors) != 0 || fork.BranchId == base.BranchId || len(fork.Ancestors) != 1 ||
		fork.Ancestors[0].BranchId != base.BranchId || fork.Ancestors[0].BeginNodeId != 1 || fork.Ancestors[0].EndNodeId != point {
		return fmt.Errorf("reset branch %s -> %s at %d: %v", base.BranchId, fork.BranchId, point, fork.Ancestors)
	}
	positions := map[string]int64{old: 1, next: point}
	for _, b := range s.Nodes[old] {
		id := old
		if b.Branch == fork.BranchId {
			id = next
		}
		var batch history.History
		if b.Shard != c.Shard || b.Branch != branches[id].BranchId || b.First != positions[id] ||
			proto.Unmarshal(b.Data, &batch) != nil || len(batch.Events) == 0 {
			return fmt.Errorf("reset node %s/%d", b.Branch, b.First)
		}
		for _, e := range batch.Events {
			n := positions[id]
			if e.EventId != n || n > int64(len(l.Runs[id].Events)) || !proto.Equal(e, l.Runs[id].Events[n-1]) ||
				(n < point && !proto.Equal(e, l.Runs[next].Events[n-1])) {
				return fmt.Errorf("reset event %s/%d", id, n)
			}
			positions[id]++
		}
	}
	seen := map[string]bool{}
	for _, v := range s.Visibility {
		r, ok := l.Runs[v.ID]
		if !ok || seen[v.ID] || v.Workflow != r.Workflow || v.Kind != r.Kind || v.Queue != "sdk-canary" ||
			!v.Closed || v.Status != int32(r.Status) || v.Length != int64(len(r.Events)) || positions[v.ID] != v.Length+1 {
			return fmt.Errorf("reset visibility or history length %s", v.ID)
		}
		seen[v.ID] = true
	}
	return nil
}
