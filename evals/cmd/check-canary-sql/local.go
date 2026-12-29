package main

import (
	"context"
	"fmt"
	"time"

	enum "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
)

func checkLocal(dir string) error {
	var peers map[string]struct{ Namespace string }
	if err := read(dir, "before.json", &peers); err != nil {
		return err
	}
	var p openProof
	if err := read(dir, "live/local-42-after-sql.json", &p); err != nil {
		return err
	}
	var h history.History
	if err := read(dir, p.Run+".json", &h); err != nil {
		return err
	}
	if p.Workflow != "local-42" || p.Next < 2 || p.Next > int64(len(h.Events)) ||
		h.Events[p.Next-2].GetMarkerRecordedEventAttributes().GetMarkerName() != "LocalActivity" ||
		h.Events[len(h.Events)-1].GetWorkflowExecutionCompletedEventAttributes() == nil {
		return fmt.Errorf("missing local marker or close")
	}
	l := &ledger{peers["frontend"].Namespace, map[string]run{p.Run: {p.Workflow, "LocalDecision", enum.WORKFLOW_EXECUTION_STATUS_COMPLETED, h.Events}}}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	s, err := collect(ctx, l)
	if err != nil {
		return err
	}
	if err := validateClosed(l, s, 1, func(run) string { return "sdk-local" }, false); err != nil {
		return err
	}
	first := s.Nodes[p.Run][0]
	if s.Namespace != p.Namespace || first.Shard != p.Shard || first.Branch != p.Branch {
		return fmt.Errorf("local branch changed")
	}
	fmt.Printf("closed SQL run=%s events=%d marker=%d current=1 visibility=1\n", p.Run, len(h.Events), p.Next-1)
	return nil
}
