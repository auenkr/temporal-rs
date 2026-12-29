package main

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	enum "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
)

func checkChildCancel(dir string) error {
	var peers map[string]struct{ Namespace string }
	if err := read(dir, "before.json", &peers); err != nil {
		return err
	}
	var ids map[string]string
	if err := read(dir, "children.json", &ids); err != nil || len(ids) != 5 {
		return fmt.Errorf("invalid child ledger %v: %v", ids, err)
	}
	l := &ledger{peers["frontend"].Namespace, make(map[string]run)}
	for _, id := range []string{"cancel-parent", "cancel-control", "cancel-context", "cancel-external", "cancel-activity"} {
		rid := ids[id]
		if uuid.Validate(rid) != nil || l.Runs[rid].Workflow != "" {
			return fmt.Errorf("invalid child run %s", id)
		}
		var h history.History
		if err := read(dir, rid+".json", &h); err != nil {
			return err
		}
		r := run{id, "CancelTarget", enum.WORKFLOW_EXECUTION_STATUS_CANCELED, h.Events}
		if id == "cancel-parent" {
			r.Kind = "CancelParent"
		}
		if id == "cancel-parent" || id == "cancel-control" {
			r.Status = enum.WORKFLOW_EXECUTION_STATUS_COMPLETED
		}
		l.Runs[rid] = r
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	s, err := collect(ctx, l)
	if err != nil {
		return err
	}
	validate := func() error { return validateClosed(l, s, 5, func(run) string { return "sdk-cancel" }, true) }
	if err := validate(); err != nil {
		return err
	}
	for i := range s.Current {
		old := s.Current[i].Status
		s.Current[i].Status = int32(enum.WORKFLOW_EXECUTION_STATUS_RUNNING)
		if validate() == nil {
			return fmt.Errorf("accepted running pointer for %s", s.Current[i].Workflow)
		}
		s.Current[i].Status = old
	}
	fmt.Println("child SQL verified five executions, histories, current and visibility rows, five rejected stale pointers")
	return validate()
}
