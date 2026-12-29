package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	enum "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	"google.golang.org/protobuf/proto"
)

func checkChildCancel(dir string) error {
	var peers map[string]struct{ Namespace string }
	if err := read(dir, "before.json", &peers); err != nil {
		return err
	}
	var ids map[string]string
	if err := read(dir, "children.json", &ids); err != nil {
		return fmt.Errorf("invalid child ledger %v: %v", ids, err)
	}
	l := &ledger{peers["frontend"].Namespace, make(map[string]run)}
	names := []string{"cancel-parent", "cancel-control", "cancel-context", "cancel-external", "cancel-activity"}
	queue := "sdk-cancel"
	policies := os.Getenv("CANARY_POLICY_HISTORY") == "true"
	if policies {
		names = policyNames()
		queue = "sdk-policy"
	}
	if len(ids) != len(names) {
		return fmt.Errorf("wrong family size %d", len(ids))
	}
	for _, id := range names {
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
			if os.Getenv("CANARY_CHILD_HISTORY") == "true" {
				r.Kind = "CancelHandoffParent"
			}
		}
		if id == "policy-parent" {
			r.Kind = "ClosePolicyParent"
			if len(names) == 12 {
				r.Kind = "CloseProcessorParent"
			}
		}
		if id == "policy-default" || id == "policy-terminate" {
			r.Status = enum.WORKFLOW_EXECUTION_STATUS_TERMINATED
		}
		if id == "cancel-parent" || id == "cancel-control" || id == "policy-parent" || strings.HasPrefix(id, "policy-abandon") {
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
	validate := func() error { return validateClosed(l, s, len(names), func(run) string { return queue }, true) }
	if err := validate(); err != nil {
		return err
	}
	if policies || os.Getenv("CANARY_CHILD_HISTORY") == "true" {
		for rid, r := range l.Runs {
			var p openProof
			if err := read(dir, "live/"+r.Workflow+"-after-sql.json", &p); err != nil {
				return err
			}
			n := s.Nodes[rid][0]
			if p.Run != rid || p.Namespace != s.Namespace || p.Branch != n.Branch || p.Shard != n.Shard || p.Next > int64(len(r.Events)) {
				return fmt.Errorf("changed child identity %s", rid)
			}
			var prefix history.History
			if err := read(dir, "live/"+r.Workflow+"-before-open/"+rid+".json", &prefix); err != nil {
				return err
			}
			if int64(len(prefix.Events))+1 != p.Next || !proto.Equal(&prefix, &history.History{Events: r.Events[:p.Next-1]}) {
				return fmt.Errorf("changed child prefix %s", rid)
			}
		}
	}
	for i := range s.Current {
		old := s.Current[i].Status
		s.Current[i].Status = int32(enum.WORKFLOW_EXECUTION_STATUS_RUNNING)
		if validate() == nil {
			return fmt.Errorf("accepted running pointer for %s", s.Current[i].Workflow)
		}
		s.Current[i].Status = old
	}
	if policies && len(names) == 12 {
		if err := verifyProcessor(ctx, dir, ids, l.Namespace, s.Namespace); err != nil {
			return err
		}
		fmt.Println("child SQL verified 12 executions, histories, current and visibility rows, 12 rejected stale pointers")
	} else {
		fmt.Println("child SQL verified five executions, histories, current and visibility rows, five rejected stale pointers")
	}
	return validate()
}
