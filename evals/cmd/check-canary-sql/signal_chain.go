package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	enum "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	"google.golang.org/protobuf/proto"
)

func checkSignalChain(dir string) error {
	var peers map[string]struct{ Namespace string }
	if err := read(dir, "before.json", &peers); err != nil {
		return err
	}
	var ids []string
	if err := read(dir, "chain.json", &ids); err != nil || len(ids) != 2 || ids[0] == ids[1] {
		return fmt.Errorf("invalid signal ledger %v: %v", ids, err)
	}
	l := &ledger{peers["frontend"].Namespace, make(map[string]run)}
	for i, rid := range ids {
		if err := uuid.Validate(rid); err != nil {
			return err
		}
		var h history.History
		if err := read(dir, rid+".json", &h); err != nil {
			return err
		}
		if len(h.Events) < 2 || h.Events[len(h.Events)-1].GetWorkflowExecutionCompletedEventAttributes() == nil {
			return fmt.Errorf("unclosed signal run %s", rid)
		}
		if i == 1 && h.Events[0].GetWorkflowExecutionStartedEventAttributes().GetParentWorkflowExecution().GetRunId() != ids[0] {
			return fmt.Errorf("incorrect parent")
		}
		l.Runs[rid] = run{[]string{"signal-parent", "signal-child"}[i], []string{"SignalParent", "SignalChild"}[i], enum.WORKFLOW_EXECUTION_STATUS_COMPLETED, h.Events}
		if os.Getenv("CANARY_SIGNAL_HISTORY") == "true" && i == 0 {
			r := l.Runs[rid]
			r.Kind = "SignalHandoffParent"
			l.Runs[rid] = r
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	s, err := collect(ctx, l)
	if err != nil {
		return err
	}
	validate := func() error { return validateClosed(l, s, 2, func(run) string { return "sdk-signals" }, false) }
	if err := validate(); err != nil {
		return err
	}
	if os.Getenv("CANARY_SIGNAL_HISTORY") == "true" {
		for rid, r := range l.Runs {
			var p openProof
			if err := read(dir, "live/"+r.Workflow+"-after-sql.json", &p); err != nil {
				return err
			}
			n := s.Nodes[rid][0]
			if p.Run != rid || p.Namespace != s.Namespace || p.Branch != n.Branch || p.Shard != n.Shard || p.Next > int64(len(r.Events)) {
				return fmt.Errorf("changed signal chain identity %s", rid)
			}
			var prefix history.History
			if err := read(dir, "live/"+r.Workflow+"-before-open/"+rid+".json", &prefix); err != nil {
				return err
			}
			if int64(len(prefix.Events))+1 != p.Next || !proto.Equal(&prefix, &history.History{Events: r.Events[:p.Next-1]}) {
				return fmt.Errorf("changed signal prefix %s", rid)
			}
		}
	}
	controls := 0
	for _, r := range l.Runs {
		for _, e := range r.Events {
			if a := e.GetWorkflowExecutionSignaledEventAttributes(); a != nil {
				old := a.SignalName
				a.SignalName = "wrong"
				if validate() == nil {
					return fmt.Errorf("accepted wrong signal %s", old)
				}
				a.SignalName = old
				controls++
			}
		}
	}
	if controls != 5 {
		return fmt.Errorf("signal controls=%d", controls)
	}
	fmt.Println("signal SQL verified two histories, current and visibility rows, five rejection controls")
	return validate()
}
