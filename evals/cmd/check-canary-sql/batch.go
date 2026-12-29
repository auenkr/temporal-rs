package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	enum "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
)

func checkBatch(dir string) error {
	arm := filepath.Base(dir)
	if (arm != "gggg" && arm != "gggr") || os.Getenv("DBNAME") != "canary_"+arm {
		return fmt.Errorf("wrong batch database")
	}
	var peers map[string]struct{ Namespace string }
	if err := read(dir, "before.json", &peers); err != nil {
		return err
	}
	l := &ledger{Namespace: peers["worker"].Namespace, Runs: make(map[string]run)}
	if !strings.HasPrefix(l.Namespace, "evals-canary-") || uuid.Validate(strings.TrimPrefix(l.Namespace, "evals-canary-")) != nil {
		return fmt.Errorf("invalid batch namespace")
	}
	var ids map[string]string
	if err := read(dir, "runs.json", &ids); err != nil {
		return err
	}
	if len(ids) != 5 {
		return fmt.Errorf("wrong batch ledger size")
	}
	for _, name := range []string{"target-1", "target-2", "target-3", "control", "cancel-job"} {
		id := ids[name]
		if uuid.Validate(id) != nil || l.Runs[id].Workflow != "" {
			return fmt.Errorf("invalid batch run %s", name)
		}
		var h history.History
		if err := read(dir, id+".json", &h); err != nil {
			return err
		}
		r := run{Workflow: name, Events: h.Events, Kind: "BatchTarget", Status: enum.WORKFLOW_EXECUTION_STATUS_CANCELED}
		if name == "cancel-job" {
			r.Kind = "temporal-sys-batch-workflow-protobuf"
		}
		if name == "cancel-job" || name == "control" {
			r.Status = enum.WORKFLOW_EXECUTION_STATUS_COMPLETED
		}
		l.Runs[id] = r
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s, err := collect(ctx, l)
	if err != nil {
		return err
	}
	queue := func(r run) string {
		if r.Workflow == "cancel-job" {
			return "temporal-sys-per-ns-tq"
		}
		return "sdk-canary"
	}
	if err := validateClosed(l, s, 5, queue, true); err != nil {
		return err
	}
	fmt.Printf("%s SQL verified executions=5 current=5 histories=5 visibility=5 canceled=3 completed=2\n", arm)
	return nil
}
