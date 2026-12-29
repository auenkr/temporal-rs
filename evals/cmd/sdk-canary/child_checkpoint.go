package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"

	enum "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	api "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/proto"
)

func childCheckpoint(ctx context.Context, c client.Client, ns, dir, rid string) error {
	parent := "cancel-parent"
	dir = filepath.Join(dir, "live")
	// Publish the parent ready file last. It releases the launcher to read SQL.
	names := []string{"cancel-control", "cancel-context", "cancel-external", "cancel-activity", parent}
	if os.Getenv("CANARY_POLICY_HISTORY") == "true" {
		parent = "policy-parent"
		names = nil
		for _, opt := range policyTargets(os.Getenv("CANARY_POLICY_CHILDREN") == "11") {
			names = append(names, opt.WorkflowID)
		}
		names = append(names, parent)
	}
	var first map[string]string
	prefix := map[string]*history.History{}
	for _, phase := range []string{"before", "after"} {
		if phase == "after" {
			if err := poll(ctx, func() error {
				_, err := os.Stat(filepath.Join(dir, parent+".resume"))
				return err
			}); err != nil {
				return err
			}
		}
		var runs map[string]string
		if err := poll(ctx, func() error {
			v, err := c.QueryWorkflow(ctx, parent, rid, "ready-runs")
			if err != nil {
				return err
			}
			var ready map[string]string
			if err := v.Get(&ready); err != nil || len(ready) != len(names)-1 {
				return fmt.Errorf("waiting for %d child signals: %v %v", len(names)-1, ready, err)
			}
			desc, err := c.DescribeWorkflowExecution(ctx, parent, rid)
			if err != nil {
				return err
			}
			pending := map[string]string{}
			for _, child := range desc.PendingChildren {
				pending[child.WorkflowId] = child.RunId
			}
			if len(desc.PendingChildren) != len(names)-1 || !reflect.DeepEqual(pending, ready) {
				return fmt.Errorf("pending children %v ready %v", pending, ready)
			}
			ready[parent] = rid
			page, err := c.ListWorkflow(ctx, &api.ListWorkflowExecutionsRequest{Namespace: ns})
			if err != nil {
				return err
			}
			listed := map[string]string{}
			for _, v := range page.Executions {
				if v.Status != enum.WORKFLOW_EXECUTION_STATUS_RUNNING {
					return fmt.Errorf("closed before cancellation %v", v)
				}
				listed[v.Execution.WorkflowId] = v.Execution.RunId
			}
			if len(page.Executions) != len(names) || len(page.NextPageToken) != 0 || !reflect.DeepEqual(listed, ready) {
				return fmt.Errorf("waiting for open family %v", listed)
			}
			runs = ready
			return nil
		}); err != nil {
			return err
		}
		if first != nil && !reflect.DeepEqual(first, runs) {
			return fmt.Errorf("child identities changed")
		}
		first = runs
		if err := write(dir, phase+"-family.json", runs); err != nil {
			return err
		}
		for _, name := range names {
			path := filepath.Join(dir, name+"-"+phase+"-open")
			if err := os.Mkdir(path, 0700); err != nil {
				return err
			}
			if err := poll(ctx, func() error {
				h, err := collect(ctx, c, path, name, runs[name])
				if err != nil {
					return err
				}
				acks := 0
				for _, e := range h.Events {
					switch e.EventType {
					case enum.EVENT_TYPE_EXTERNAL_WORKFLOW_EXECUTION_SIGNALED:
						acks++
					case enum.EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED, enum.EVENT_TYPE_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_INITIATED:
						return fmt.Errorf("premature cancellation %s", name)
					}
				}
				if h.Events[len(h.Events)-1].EventType != enum.EVENT_TYPE_WORKFLOW_TASK_COMPLETED || (name != parent && acks != 1) {
					return fmt.Errorf("waiting for settled readiness %s", name)
				}
				if prefix[name] != nil && !proto.Equal(prefix[name], h) {
					return fmt.Errorf("history changed %s", name)
				}
				prefix[name] = h
				return nil
			}); err != nil {
				return err
			}
			fmt.Printf("checkpoint %s %s run=%s events=%d\n", phase, name, runs[name], len(prefix[name].Events))
			if phase == "before" {
				if err := write(dir, name+".pending", []string{name, runs[name]}); err != nil {
					return err
				}
				if err := os.Rename(filepath.Join(dir, name+".pending"), filepath.Join(dir, name+".ready")); err != nil {
					return err
				}
			}
		}
	}
	return c.SignalWorkflow(ctx, parent, rid, "resume", rid)
}
