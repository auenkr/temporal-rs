package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	enum "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	api "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/proto"
)

// The activity has signaled the parent but cannot return until this finishes.
// Both workflows have completed a task and are waiting on different futures.
func signalCheckpoint(ctx context.Context, c client.Client, ns, dir, parent string) error {
	dir = filepath.Join(dir, "live")
	ids := []string{"signal-child", "signal-parent"}
	runs := []string{"", parent}
	want := []string{"waiting-for-parent", "child-started"}
	first := make([]*history.History, 2)
	for _, phase := range []string{"before", "after"} {
		if phase == "after" {
			if err := poll(ctx, func() error {
				_, err := os.Stat(filepath.Join(dir, "signal-parent.resume"))
				return err
			}); err != nil {
				return err
			}
		}
		for i, id := range ids {
			path := filepath.Join(dir, id+"-"+phase+"-open")
			if err := os.Mkdir(path, 0700); err != nil {
				return err
			}
			if err := poll(ctx, func() error {
				page, err := c.ListWorkflow(ctx, &api.ListWorkflowExecutionsRequest{Namespace: ns, Query: "WorkflowId = '" + id + "'"})
				if err != nil {
					return err
				}
				if len(page.Executions) != 1 || len(page.NextPageToken) != 0 || page.Executions[0].Status != enum.WORKFLOW_EXECUTION_STATUS_RUNNING {
					return fmt.Errorf("waiting for open %s", id)
				}
				ex := page.Executions[0].Execution
				if ex.GetWorkflowId() != id || ex.GetRunId() == "" || (runs[i] != "" && runs[i] != ex.RunId) {
					return fmt.Errorf("changed identity %s", id)
				}
				runs[i] = ex.RunId
				v, err := c.QueryWorkflow(ctx, id, runs[i], "phase")
				if err != nil {
					return err
				}
				var got string
				if err := v.Get(&got); err != nil || got != want[i] {
					return fmt.Errorf("phase %s got %s: %v", id, got, err)
				}
				h, err := collect(ctx, c, path, id, runs[i])
				if err != nil {
					return err
				}
				if h.Events[len(h.Events)-1].EventType != enum.EVENT_TYPE_WORKFLOW_TASK_COMPLETED {
					return fmt.Errorf("waiting for settled task %s", id)
				}
				if first[i] != nil && !proto.Equal(first[i], h) {
					return fmt.Errorf("changed open history %s", id)
				}
				first[i] = h
				return nil
			}); err != nil {
				return err
			}
			fmt.Printf("checkpoint %s %s run=%s state=%s events=%d\n", phase, id, runs[i], want[i], len(first[i].Events))
			if err := write(path, "query.json", []string{id, runs[i], want[i]}); err != nil {
				return err
			}
		}
		desc, err := c.DescribeWorkflowExecution(ctx, "signal-parent", parent)
		if err != nil {
			return err
		}
		if len(desc.PendingActivities) != 1 || desc.PendingActivities[0].State != enum.PENDING_ACTIVITY_STATE_STARTED ||
			desc.PendingActivities[0].Attempt != 1 || len(desc.PendingChildren) != 1 || desc.PendingChildren[0].RunId != runs[0] {
			return fmt.Errorf("invalid held activity or child %v", desc)
		}
		if phase == "before" {
			for i, id := range ids {
				if err := write(dir, id+".pending", []string{id, runs[i]}); err != nil {
					return err
				}
				if err := os.Rename(filepath.Join(dir, id+".pending"), filepath.Join(dir, id+".ready")); err != nil {
					return err
				}
			}
		}
	}
	return nil
}
