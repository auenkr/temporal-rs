package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	enum "go.temporal.io/api/enums/v1"
	api "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/encoding/protojson"
)

func inFlight(id string) bool {
	return os.Getenv("CANARY_ACTIVITY_CRASH") == "true" && (id == "canary-01" || id == "canary-02")
}

// The SDK process and application worker remain alive while the launcher
// replaces one server. Observe the same open run from both sides.
func handoff(ctx context.Context, c client.Client, dir, id, run, aid string) error {
	dir = filepath.Join(dir, "live")
	for _, phase := range []string{"before", "after"} {
		if phase == "after" {
			if err := poll(ctx, func() error {
				_, err := os.Stat(filepath.Join(dir, id+".resume"))
				return err
			}); err != nil {
				return err
			}
		}
		path := filepath.Join(dir, id+"-"+phase+"-open")
		if err := os.Mkdir(path, 0700); err != nil {
			return err
		}
		err := poll(ctx, func() error {
			page, err := c.ListWorkflow(ctx, &api.ListWorkflowExecutionsRequest{Namespace: os.Args[1], Query: "WorkflowId = '" + id + "'"})
			if err != nil {
				return err
			}
			if len(page.NextPageToken) != 0 || len(page.Executions) != 1 || page.Executions[0].Execution.GetRunId() != run || page.Executions[0].Status != enum.WORKFLOW_EXECUTION_STATUS_RUNNING {
				return fmt.Errorf("expected open %s/%s", id, run)
			}
			data, err := protojson.Marshal(page)
			if err != nil {
				return err
			}
			return os.WriteFile(filepath.Join(path, "visibility.json"), data, 0600)
		})
		if err != nil {
			return err
		}
		h, err := collect(ctx, c, path, id, run)
		if err != nil {
			return err
		}
		if os.Getenv("CANARY_LOCAL_HISTORY") == "true" {
			// The first worker exited. No query handler can run until replacement.
			if h.Events[len(h.Events)-1].GetMarkerRecordedEventAttributes().GetMarkerName() != "LocalActivity" {
				return fmt.Errorf("%s missing durable decision", phase)
			}
		} else if err := poll(ctx, func() error {
			answer, err := c.QueryWorkflow(ctx, id, run, "state")
			if err != nil {
				return err
			}
			var value string
			if err := answer.Get(&value); err != nil {
				return err
			}
			if value != "waiting/"+id {
				return fmt.Errorf("wrong query result %q", value)
			}
			return write(path, "query.json", []string{id, run, value})
		}); err != nil {
			return err
		}
		if aid != "" {
			desc, err := c.DescribeWorkflowExecution(ctx, id, run)
			if err != nil {
				return err
			}
			raw, err := protojson.Marshal(desc)
			if err != nil {
				return err
			}
			if err := os.WriteFile(filepath.Join(path, "describe.json"), raw, 0600); err != nil {
				return err
			}
			p := desc.PendingActivities
			if len(p) != 1 || p[0].ActivityId != aid || p[0].Attempt != 2 || p[0].State != enum.PENDING_ACTIVITY_STATE_STARTED {
				return fmt.Errorf("%s pending activity mismatch: %v", phase, p)
			}
		}
		if phase == "before" {
			if err := write(dir, id+".pending", []string{id, run}); err != nil {
				return err
			}
			if err := os.Rename(filepath.Join(dir, id+".pending"), filepath.Join(dir, id+".ready")); err != nil {
				return err
			}
		}
	}
	return nil
}
