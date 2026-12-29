package main

import (
	"context"
	"fmt"
	"maps"
	"time"

	enum "go.temporal.io/api/enums/v1"
	api "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
)

// A cancellation is submitted only after both independent listings agree
// with the IDs returned by ExecuteWorkflow. Never accept a count alone.
func preflightBatch(ctx context.Context, c client.Client, ns, dir, query string, runs []client.WorkflowRun, count int) error {
	if (count != 3 && count != 11) || len(runs) != count+2 || query == "" {
		return fmt.Errorf("missing scoped batch plan")
	}
	proof := map[string]any{"namespace": ns, "query": query}
	for _, scan := range []struct {
		key, filter string
		count       int
	}{{"all", "", count + 2}, {"selected", query, count}} {
		expected := map[string]string{}
		for _, r := range runs[:scan.count] {
			expected[r.GetID()] = r.GetRunID()
		}
		if len(expected) != scan.count {
			return fmt.Errorf("duplicate workflow ID")
		}
		err := poll(ctx, func() error {
			request := &api.ListWorkflowExecutionsRequest{Namespace: ns, Query: scan.filter, PageSize: 2}
			var pages []map[string]string
			seen := map[string]string{}
			tokens := map[string]bool{}
			for {
				page, err := c.ListWorkflow(ctx, request)
				if err != nil {
					return err
				}
				if len(page.Executions) == 0 || len(page.Executions) > 2 || len(pages) >= scan.count {
					return fmt.Errorf("unexpected %s page size %d", scan.key, len(page.Executions))
				}
				rows := map[string]string{}
				for _, row := range page.Executions {
					id, run := row.GetExecution().GetWorkflowId(), row.GetExecution().GetRunId()
					if run == "" || expected[id] != run || seen[id] != "" || row.Status != enum.WORKFLOW_EXECUTION_STATUS_RUNNING ||
						row.GetType().GetName() != "BatchTarget" || row.CloseTime != nil {
						return fmt.Errorf("unexpected %s row %s/%s", scan.key, id, run)
					}
					seen[id], rows[id] = run, run
				}
				pages = append(pages, rows)
				if len(page.NextPageToken) == 0 {
					break
				}
				if tokens[string(page.NextPageToken)] {
					return fmt.Errorf("repeated visibility cursor")
				}
				tokens[string(page.NextPageToken)] = true
				request.NextPageToken = page.NextPageToken
			}
			if !maps.Equal(expected, seen) {
				return fmt.Errorf("incomplete %s set", scan.key)
			}
			proof[scan.key] = pages
			fmt.Printf("preflight %s rows=%d pages=%d pageSize=2\n", scan.key, len(seen), len(pages))
			return nil
		})
		if err != nil {
			return err
		}
	}
	return write(dir, "preflight.json", proof)
}

// Record when the public response was received. The Frontend and this
// client share the same Actions host clock. Never block a Worker page.
func observeCanceled(ctx context.Context, c client.Client, ns, dir, query string, count int) error {
	filter := "(" + query + ") AND ExecutionStatus = 'Canceled'"
	var samples [][2]int64
	err := poll(ctx, func() error {
		resp, err := c.CountWorkflow(ctx, &api.CountWorkflowExecutionsRequest{Namespace: ns, Query: filter})
		if err != nil {
			return err
		}
		samples = append(samples, [2]int64{time.Now().UnixNano(), resp.Count})
		if resp.Count != int64(count) {
			return fmt.Errorf("visible cancellations %d, want %d", resp.Count, count)
		}
		return nil
	})
	if saveErr := write(dir, "canceled-counts.json", map[string]any{"filter": filter, "samples": samples}); saveErr != nil {
		return saveErr
	}
	return err
}
