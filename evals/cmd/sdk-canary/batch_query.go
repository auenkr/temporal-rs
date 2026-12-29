package main

import (
	"context"
	"fmt"
	"maps"

	enum "go.temporal.io/api/enums/v1"
	api "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
)

// A cancellation is submitted only after both independent listings agree
// with the IDs returned by ExecuteWorkflow. Never accept a count alone.
func preflightBatch(ctx context.Context, c client.Client, ns, dir, query string, runs []client.WorkflowRun) error {
	if len(runs) != 5 || query == "" {
		return fmt.Errorf("missing scoped batch plan")
	}
	proof := map[string]any{"namespace": ns, "query": query}
	for _, scan := range []struct {
		key, filter string
		count       int
	}{{"all", "", 5}, {"selected", query, 3}} {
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
