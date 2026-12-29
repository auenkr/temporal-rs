package main

import (
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"time"

	enum "go.temporal.io/api/enums/v1"
	api "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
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
				// Keep the SDK scans from consuming the Worker's visibility burst.
				if os.Getenv("CANARY_BATCH_ALIGNED") == "true" {
					select {
					case <-ctx.Done():
						return ctx.Err()
					case <-time.After(500 * time.Millisecond):
					}
				}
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
	if os.Getenv("CANARY_BATCH_ALIGNED") == "true" {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
	return write(dir, "preflight.json", proof)
}

// Record when the public response was received. The Frontend and this
// client share the same Actions host clock. Never block a Worker page.
func observeCanceled(ctx context.Context, c client.Client, ns, dir, query string, count int, runs []client.WorkflowRun) error {
	filter := "(" + query + ") AND ExecutionStatus = 'Canceled'"
	var samples [][2]int64
	explicit := os.Getenv("CANARY_BATCH_EXPLICIT_SWAP") == "true"
	membership := os.Getenv("CANARY_BATCH_MEMBERSHIP") == "true"
	pending := os.Getenv("CANARY_BATCH_SWAP") == "true"
	err := poll(ctx, func() error {
		resp, err := c.CountWorkflow(ctx, &api.CountWorkflowExecutionsRequest{Namespace: ns, Query: filter})
		if err != nil {
			return err
		}
		samples = append(samples, [2]int64{time.Now().UnixNano(), resp.Count})
		if pending {
			point, err := readCheckpoint(ctx, c, ns, count)
			if err != nil {
				return err
			}
			if resp.Count < 1 || resp.Count >= int64(count) {
				return fmt.Errorf("no partial cancellations at heartbeat")
			}
			if explicit || membership {
				if _, err := os.Stat(filepath.Join(dir, "held-4")); err != nil || resp.Count != 3 {
					return fmt.Errorf("waiting for three visible and fourth held")
				}
			}
			point.Visible = resp.Count
			if err := write(dir, "partial.json", point); err != nil {
				return err
			}
			if err := poll(ctx, func() error {
				_, err := os.Stat(filepath.Join(dir, "reaped.json"))
				return err
			}); err != nil {
				return err
			}
			stopped, err := readCheckpoint(ctx, c, ns, count)
			if err != nil {
				return err
			}
			if stopped.Run != point.Run || stopped.Owner != point.Owner || stopped.CurrentPage < point.CurrentPage {
				return fmt.Errorf("checkpoint regressed")
			}
			visible, err := c.CountWorkflow(ctx, &api.CountWorkflowExecutionsRequest{Namespace: ns, Query: filter})
			if err != nil {
				return err
			}
			stopped.Visible = visible.Count
			stopped.At = time.Now().UnixNano()
			fmt.Printf("stopped owner=%s attempt=%d page=%d success=%d visible=%d total=%d token=%x\n", stopped.Owner, stopped.Attempt, stopped.CurrentPage, stopped.SuccessCount, stopped.Visible, stopped.TotalEstimate, stopped.PageToken)
			if stopped.Visible < 1 || stopped.Visible >= int64(count) {
				return fmt.Errorf("batch no longer partial")
			}
			if os.Getenv("CANARY_BATCH_ALIGNED") == "true" {
				saved, observed := 2, 2
				if membership {
					observed = 3
				}
				if explicit {
					saved, observed = 0, 3
				}
				if point.SuccessCount != saved || point.Visible != int64(observed) || stopped.SuccessCount != saved || stopped.Visible != int64(observed) {
					return fmt.Errorf("expected %d/%d checkpoint", saved, observed)
				}
				if err := stoppedLedger(ctx, c, dir, runs, observed); err != nil {
					return err
				}
			}
			if err := membershipSnapshot(ctx, c, ns, dir, query, "stopped"); err != nil {
				return err
			}
			if err := write(dir, "stopped.json", stopped); err != nil {
				return err
			}
			pending = false
		}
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

type batchCheckpoint struct {
	PageToken     []byte
	CurrentPage   int
	SuccessCount  int
	ErrorCount    int
	TotalEstimate int
	Attempt       int32
	Owner         string
	Run           string
	Visible       int64
	At            int64
}

func readCheckpoint(ctx context.Context, c client.Client, ns string, count int) (batchCheckpoint, error) {
	var p batchCheckpoint
	desc, err := c.DescribeWorkflowExecution(ctx, ns+"-cancel-job", "")
	if err != nil {
		return p, err
	}
	if len(desc.PendingActivities) != 1 || desc.GetWorkflowExecutionInfo().GetStatus() != enum.WORKFLOW_EXECUTION_STATUS_RUNNING {
		return p, fmt.Errorf("expected one pending batch activity")
	}
	a := desc.PendingActivities[0]
	if a.HeartbeatDetails == nil || a.LastHeartbeatTime == nil {
		return p, fmt.Errorf("waiting for batch heartbeat")
	}
	if err := converter.GetDefaultDataConverter().FromPayloads(a.HeartbeatDetails, &p); err != nil {
		return p, err
	}
	p.Attempt, p.Owner, p.Run = a.Attempt, a.LastWorkerIdentity, desc.GetWorkflowExecutionInfo().GetExecution().GetRunId()
	validPage := p.CurrentPage >= 1 && len(p.PageToken) > 0
	if os.Getenv("CANARY_BATCH_EXPLICIT_SWAP") == "true" {
		validPage = p.CurrentPage == 0 && len(p.PageToken) == 0
	}
	if p.Attempt != 1 || p.Owner == "" || p.Run == "" || !validPage ||
		p.SuccessCount != 2*p.CurrentPage || p.SuccessCount >= count || p.ErrorCount != 0 || p.TotalEstimate != count {
		return p, fmt.Errorf("invalid partial progress %+v", p)
	}
	return p, nil
}

func stoppedLedger(ctx context.Context, c client.Client, dir string, runs []client.WorkflowRun, observed int) error {
	if err := poll(ctx, func() error {
		held, err := filepath.Glob(filepath.Join(dir, "held-*"))
		if err != nil || len(held) == 0 {
			return fmt.Errorf("missing held requests")
		}
		for i := range held {
			key, err := os.ReadFile(filepath.Join(dir, fmt.Sprintf("held-%d", i+observed+1)))
			if err != nil || len(key) == 0 {
				return fmt.Errorf("missing held request %d", i+observed+1)
			}
			abort, err := os.ReadFile(filepath.Join(dir, fmt.Sprintf("aborted-%d", i+observed+1)))
			if err != nil || string(abort) != string(key) {
				return fmt.Errorf("old request %s did not abort", key)
			}
		}
		return nil
	}); err != nil {
		return err
	}
	out := filepath.Join(dir, "outage")
	if err := os.Mkdir(out, 0700); err != nil {
		return err
	}
	var requested []string
	distinct := map[string]bool{}
	for i, r := range runs {
		h, err := collect(ctx, c, out, r.GetID(), r.GetRunID())
		if err != nil {
			return err
		}
		for _, e := range h.Events {
			if e.GetWorkflowExecutionCancelRequestedEventAttributes() != nil {
				if i >= 11 {
					return fmt.Errorf("control requested during outage")
				}
				distinct[r.GetRunID()] = true
				requested = append(requested, r.GetID()+"/"+r.GetRunID())
			}
		}
	}
	if len(requested) != observed || len(distinct) != observed {
		return fmt.Errorf("unexpected stopped ledger %v", requested)
	}
	fmt.Printf("outage checked=%d requested=%v\n", len(runs), requested)
	return write(dir, "requested.json", requested)
}

func membershipSnapshot(ctx context.Context, c client.Client, ns, dir, query, stage string) error {
	if os.Getenv("CANARY_BATCH_MEMBERSHIP") != "true" {
		return nil
	}
	for _, filter := range []struct{ name, query string }{
		{"base", query},
		{"adjusted", "(" + query + ") AND (ExecutionStatus='Running' OR ExecutionStatus='Paused')"},
	} {
		entries := map[string]string{}
		req := &api.ListWorkflowExecutionsRequest{Namespace: ns, Query: filter.query, PageSize: 2}
		for page := 0; ; page++ {
			if page >= 7 {
				return fmt.Errorf("too many membership pages")
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(350 * time.Millisecond):
			}
			resp, err := c.ListWorkflow(ctx, req)
			if err != nil {
				return err
			}
			for _, row := range resp.Executions {
				pair := row.Execution.WorkflowId + "/" + row.Execution.RunId
				if entries[pair] != "" {
					return fmt.Errorf("duplicate membership %s", pair)
				}
				entries[pair] = row.Status.String()
			}
			if len(resp.NextPageToken) == 0 {
				break
			}
			req.NextPageToken = resp.NextPageToken
		}
		fmt.Printf("membership %s %s rows=%d\n", stage, filter.name, len(entries))
		if err := write(dir, stage+"-"+filter.name+".json", map[string]any{"query": filter.query, "entries": entries}); err != nil {
			return err
		}
	}
	return nil
}
