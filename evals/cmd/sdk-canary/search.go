package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	enum "go.temporal.io/api/enums/v1"
	operator "go.temporal.io/api/operatorservice/v1"
	api "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

func SearchProbe(ctx workflow.Context, label string, score int64) (string, error) {
	key := temporal.NewSearchAttributeKeyKeyword("ProbeLabel")
	number := temporal.NewSearchAttributeKeyInt64("ProbeScore")
	if err := workflow.UpsertTypedSearchAttributes(ctx, key.ValueSet(label), number.ValueSet(score)); err != nil {
		return "", err
	}
	var next string
	workflow.GetSignalChannel(ctx, "advance").Receive(ctx, &next)
	return next, workflow.UpsertTypedSearchAttributes(ctx, key.ValueSet(next), number.ValueSet(score+10))
}

func searchCanary(ctx context.Context, c client.Client, ns, dir string) error {
	fields := map[string]enum.IndexedValueType{"ProbeLabel": enum.INDEXED_VALUE_TYPE_KEYWORD, "ProbeScore": enum.INDEXED_VALUE_TYPE_INT}
	op := c.OperatorService()
	if _, err := op.AddSearchAttributes(ctx, &operator.AddSearchAttributesRequest{Namespace: ns, SearchAttributes: fields}); err != nil {
		return err
	}
	if err := poll(ctx, func() error {
		got, err := op.ListSearchAttributes(ctx, &operator.ListSearchAttributesRequest{Namespace: ns})
		if err != nil {
			return err
		}
		for name, kind := range fields {
			if got.CustomAttributes[name] != kind {
				return fmt.Errorf("missing mapping %s: %v", name, got.CustomAttributes)
			}
		}
		return nil
	}); err != nil {
		return err
	}
	w := worker.New(c, "sdk-canary", worker.Options{})
	w.RegisterWorkflow(SearchProbe)
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()
	runs := map[string]string{}
	labels := []string{"red", "blue"}
	pages := os.Getenv("CANARY_SEARCH_PAGES") == "true"
	if pages {
		labels = append(labels, "green")
	}
	for i, label := range labels {
		r, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: label, TaskQueue: "sdk-canary", WorkflowExecutionTimeout: 3 * time.Minute}, SearchProbe, label, int64(i+1))
		if err != nil {
			return err
		}
		runs[label] = r.GetRunID()
	}
	if err := write(dir, "search.json", map[string]any{"namespace": ns, "runs": runs, "fields": fields}); err != nil {
		return err
	}
	check := func(phase, prefix string, offset int64, status enum.WorkflowExecutionStatus) error {
		evidence := map[string]any{}
		for i, id := range labels {
			label, score := prefix+id, int64(i+1)+offset
			query := fmt.Sprintf("ProbeLabel = '%s' AND ProbeScore = %d", label, score)
			if err := poll(ctx, func() error {
				page, err := c.ListWorkflow(ctx, &api.ListWorkflowExecutionsRequest{Namespace: ns, Query: query, PageSize: 10})
				if err != nil {
					return err
				}
				count, err := c.CountWorkflow(ctx, &api.CountWorkflowExecutionsRequest{Namespace: ns, Query: query})
				if err != nil {
					return err
				}
				if len(page.Executions) != 1 || len(page.NextPageToken) != 0 || count.Count != 1 {
					return fmt.Errorf("%s list=%v count=%d", query, page, count.Count)
				}
				x := page.Executions[0]
				a := x.GetSearchAttributes().GetIndexedFields()
				var l string
				var n int64
				dc := converter.GetDefaultDataConverter()
				if x.GetExecution().GetWorkflowId() != id || x.GetExecution().GetRunId() != runs[id] || x.Status != status ||
					a["ProbeLabel"] == nil || a["ProbeScore"] == nil || dc.FromPayload(a["ProbeLabel"], &l) != nil || dc.FromPayload(a["ProbeScore"], &n) != nil || l != label || n != score {
					return fmt.Errorf("%s unexpected row %v", query, x)
				}
				evidence[query] = map[string]any{"id": id, "run": runs[id], "label": l, "score": n, "status": status.String(), "count": count.Count}
				return nil
			}); err != nil {
				return err
			}
		}
		negative := fmt.Sprintf("ProbeLabel = '%sred' AND ProbeScore = %d", prefix, offset+2)
		if offset != 0 {
			negative = "ProbeLabel IN ('red', 'blue') OR ProbeScore < 10"
		}
		page, err := c.ListWorkflow(ctx, &api.ListWorkflowExecutionsRequest{Namespace: ns, Query: negative, PageSize: 10})
		if err != nil {
			return err
		}
		count, err := c.CountWorkflow(ctx, &api.CountWorkflowExecutionsRequest{Namespace: ns, Query: negative})
		if err != nil || len(page.Executions) != 0 || len(page.NextPageToken) != 0 || count.GetCount() != 0 {
			return fmt.Errorf("negative %s: %v %v %v", negative, page, count, err)
		}
		evidence[negative] = count.Count
		return write(dir, phase+".json", evidence)
	}
	openErr := check("open", "", 0, enum.WORKFLOW_EXECUTION_STATUS_RUNNING)
	change := os.Getenv("CANARY_SEARCH_CHANGE") != ""
	if os.Getenv("CANARY_SEARCH_SWAP") == "true" {
		if openErr != nil {
			return openErr
		}
		live := filepath.Join(dir, "live")
		for _, stage := range []string{"before", "after"} {
			if stage == "after" {
				if err := poll(ctx, func() error {
					_, err := os.Stat(filepath.Join(live, "canary-01.resume"))
					return err
				}); err != nil {
					return err
				}
				if err := check("resumed", "", 0, enum.WORKFLOW_EXECUTION_STATUS_RUNNING); err != nil {
					return err
				}
			}
			if pages && !(change && stage == "after") {
				if err := searchPages(ctx, c, ns, dir, stage); err != nil {
					return fmt.Errorf("%s pagination: %w", stage, err)
				}
			}
			desc, err := c.WorkflowService().DescribeNamespace(ctx, &api.DescribeNamespaceRequest{Namespace: ns})
			if err != nil {
				return err
			}
			if err := write(dir, stage+"-aliases.json", desc.GetConfig().GetCustomSearchAttributeAliases()); err != nil {
				return err
			}
			path := filepath.Join(live, stage)
			if err := os.Mkdir(path, 0700); err != nil {
				return err
			}
			for _, id := range labels {
				if _, err := collect(ctx, c, path, id, runs[id]); err != nil {
					return err
				}
			}
			if stage == "before" {
				if err := write(live, "canary-01.ready", runs); err != nil {
					return err
				}
			}
		}
	}
	finishOrder := labels
	if change {
		finishOrder = []string{"blue", "red", "green"}
	}
	for _, id := range finishOrder {
		if err := c.SignalWorkflow(ctx, id, runs[id], "advance", "done-"+id); err != nil {
			return fmt.Errorf("open=%v signal=%w", openErr, err)
		}
		var result string
		if err := c.GetWorkflow(ctx, id, runs[id]).Get(ctx, &result); err != nil || result != "done-"+id {
			return fmt.Errorf("open=%v result=%q err=%v", openErr, result, err)
		}
		if _, err := collect(ctx, c, dir, id, runs[id]); err != nil {
			return err
		}
		if change && id == "blue" {
			if err := searchPages(ctx, c, ns, dir, "after"); err != nil {
				return fmt.Errorf("changed pagination: %w", err)
			}
		}
	}
	closedErr := check("closed", "done-", 10, enum.WORKFLOW_EXECUTION_STATUS_COMPLETED)
	if openErr != nil || closedErr != nil {
		return fmt.Errorf("open=%v closed=%v", openErr, closedErr)
	}
	return nil
}
