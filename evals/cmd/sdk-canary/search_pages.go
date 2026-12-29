package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	api "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/encoding/protojson"
)

// Persist the public response before shutdown and resume from its opaque token.
func searchPages(ctx context.Context, c client.Client, ns, dir, stage string) error {
	query := "ProbeLabel IN ('red', 'green') AND ProbeScore >= 1"
	change := os.Getenv("CANARY_SEARCH_CHANGE") != ""
	want := 2
	if change {
		query = "ProbeLabel IN ('red', 'green', 'done-blue') AND ProbeScore >= 1"
		if stage == "after" {
			want = 3
		}
	}
	req := &api.ListWorkflowExecutionsRequest{Namespace: ns, Query: query, PageSize: 1}
	var observed int64
	checkCount := func() error {
		count, err := c.CountWorkflow(ctx, &api.CountWorkflowExecutionsRequest{Namespace: ns, Query: query})
		if err != nil {
			return err
		}
		observed = count.Count
		if observed != int64(want) {
			return fmt.Errorf("filtered count %d, want %d", count.Count, want)
		}
		return nil
	}
	if change && stage == "after" {
		if err := poll(ctx, checkCount); err != nil {
			return err
		}
	} else if err := checkCount(); err != nil {
		return err
	}
	if change {
		if err := write(dir, stage+"-count.json", observed); err != nil {
			return err
		}
	}
	first := 0
	if stage == "after" {
		raw, err := os.ReadFile(filepath.Join(dir, "page-0.json"))
		if err != nil {
			return err
		}
		var saved api.ListWorkflowExecutionsResponse
		if err := protojson.Unmarshal(raw, &saved); err != nil {
			return err
		}
		req.NextPageToken = saved.NextPageToken
		first = 1
	}
	for i := first; i <= want; i++ {
		if i > 0 && len(req.NextPageToken) == 0 {
			return fmt.Errorf("missing cursor for page %d", i)
		}
		input, err := protojson.Marshal(req)
		if err != nil {
			return err
		}
		if err := write(dir, fmt.Sprintf("request-%d.json", i), json.RawMessage(input)); err != nil {
			return err
		}
		page, err := c.ListWorkflow(ctx, req)
		if err != nil {
			return err
		}
		raw, err := protojson.Marshal(page)
		if err != nil {
			return err
		}
		if err := write(dir, fmt.Sprintf("page-%d.json", i), json.RawMessage(raw)); err != nil {
			return err
		}
		if i < want && len(page.Executions) != 1 {
			return fmt.Errorf("page %d size %d", i, len(page.Executions))
		}
		if stage == "before" {
			return nil
		}
		req.NextPageToken = page.NextPageToken
	}
	return nil
}
