package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	common "go.temporal.io/api/common/v1"
	api "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/encoding/protojson"
)

// Traverse the closed predecessor independently of the SDK history iterator.
func historyPages(ctx context.Context, c client.Client, dir, id, run string) error {
	path := filepath.Join(dir, "history-pages")
	if err := os.Mkdir(path, 0700); err != nil {
		return err
	}
	transfer := 0
	for _, size := range []int32{3, 17} {
		req := &api.GetWorkflowExecutionHistoryRequest{
			Namespace: os.Args[1], Execution: &common.WorkflowExecution{WorkflowId: id, RunId: run},
			MaximumPageSize: size,
		}
		var pages [][2]json.RawMessage
		seen := map[string]bool{}
		for {
			request, err := protojson.Marshal(req)
			if err != nil {
				return err
			}
			page, err := c.WorkflowService().GetWorkflowExecutionHistory(ctx, req)
			if err != nil {
				return err
			}
			response, err := protojson.Marshal(page)
			if err != nil {
				return err
			}
			pages = append(pages, [2]json.RawMessage{request, response})
			if len(page.NextPageToken) == 0 {
				break
			}
			key := string(page.NextPageToken)
			if seen[key] || len(pages) >= 512 {
				return fmt.Errorf("unbounded history pagination for %s", run)
			}
			seen[key] = true
			req.NextPageToken = page.NextPageToken
			if os.Getenv("CANARY_CURSOR") == "true" && (len(pages) == 2 || len(pages) == 5) {
				transfer++
				live := filepath.Join(dir, "live")
				name := fmt.Sprintf("canary-%02d", transfer)
				if err := write(live, name+".pending", []any{id, run, size, len(pages), req.NextPageToken}); err != nil {
					return err
				}
				if err := os.Rename(filepath.Join(live, name+".pending"), filepath.Join(live, name+".ready")); err != nil {
					return err
				}
				if err := poll(ctx, func() error {
					_, err := os.Stat(filepath.Join(live, name+".resume"))
					return err
				}); err != nil {
					return err
				}
				// The process can be healthy while the SDK channel is still
				// reconnecting. Probe it without consuming the saved cursor.
				if err := poll(ctx, func() error {
					desc, err := c.DescribeWorkflowExecution(ctx, id, run)
					if err != nil {
						return err
					}
					info := desc.GetWorkflowExecutionInfo()
					if info.GetExecution().GetRunId() != run || info.GetCloseTime() == nil {
						return fmt.Errorf("expected closed predecessor %s", run)
					}
					return nil
				}); err != nil {
					return err
				}
			}
		}
		if err := write(path, fmt.Sprintf("%d.json", size), pages); err != nil {
			return err
		}
	}
	return nil
}
