package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"

	common "go.temporal.io/api/common/v1"
	api "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/encoding/protojson"
)

// Record a settled open prefix after each signal, before resuming pagination.
func prefix(ctx context.Context, c client.Client, path, id, run string, step int) error {
	dir := filepath.Join(path, fmt.Sprintf("prefix-%d", step))
	if err := os.Mkdir(dir, 0700); err != nil {
		return err
	}
	for {
		h, err := collect(ctx, c, dir, id, run)
		if err != nil {
			return err
		}
		timers, signals := 0, 0
		for _, e := range h.Events {
			if e.GetTimerFiredEventAttributes() != nil {
				timers++
			}
			if e.GetWorkflowExecutionSignaledEventAttributes() != nil {
				signals++
			}
		}
		if timers == 64 && signals == step+1 && h.Events[len(h.Events)-1].GetWorkflowTaskCompletedEventAttributes() != nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

// Traverse independently of the SDK history iterator.
func historyPages(ctx context.Context, c client.Client, dir, id, run string) error {
	path := filepath.Join(dir, "history-pages")
	if err := os.Mkdir(path, 0700); err != nil {
		return err
	}
	transfer := 0
	sizes := []int32{3, 17}
	if os.Getenv("CANARY_WINDOW") == "true" {
		sizes = []int32{31, 127}
	}
	if os.Getenv("CANARY_COLD_READ") == "true" {
		sizes = []int32{1, 3, 17}
	}
	growing := os.Getenv("CANARY_OPEN_CURSOR") == "true"
	if growing {
		sizes = []int32{17}
		if err := prefix(ctx, c, path, id, run, 0); err != nil {
			return err
		}
	}
	for _, size := range sizes {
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
			if len(pages) == 2 || len(pages) == 5 {
				transfer++
				fault := os.Getenv("CANARY_APPEND_FAULT") == "true"
				if growing && !fault {
					if err := c.SignalWorkflow(ctx, id, run, fmt.Sprintf("append-%d", transfer), id); err != nil {
						return err
					}
					if err := prefix(ctx, c, path, id, run, transfer); err != nil {
						return err
					}
				}
				if os.Getenv("CANARY_CURSOR") != "true" {
					continue
				}
				live := filepath.Join(dir, "live")
				name := fmt.Sprintf("canary-%02d", transfer)
				if err := write(live, name+".pending", []any{id, run, size, len(pages), req.NextPageToken}); err != nil {
					return err
				}
				if err := os.Rename(filepath.Join(live, name+".pending"), filepath.Join(live, name+".ready")); err != nil {
					return err
				}
				if fault {
					if err := signalAttempt(ctx, c, live, name, id, run, transfer, false); err != nil {
						return err
					}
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
					if info.GetExecution().GetRunId() != run || (info.GetCloseTime() == nil) != growing {
						return fmt.Errorf("wrong cursor run or closure state %s", run)
					}
					return nil
				}); err != nil {
					return err
				}
				if fault {
					before := filepath.Join(path, fmt.Sprintf("before-retry-%d", transfer))
					if err := os.Mkdir(before, 0700); err != nil {
						return err
					}
					if _, err := collect(ctx, c, before, id, run); err != nil {
						return err
					}
					if err := signalAttempt(ctx, c, live, name, id, run, transfer, true); err != nil {
						return err
					}
					if err := prefix(ctx, c, path, id, run, transfer); err != nil {
						return err
					}
					if err := os.WriteFile(filepath.Join(live, name+".settled"), nil, 0600); err != nil {
						return err
					}
					if err := poll(ctx, func() error {
						_, err := os.Stat(filepath.Join(live, name+"-accepted.json"))
						return err
					}); err != nil {
						return err
					}
				}
				if os.Getenv("CANARY_CURSOR_CRASH") == "true" {
					recovered := filepath.Join(path, fmt.Sprintf("recovered-%d", transfer))
					if err := os.Mkdir(recovered, 0700); err != nil {
						return err
					}
					if _, err := collect(ctx, c, recovered, id, run); err != nil {
						return err
					}
				}
			}
		}
		if err := write(path, fmt.Sprintf("%d.json", size), pages); err != nil {
			return err
		}
	}
	return nil
}
