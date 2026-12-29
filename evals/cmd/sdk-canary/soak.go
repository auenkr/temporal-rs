package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	enum "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	api "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/encoding/protojson"
)

type slot struct {
	ID    string
	Due   int64
	Start int64
	End   int64
	Error string
}

func soak(ctx context.Context, c client.Client, ns, dir string) error {
	const count = 120
	plan := make([]string, count)
	for i := range plan {
		plan[i] = fmt.Sprintf("canary-%02d", i+1)
	}
	if err := write(dir, "plan.json", plan); err != nil {
		return err
	}
	path := filepath.Join(dir, "soak")
	if err := os.Mkdir(path, 0700); err != nil {
		return err
	}
	ledger := make([]slot, count)
	var wg sync.WaitGroup
	origin := time.Now()
	for i, id := range plan {
		due := time.Duration(i) * time.Second
		time.Sleep(time.Until(origin.Add(due)))
		wg.Add(1)
		go func() {
			defer wg.Done()
			row := slot{ID: id, Due: due.Milliseconds(), Start: time.Since(origin).Milliseconds()}
			if err := round(ctx, c, dir, id); err != nil {
				row.Error = err.Error()
				fmt.Printf("%s failed: %v\n", id, err)
			}
			row.End = time.Since(origin).Milliseconds()
			ledger[i] = row
		}()
	}
	wg.Wait()
	if err := write(path, "ledger.json", ledger); err != nil {
		return err
	}
	for _, row := range ledger {
		if row.Error != "" {
			return fmt.Errorf("%s: %s", row.ID, row.Error)
		}
	}
	if err := poll(ctx, func() error {
		req := &api.ListWorkflowExecutionsRequest{Namespace: ns, PageSize: 100}
		all := &api.ListWorkflowExecutionsResponse{}
		var pages [][2]json.RawMessage
		for {
			request, err := protojson.Marshal(req)
			if err != nil {
				return err
			}
			page, err := c.ListWorkflow(ctx, req)
			if err != nil {
				return err
			}
			response, err := protojson.Marshal(page)
			if err != nil {
				return err
			}
			pages = append(pages, [2]json.RawMessage{request, response})
			all.Executions = append(all.Executions, page.Executions...)
			if len(page.NextPageToken) == 0 {
				break
			}
			if len(page.Executions) == 0 || len(all.Executions) > count*3 {
				return fmt.Errorf("invalid visibility pagination")
			}
			req.NextPageToken = page.NextPageToken
		}
		data, err := protojson.Marshal(all)
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dir, "visibility.json"), data, 0600); err != nil {
			return err
		}
		if len(all.Executions) != count*3 {
			return fmt.Errorf("visibility rows %d", len(all.Executions))
		}
		for _, row := range all.Executions {
			if row.CloseTime == nil {
				return fmt.Errorf("open run %v", row.Execution)
			}
		}
		return write(path, "pages.json", pages)
	}); err != nil {
		return err
	}
	var samples [][3]int64
	zeros := 0
	return poll(ctx, func() error {
		var sample [3]int64
		sample[0] = time.Since(origin).Milliseconds()
		for i, kind := range []enum.TaskQueueType{enum.TASK_QUEUE_TYPE_WORKFLOW, enum.TASK_QUEUE_TYPE_ACTIVITY} {
			resp, err := c.WorkflowService().DescribeTaskQueue(ctx, &api.DescribeTaskQueueRequest{
				Namespace: ns, TaskQueue: &tq.TaskQueue{Name: "sdk-canary", Kind: enum.TASK_QUEUE_KIND_NORMAL},
				TaskQueueType: kind, ReportStats: true,
			})
			if err != nil || resp.GetStats() == nil {
				zeros = 0
				return fmt.Errorf("missing %v stats: %v", kind, err)
			}
			sample[i+1] = resp.Stats.ApproximateBacklogCount
		}
		samples = append(samples, sample)
		if sample[1] == 0 && sample[2] == 0 {
			zeros++
		} else {
			zeros = 0
		}
		if zeros < 3 {
			return fmt.Errorf("waiting for drain: %v", sample)
		}
		return write(path, "drain.json", samples)
	})
}
