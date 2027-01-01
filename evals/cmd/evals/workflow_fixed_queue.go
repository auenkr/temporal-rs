package main

import (
	"context"
	"fmt"
	"maps"
	"time"

	enums "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

// Record the private FIFO queues before any delivery. Later row deletion and
// earlier batches retained by GC cannot change the expected distribution.
type fixedQueueOrder [2][]string

func readFixedOrder(ctx context.Context, name string, phase int, runs map[string]string) (fixedQueueOrder, error) {
	var order fixedQueueOrder
	db, err := workflowEvalDB(ctx)
	if err != nil {
		return order, err
	}
	defer db.Close(ctx)
	rows, err := db.Query(ctx, `SELECT position(convert_to('/_sys/', 'UTF8') IN task_queue_id)>0, data
		FROM tasks WHERE position(convert_to($1::text, 'UTF8') IN task_queue_id)>0 ORDER BY task_id`, name)
	if err != nil {
		return order, err
	}
	defer rows.Close()
	want := []int64{2, 5, 8}[phase]
	unseen := maps.Clone(runs)
	for rows.Next() {
		var child bool
		var data []byte
		if err := rows.Scan(&child, &data); err != nil {
			return order, err
		}
		var task pb.AllocatedTaskInfo
		if err := proto.Unmarshal(data, &task); err != nil {
			return order, err
		}
		info := task.GetData()
		if info.GetScheduledEventId() != want {
			continue
		}
		if info.GetRunId() == "" || unseen[info.GetWorkflowId()] != info.GetRunId() {
			return order, fmt.Errorf("duplicate or unexpected stored task %s", info.GetRunId())
		}
		delete(unseen, info.WorkflowId)
		p := 0
		if child {
			p = 1
		}
		order[p] = append(order[p], info.WorkflowId)
	}
	if err := rows.Err(); err != nil {
		return order, err
	}
	if len(unseen) != 0 || len(order[0]) == 0 || len(order[1]) == 0 {
		return order, fmt.Errorf("phase=%d stored root=%d child=%d missing=%d", phase, len(order[0]), len(order[1]), len(unseen))
	}
	return order, nil
}

func (order fixedQueueOrder) observe(ctx context.Context, ns, owner, name string, apis []wf.WorkflowServiceClient, kind enums.TaskQueueType, pending map[string]string, identities map[string]bool) error {
	var actual, prefix [2]int64
	for p, ids := range order {
		for i, id := range ids {
			if _, ok := pending[id]; ok {
				actual[p]++
				if prefix[p] == 0 {
					prefix[p] = int64(len(ids) - i)
				}
			}
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	start := time.Now()
	var stable int
	var last [2]int64
	for {
		var views [2]queueSnapshot
		for i, api := range apis {
			s, err := readQueueSnapshot(ctx, api, ns, name, kind)
			if err != nil {
				return err
			}
			views[i] = s
		}
		a, b := views[0], views[1]
		elapsed := time.Since(start)
		fmt.Printf("Held sample owner=%s type=%d pending=%d ms=%d actual=%v prefix=%v go=%v/%d/%d rust=%v/%d/%d\n", owner, kind, len(pending), elapsed.Milliseconds(), actual, prefix, a.hints, a.legacy, a.enhanced, b.hints, b.legacy, b.enhanced)
		total := a.hints[0] + a.hints[1]
		if a.hints != last {
			stable = 0
		}
		last = a.hints
		if a.matches(total, identities) && b.matches(total, identities) && a.hints == b.hints && maps.Equal(a.local[0], b.local[0]) && maps.Equal(a.local[1], b.local[1]) {
			stable++
		} else {
			stable = 0
		}
		if elapsed >= 12*time.Second {
			if stable < 3 || a.hints != actual && a.hints != prefix {
				return fmt.Errorf("unstable or unexplained counts actual=%v prefix=%v views=%+v", actual, prefix, views)
			}
			fmt.Printf("Held result owner=%s type=%d pending=%d actual=%v prefix=%v observed=%v exact=%t\n", owner, kind, len(pending), actual, prefix, a.hints, a.hints == actual)
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}
