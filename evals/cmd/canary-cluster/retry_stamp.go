package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	common "go.temporal.io/api/common/v1"
	enum "go.temporal.io/api/enums/v1"
	taskqueue "go.temporal.io/api/taskqueue/v1"
	clock "go.temporal.io/server/api/clock/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// Requeue a stamp-zero copy while SDK polls are held. It must be dropped
// by Matching when the new History owner reports an obsolete task.
func injectOldTask(ctx context.Context, live string) error {
	var p struct {
		Namespace, Workflow, Run string
		Shard                    int32
	}
	raw, err := os.ReadFile(filepath.Join(live, "parallel-retries-after-sql.json"))
	if err != nil || json.Unmarshal(raw, &p) != nil || p.Workflow != "parallel-retries" || p.Run == "" {
		return fmt.Errorf("missing retry identity")
	}
	logs, err := filepath.Glob(filepath.Join(filepath.Dir(live), "*-matching-go.log"))
	if err != nil || len(logs) != 1 {
		return fmt.Errorf("expected one Matching log")
	}
	raw, err = os.ReadFile(logs[0])
	if err != nil {
		return err
	}
	v := &clock.VectorClock{}
	for _, line := range strings.Split(string(raw), "\n") {
		if tail, ok := strings.CutPrefix(line, "STAMP_CLOCK "+p.Run+" 5 "); ok {
			if _, err := fmt.Sscan(tail, &v.ClusterId, &v.ShardId, &v.Clock); err != nil {
				return err
			}
			break
		}
	}
	if v.Clock <= 0 || v.ShardId != p.Shard {
		return fmt.Errorf("missing original transfer clock")
	}
	conn, err := grpc.NewClient("passthrough:///127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	_, err = matching.NewMatchingServiceClient(conn).AddActivityTask(ctx, &matching.AddActivityTaskRequest{
		NamespaceId:      p.Namespace,
		Execution:        &common.WorkflowExecution{WorkflowId: p.Workflow, RunId: p.Run},
		TaskQueue:        &taskqueue.TaskQueue{Name: "sdk-canary", Kind: enum.TASK_QUEUE_KIND_NORMAL},
		ScheduledEventId: 5,
		Clock:            v,
	})
	if err == nil {
		fmt.Printf("injected stale Matching copy run=%s event=5 clock=%d stamp=0\n", p.Run, v.Clock)
	}
	return err
}
