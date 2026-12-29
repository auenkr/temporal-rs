package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	update "go.temporal.io/api/update/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

type resetSwap struct {
	target string
	args   *common.Payloads
}

func newResetSwap(target string) (*resetSwap, error) {
	args, err := converter.GetDefaultDataConverter().ToPayloads("before-" + target)
	return &resetSwap{target: target, args: args}, err
}

func (s *resetSwap) replace(ctx context.Context, active *restoreCluster, db *workerCluster, start *wf.StartWorkflowExecutionRequest, reset string, version int64) error {
	key := uuid.MustParse(reset)
	snapshot := func() (int64, string, error) {
		row, err := db.sql(ctx, fmt.Sprintf(`SELECT s.range_id,encode(e.data,'hex')
FROM executions e JOIN current_executions c USING (shard_id,namespace_id,workflow_id,run_id)
JOIN shards s USING (shard_id)
WHERE e.run_id=decode('%x','hex') AND c.status=1 AND e.next_event_id=7 AND e.db_record_version=%d`, key[:], version))
		if err != nil {
			return 0, "", err
		}
		var epoch int64
		var raw string
		_, err = fmt.Sscan(strings.ReplaceAll(row, "|", " "), &epoch, &raw)
		return epoch, raw, err
	}
	before, original, err := snapshot()
	if err != nil {
		return err
	}
	source := "GO_SERVER"
	if s.target == "GO_SERVER" {
		source = "RUST_SERVER"
	}
	old := active.peers[0]
	verify := func(pid int, binary string) error {
		actual, err := os.Readlink(fmt.Sprintf("/proc/%d/exe", pid))
		if err != nil || actual != os.Getenv(binary) {
			return fmt.Errorf("pid %d got %s want %s: %v", pid, actual, binary, err)
		}
		return nil
	}
	if err := verify(old.Process.Pid, source); err != nil {
		return err
	}
	if err := stopRestoreServer(old); err != nil {
		return err
	}
	active.peers[0] = nil
	next, err := active.launch(ctx, os.Getenv(s.target), "reset-sdk-"+s.target, "history")
	if err != nil {
		return err
	}
	active.peers[0] = next
	run := &common.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: reset}
	if err := awaitRestore(ctx, "replacement reads reset admission", func(ctx context.Context) error {
		_, err := fullLocalHistory(ctx, active.workflow, start.Namespace, run)
		return err
	}); err != nil {
		return err
	}
	if err := verify(next.Process.Pid, s.target); err != nil {
		return err
	}
	after, current, err := snapshot()
	if err != nil || after <= before || current != original || old.Process.Pid == next.Process.Pid {
		return fmt.Errorf("reset swap range %d -> %d unchanged=%t: %v", before, after, current == original, err)
	}
	fmt.Printf("SDK reset swap %s -> %s run=%s pid=%d->%d epoch=%d->%d version=%d\n", source, s.target, reset, old.Process.Pid, next.Process.Pid, before, after, version)
	return nil
}

func resetSDKWorkflow(ctx workflow.Context) error {
	count := 0
	if err := workflow.SetUpdateHandler(ctx, "set", func(ctx workflow.Context, value string) (string, error) {
		count++
		return fmt.Sprintf("%s/%d", value, count), nil
	}); err != nil {
		return err
	}
	return workflow.Await(ctx, func() bool { return count > 1 })
}

func verifyResetSDK(ctx context.Context, active *restoreCluster, db *workerCluster, start *wf.StartWorkflowExecutionRequest, reset string, req *update.Request, duplicate func(int64) error) error {
	if err := duplicate(12); err != nil {
		return err
	}
	c, err := client.Dial(client.Options{HostPort: active.address, Namespace: start.Namespace})
	if err != nil {
		return err
	}
	defer c.Close()
	opts := workflow.RegisterOptions{Name: start.WorkflowType.Name}
	w := worker.New(c, start.TaskQueue.Name, worker.Options{DisableRegistrationAliasing: true})
	w.RegisterWorkflowWithOptions(resetSDKWorkflow, opts)
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()
	run := &common.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: reset}
	if err := awaitRestoreFor(ctx, 40*time.Second, "SDK completed reset update", func(ctx context.Context) error {
		h, err := fullLocalHistory(ctx, active.workflow, start.Namespace, run)
		if err != nil || len(h.GetEvents()) < 10 {
			return fmt.Errorf("waiting for SDK completion %v: %v", h, err)
		}
		return nil
	}); err != nil {
		return err
	}
	dc := converter.GetDefaultDataConverter()
	var value string
	if err := dc.FromPayloads(req.Input.Args, &value); err != nil {
		return err
	}
	result, err := dc.ToPayloads(value + "/1")
	if err != nil {
		return err
	}
	outcome := &update.Outcome{Value: &update.Outcome_Success{Success: result}}
	wait, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if err := checkResetOutcome(wait, active, db, start, run, req, outcome, duplicate); err != nil {
		return err
	}
	h, err := fullLocalHistory(ctx, active.workflow, start.Namespace, run)
	if err != nil {
		return err
	}
	replay := worker.NewWorkflowReplayer()
	replay.RegisterWorkflowWithOptions(resetSDKWorkflow, opts)
	if err := replay.ReplayWorkflowHistory(nil, h); err != nil {
		return err
	}
	fmt.Printf("SDK reset replay verified run=%s result=%s/1\n", reset, value)
	return nil
}
