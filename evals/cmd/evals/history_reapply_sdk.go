package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	update "go.temporal.io/api/update/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

type resetSwap struct {
	target string
	crash  bool
	nextID int
	args   *common.Payloads
}

func newResetSwap(target string) (*resetSwap, error) {
	crash := os.Getenv("REAPPLY_ACCEPTED_CRASH") == "true"
	prefix := "before-"
	if crash {
		prefix = "held-"
	}
	args, err := converter.GetDefaultDataConverter().ToPayloads(prefix + target)
	return &resetSwap{target: target, crash: crash, args: args}, err
}

func (s *resetSwap) replace(ctx context.Context, active *restoreCluster, db *workerCluster, start *wf.StartWorkflowExecutionRequest, reset string, version int64) error {
	key := uuid.MustParse(reset)
	nextID := 7
	if s.nextID != 0 {
		nextID = s.nextID
	} else if s.crash {
		nextID = 10
	}
	snapshot := func() (int64, string, error) {
		row, err := db.sql(ctx, fmt.Sprintf(`SELECT s.range_id,encode(e.data,'hex')
FROM executions e JOIN current_executions c USING (shard_id,namespace_id,workflow_id,run_id)
JOIN shards s USING (shard_id)
WHERE e.run_id=decode('%x','hex') AND c.status=1 AND e.next_event_id=%d AND e.db_record_version=%d`, key[:], nextID, version))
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
	if s.crash {
		if err := old.Process.Kill(); err != nil {
			return err
		}
		if err := old.Wait(); err == nil || old.ProcessState == nil || old.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
			return fmt.Errorf("expected History SIGKILL: %v", err)
		}
		if s.nextID == 9 || s.nextID == 13 {
			fmt.Printf("Nexus SIGKILL source=%s pid=%d run=%s next=%d\n", source, old.Process.Pid, reset, nextID)
		} else if s.nextID == 11 || s.nextID == 12 {
			fmt.Printf("child SIGKILL source=%s pid=%d parent=%s\n", source, old.Process.Pid, reset)
		} else {
			fmt.Printf("reset SIGKILL source=%s pid=%d run=%s accepted=9\n", source, old.Process.Pid, reset)
		}
	} else if err := stopRestoreServer(old); err != nil {
		return err
	}
	active.peers[0] = nil
	next, err := active.launch(ctx, os.Getenv(s.target), "reset-sdk-"+s.target, "history")
	if err != nil {
		return err
	}
	active.peers[0] = next
	run := &common.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: reset}
	if err := awaitRestore(ctx, "replacement reads reset history", func(ctx context.Context) error {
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
	prefix := "SDK"
	if s.nextID != 0 {
		prefix = "public"
	}
	fmt.Printf("%s reset swap %s -> %s run=%s pid=%d->%d epoch=%d->%d version=%d\n", prefix, source, s.target, reset, old.Process.Pid, next.Process.Pid, before, after, version)
	return nil
}

func resetSDKWorkflow(ctx workflow.Context) error {
	count := 0
	if err := workflow.SetUpdateHandler(ctx, "set", func(ctx workflow.Context, value string) (string, error) {
		count++
		if strings.HasPrefix(value, "held-") {
			var release string
			workflow.GetSignalChannel(ctx, "release").Receive(ctx, &release)
			if release != value {
				return "", fmt.Errorf("unexpected release %q", release)
			}
		}
		return fmt.Sprintf("%s/%d", value, count), nil
	}); err != nil {
		return err
	}
	return workflow.Await(ctx, func() bool { return count > 1 })
}

func (s *resetSwap) verifyResetSDK(ctx context.Context, active *restoreCluster, db *workerCluster, start *wf.StartWorkflowExecutionRequest, reset string, req *update.Request, duplicate func(int64) error) error {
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
	completion := 10
	if s.crash {
		completion = 14
		if err := awaitRestoreFor(ctx, 40*time.Second, "SDK accepted reset update", func(ctx context.Context) error {
			h, err := fullLocalHistory(ctx, active.workflow, start.Namespace, run)
			if err != nil || len(h.GetEvents()) != 9 || h.Events[8].GetWorkflowExecutionUpdateAcceptedEventAttributes().GetProtocolInstanceId() != req.Meta.UpdateId {
				return fmt.Errorf("waiting for acceptance %v: %v", h, err)
			}
			return nil
		}); err != nil {
			return err
		}
		version, err := resetAcceptedSQL(ctx, db, run, req.Meta.UpdateId)
		if err != nil {
			return err
		}
		if err := s.replace(ctx, active, db, start, reset, version); err != nil {
			return err
		}
		if err := duplicate(14); err != nil {
			return err
		}
		if got, err := resetAcceptedSQL(ctx, db, run, req.Meta.UpdateId); err != nil || got != version {
			return fmt.Errorf("accepted duplicate version %d want %d: %v", got, version, err)
		}
		if err := c.SignalWorkflow(ctx, run.WorkflowId, reset, "release", "held-"+s.target); err != nil {
			return err
		}
	}
	if err := awaitRestoreFor(ctx, 40*time.Second, "SDK completed reset update", func(ctx context.Context) error {
		h, err := fullLocalHistory(ctx, active.workflow, start.Namespace, run)
		if err != nil || len(h.GetEvents()) < completion {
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
	if err := checkResetOutcome(wait, active, db, start, run, req, outcome, duplicate, s.crash); err != nil {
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

func resetAcceptedSQL(ctx context.Context, db *workerCluster, run *common.WorkflowExecution, id string) (int64, error) {
	key := uuid.MustParse(run.RunId)
	row, err := db.sql(ctx, fmt.Sprintf(`SELECT e.db_record_version,encode(e.data,'hex')
FROM executions e JOIN current_executions c USING (shard_id,namespace_id,workflow_id,run_id)
WHERE e.run_id=decode('%x','hex') AND e.next_event_id=10 AND c.status=1`, key[:]))
	if err != nil {
		return 0, err
	}
	var version int64
	var raw string
	if _, err := fmt.Sscan(strings.ReplaceAll(row, "|", " "), &version, &raw); err != nil {
		return 0, err
	}
	data, err := hex.DecodeString(raw)
	var info persistence.WorkflowExecutionInfo
	if err != nil || proto.Unmarshal(data, &info) != nil || len(info.UpdateInfos) != 1 || info.UpdateCount != 1 || info.UpdateInfos[id].GetAcceptance().GetEventId() != 9 || info.WorkflowTaskScheduledEventId != 0 {
		return 0, fmt.Errorf("expected only acceptance 9, got %v", info.UpdateInfos)
	}
	fmt.Printf("reset accepted SQL run=%s version=%d event=9 next=10\n", run.RunId, version)
	return version, nil
}
