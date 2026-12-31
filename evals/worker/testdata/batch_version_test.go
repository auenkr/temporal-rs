package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	batchspb "go.temporal.io/server/api/batch/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/service/worker/batcher"
	"google.golang.org/protobuf/proto"
)

// A single external command isolates the first incompatible command. This
// fixture never polls the system queue or reports a batch success count.
func versionBoundary(ctx workflow.Context, input *batchspb.BatchOperationInput) (batcher.HeartBeatDetails, error) {
	if workflow.GetVersion(ctx, "eval-source", workflow.DefaultVersion, 1) == workflow.DefaultVersion {
		return batcher.BatchWorkflowProtobuf(ctx, input)
	}
	x := input.Request.TargetExecutions[0]
	err := workflow.RequestCancelExternalWorkflow(ctx, x.BusinessId, x.RunId).Get(ctx, nil)
	if err == nil && input.Request.JobId == "version-drain" {
		var release bool
		workflow.GetSignalChannel(ctx, "drain").Receive(ctx, &release)
	}
	return batcher.HeartBeatDetails{}, err
}

func checkBatchVersion(t *testing.T, ctx context.Context, c client.Client, id, run string) {
	t.Helper()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	read := func(job, rid string) *historypb.History {
		h := &historypb.History{}
		it := c.GetWorkflowHistory(ctx, job, rid, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		for it.HasNext() {
			e, err := it.Next()
			must(err)
			h.Events = append(h.Events, e)
		}
		return h
	}
	old := read("job", "")
	start := old.Events[0].GetWorkflowExecutionStartedEventAttributes()
	name := start.WorkflowType.Name
	if name != batcher.BatchWFTypeName && name != batcher.BatchWFTypeProtobufName {
		t.Fatalf("unexpected workflow %s", name)
	}
	var input batchspb.BatchOperationInput
	must(converter.GetDefaultDataConverter().FromPayloads(start.Input, &input))
	if input.Request.VisibilityQuery == "" {
		t.Fatal("expected real query input")
	}
	input.Request.JobId = "version-probe"
	input.Request.VisibilityQuery = ""
	input.Request.TargetExecutions = []*commonpb.Execution{{Type: enumspb.EXECUTION_TYPE_WORKFLOW, BusinessId: id, RunId: run}}
	const queue = "eval-version"
	routing := os.Getenv("ROUTING_PROBE") == "true"
	if routing {
		input.Request.JobId = "version-drain"
		target, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "isolated-target", TaskQueue: "evals-recovery"}, recoveryWait)
		must(err)
		id, run = target.GetID(), target.GetRunID()
		input.Request.TargetExecutions[0].BusinessId = id
		input.Request.TargetExecutions[0].RunId = run
	}
	launch := func(identity string) worker.Worker {
		w := worker.New(c, queue, worker.Options{Identity: identity})
		w.RegisterWorkflowWithOptions(versionBoundary, workflow.RegisterOptions{Name: name})
		must(w.Start())
		return w
	}
	admission := os.Getenv("ADMISSION_PROBE") == "true"
	flag := filepath.Join(os.Getenv("RECOVERY_DIR"), "admit")
	var r client.WorkflowRun
	api := c.WorkflowService()
	const ns = "evals-recovery"
	waitSlot := func() {
		end := time.Now().Add(30 * time.Second)
		for {
			count, err := c.CountWorkflow(ctx, &workflowservice.CountWorkflowExecutionsRequest{Namespace: ns, Query: batcher.OpenBatchOperationQuery})
			must(err)
			if count.Count == 0 {
				return
			}
			if time.Now().After(end) {
				t.Fatal("open batch did not leave visibility")
			}
			time.Sleep(500 * time.Millisecond)
		}
	}
	if admission {
		waitSlot()
		must(os.WriteFile(flag, []byte("version-1"), 0600))
		_, err := api.StartBatchOperation(ctx, input.Request)
		must(err)
		d, err := c.DescribeWorkflowExecution(ctx, input.Request.JobId, "")
		must(err)
		r = c.GetWorkflow(ctx, input.Request.JobId, d.WorkflowExecutionInfo.Execution.RunId)
	} else {
		var err error
		r, err = c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: input.Request.JobId, TaskQueue: queue}, name, &input)
		must(err)
	}
	if routing {
		// No compatible poller yet. Only the unchanged system Worker is running.
		h := read(r.GetID(), r.GetRunID())
		if len(h.Events) != 2 || h.Events[1].GetWorkflowTaskScheduledEventAttributes().GetTaskQueue().GetName() != queue {
			t.Fatal("new run did not wait on the isolated queue")
		}
	}
	w := launch("isolated-initial")
	if routing {
		deadline := time.Now().Add(time.Minute)
		for {
			h := read(r.GetID(), r.GetRunID())
			acked := false
			for _, e := range h.Events {
				acked = acked || e.GetExternalWorkflowExecutionCancelRequestedEventAttributes() != nil
			}
			if acked && h.Events[len(h.Events)-1].GetWorkflowTaskCompletedEventAttributes() != nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("marked workflow did not reach drain barrier")
			}
			time.Sleep(250 * time.Millisecond)
		}
		w.Stop()
		var wins int
		for _, e := range read(id, run).Events {
			if a := e.GetWorkflowExecutionCancelRequestedEventAttributes(); a != nil {
				if a.ExternalWorkflowExecution.GetWorkflowId() != r.GetID() || a.ExternalWorkflowExecution.GetRunId() != r.GetRunID() || a.ExternalInitiatedEventId != 7 {
					t.Fatal("target did not record the isolated source")
				}
				wins++
			}
		}
		if wins != 1 {
			t.Fatal("missing or duplicate cancellation")
		}
		if admission {
			must(os.Remove(flag))
			// Both public management operations validate the queue before acting.
			invalid := func(err error) {
				var bad *serviceerror.InvalidArgument
				if !errors.As(err, &bad) || !strings.Contains(err.Error(), "JobId does not refer to a batch operation") {
					t.Fatalf("unexpected management response: %v", err)
				}
			}
			_, err := api.DescribeBatchOperation(ctx, &workflowservice.DescribeBatchOperationRequest{Namespace: ns, JobId: r.GetID()})
			invalid(err)
			_, err = api.StopBatchOperation(ctx, &workflowservice.StopBatchOperationRequest{Namespace: ns, JobId: r.GetID(), Reason: "probe"})
			invalid(err)
			retry := func(open bool) {
				_, err := api.StartBatchOperation(ctx, input.Request)
				var duplicate *serviceerror.WorkflowExecutionAlreadyStarted
				var busy *serviceerror.ResourceExhausted
				if !errors.As(err, &duplicate) && !(open && errors.As(err, &busy) && busy.Cause == enumspb.RESOURCE_EXHAUSTED_CAUSE_CONCURRENT_LIMIT) {
					t.Fatalf("unexpected retry response: %v", err)
				}
				d, err2 := c.DescribeWorkflowExecution(ctx, r.GetID(), "")
				must(err2)
				if d.WorkflowExecutionInfo.Execution.RunId != r.GetRunID() || d.ExecutionConfig.TaskQueue.Name != queue {
					t.Fatal("rollback retry changed the run or queue")
				}
				t.Logf("admission open=%t retry=%T run=%s queue=%s", open, err, r.GetRunID(), queue)
			}
			retry(true)
			must(c.SignalWorkflow(ctx, r.GetID(), r.GetRunID(), "drain", true))
			w = launch("isolated-drain")
			must(r.Get(ctx, nil))
			waitSlot()
			retry(false)
			t.Log("admission describe=invalid stop=invalid drained=true")
		} else {
			must(c.SignalWorkflow(ctx, r.GetID(), r.GetRunID(), "drain", true))
		}
		// Roll back admission by using only the real batch API for the next job.
		target, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "rollback-target", TaskQueue: "evals-recovery"}, recoveryWait)
		must(err)
		req := proto.Clone(input.Request).(*workflowservice.StartBatchOperationRequest)
		req.JobId = "rollback-job"
		req.TargetExecutions[0].BusinessId = target.GetID()
		req.TargetExecutions[0].RunId = target.GetRunID()
		_, err = c.WorkflowService().StartBatchOperation(ctx, req)
		must(err)
		var result batcher.HeartBeatDetails
		must(c.GetWorkflow(ctx, req.JobId, "").Get(ctx, &result))
		if result.SuccessCount != 1 || result.ErrorCount != 0 {
			t.Fatalf("rollback batch %+v", result)
		}
		shared := read(req.JobId, "")
		sharedQueue := start.TaskQueue.Name
		if sharedQueue == queue || shared.Events[0].GetWorkflowExecutionStartedEventAttributes().GetTaskQueue().GetName() != sharedQueue {
			t.Fatal("rollback admission changed queues")
		}
		var legacy int
		for _, e := range shared.Events {
			if a := e.GetActivityTaskScheduledEventAttributes(); a != nil && a.ActivityType.Name == "BatchActivityWithProtobuf" {
				legacy++
			}
			if e.GetRequestCancelExternalWorkflowExecutionInitiatedEventAttributes() != nil || e.GetMarkerRecordedEventAttributes() != nil {
				t.Fatal("rollback job selected the new branch")
			}
		}
		h := read(r.GetID(), r.GetRunID())
		if legacy != 1 || (!admission && h.Events[len(h.Events)-1].GetWorkflowTaskScheduledEventAttributes().GetTaskQueue().GetName() != queue) {
			t.Fatal("marked task did not remain isolated throughout rollback")
		}
		if !admission {
			w = launch("isolated-drain")
		}
		t.Logf("rollback first=%s shared=%s legacy=1 isolated=%s", os.Getenv("FIRST"), sharedQueue, queue)
	}
	defer w.Stop()
	must(r.Get(ctx, nil))
	for label, h := range map[string]*historypb.History{"legacy": old, "marked": read(r.GetID(), r.GetRunID())} {
		activities, markers, commands := 0, 0, 0
		started, finished := 0, 0
		for _, e := range h.Events {
			if routing && label == "marked" {
				if a := e.GetWorkflowTaskScheduledEventAttributes(); a != nil && a.TaskQueue.GetName() != queue {
					t.Fatalf("wrong task queue %v", a)
				}
				if a := e.GetWorkflowTaskStartedEventAttributes(); a != nil {
					if a.Identity != "isolated-initial" && a.Identity != "isolated-drain" {
						t.Fatalf("unexpected poller %s", a.Identity)
					}
					started++
				}
				if a := e.GetWorkflowTaskCompletedEventAttributes(); a != nil {
					if a.Identity != "isolated-initial" && a.Identity != "isolated-drain" {
						t.Fatalf("unexpected completion %s", a.Identity)
					}
					finished++
				}
			}
			if a := e.GetActivityTaskScheduledEventAttributes(); a != nil && a.ActivityType.Name == "BatchActivityWithProtobuf" {
				activities++
			}
			if a := e.GetMarkerRecordedEventAttributes(); a != nil && a.MarkerName == "Version" {
				markers++
			}
			if a := e.GetRequestCancelExternalWorkflowExecutionInitiatedEventAttributes(); a != nil {
				if a.WorkflowExecution.GetWorkflowId() != id || a.WorkflowExecution.GetRunId() != run {
					t.Fatal("wrong target")
				}
				commands++
			}
		}
		if routing && label == "marked" {
			if started != finished || finished < 3 || h.Events[len(h.Events)-1].GetWorkflowExecutionCompletedEventAttributes() == nil || h.Events[len(h.Events)-2].GetWorkflowTaskCompletedEventAttributes().GetIdentity() != "isolated-drain" {
				t.Fatal("marked run did not drain cleanly")
			}
			t.Logf("isolated first=%s tasks=%d legacy_pollers=0 drained=true", os.Getenv("FIRST"), finished)
		}
		if label == "legacy" && (activities != 1 || markers != 0 || commands != 0) || label == "marked" && (activities != 0 || markers != 1 || commands != 1) {
			t.Fatalf("%s activities=%d markers=%d commands=%d", label, activities, markers, commands)
		}
		for _, aware := range []bool{true, false} {
			rep := worker.NewWorkflowReplayer()
			var fn any = batcher.BatchWorkflowProtobuf
			if aware {
				fn = versionBoundary
			}
			rep.RegisterWorkflowWithOptions(fn, workflow.RegisterOptions{Name: name})
			err := rep.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), proto.Clone(h).(*historypb.History))
			if (err != nil) != (!aware && label == "marked") {
				t.Fatalf("Go replay %s aware=%t error=%v", label, aware, err)
			}
			if err != nil && !strings.Contains(err.Error(), "[TMPRL1100] During replay, a matching Cancellation command was expected in history event position 7.") {
				t.Fatalf("unexpected replay rejection: %v", err)
			}
			t.Logf("Go replay %s aware=%t error=%v", label, aware, err)
		}
		data, err := proto.Marshal(h)
		must(err)
		must(os.WriteFile(filepath.Join(os.Getenv("VERSION_DIR"), os.Getenv("FIRST")+"-"+label), data, 0600))
	}
}
