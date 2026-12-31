package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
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
	return batcher.HeartBeatDetails{}, workflow.RequestCancelExternalWorkflow(ctx, x.BusinessId, x.RunId).Get(ctx, nil)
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
	w := worker.New(c, "eval-version", worker.Options{})
	w.RegisterWorkflowWithOptions(versionBoundary, workflow.RegisterOptions{Name: name})
	must(w.Start())
	defer w.Stop()
	r, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "version-probe", TaskQueue: "eval-version"}, name, &input)
	must(err)
	must(r.Get(ctx, nil))
	for label, h := range map[string]*historypb.History{"legacy": old, "marked": read(r.GetID(), r.GetRunID())} {
		activities, markers, commands := 0, 0, 0
		for _, e := range h.Events {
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
