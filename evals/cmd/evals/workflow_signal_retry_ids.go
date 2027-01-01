package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/proto"
)

func signalRetryIDs(ctx context.Context, ns, impl string, clients []wf.WorkflowServiceClient) error {
	index := 0
	if impl == cluster.Rust {
		index = 1
	}
	api, other := clients[index], clients[1-index]
	path := filepath.Join(os.Getenv("RUNNER_TEMP"), "signal-attempts")
	defer os.Remove(path)
	for _, supplied := range []bool{false, true} {
		id := "signal-retry-" + uuid.NewString()
		run := &commonpb.WorkflowExecution{WorkflowId: id}
		seen := make(map[string]bool)
		for _, name := range []string{"create", "existing", "signal", "indexed"} {
			caller := ""
			if supplied {
				caller = "caller-" + uuid.NewString()
			}
			if err := os.WriteFile(path, nil, 0600); err != nil {
				return err
			}
			var link *commonpb.Link
			if name == "signal" {
				resp, err := api.SignalWorkflowExecution(ctx, &wf.SignalWorkflowExecutionRequest{
					Namespace: ns, WorkflowExecution: run, RequestId: caller, SignalName: name,
				})
				if err != nil {
					return err
				}
				link = resp.Link
			} else {
				req := &wf.SignalWithStartWorkflowExecutionRequest{
					Namespace: ns, WorkflowId: id, RequestId: caller, SignalName: name,
					WorkflowType: &commonpb.WorkflowType{Name: "SignalRetry"},
					TaskQueue:    &taskqueuepb.TaskQueue{Name: id},
				}
				if name == "indexed" {
					value, err := converter.GetDefaultDataConverter().ToPayload([]string{"probe-1"})
					if err != nil {
						return err
					}
					req.SearchAttributes = &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{"TemporalChangeVersion": value}}
				}
				resp, err := api.SignalWithStartWorkflowExecution(ctx, req)
				if name == "create" {
					run.RunId = resp.GetRunId()
				}
				if err != nil || run.RunId == "" || resp.GetRunId() != run.RunId || resp.GetFirstExecutionRunId() != run.RunId || resp.GetStarted() != (name == "create") {
					return fmt.Errorf("%s: %v %v", name, resp, err)
				}
				link = resp.SignalLink
			}
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			if err := os.Remove(path); err != nil {
				return err
			}
			ids := strings.Split(strings.TrimSuffix(string(data), "\n"), "\n")
			if len(ids) != 2 {
				return fmt.Errorf("%s attempts %q", name, data)
			}
			for _, attempt := range ids {
				if supplied || name == "signal" {
					if attempt != caller {
						return fmt.Errorf("%s changed caller ID: %q", name, ids)
					}
				} else if uuid.Validate(attempt) != nil || seen[attempt] {
					return fmt.Errorf("%s invalid generated IDs: %q", name, ids)
				}
			}
			seen[ids[0]], seen[ids[1]] = true, true
			event := link.GetWorkflowEvent()
			ref := event.GetRequestIdRef()
			if event.GetNamespace() != ns || event.GetWorkflowId() != id || event.GetRunId() != run.RunId || ref.GetRequestId() != ids[1] || ref.GetEventType() != enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED {
				return fmt.Errorf("%s link: %v attempts=%q", name, link, ids)
			}
			h, err := fullLocalHistory(ctx, other, ns, run)
			if err != nil {
				return err
			}
			var got []string
			for _, e := range h.Events {
				if s := e.GetWorkflowExecutionSignaledEventAttributes(); s.GetSignalName() == name {
					got = append(got, s.RequestId)
				}
			}
			fmt.Printf("Signal attempts frontend=%s case=%s supplied=%t stable=%t events=%d\n", impl, name, supplied, ids[0] == ids[1], len(got))
			// Go clones indexed requests before defaulting. Rust retains its
			// existing retry protection even when search attributes are set.
			regenerated := !supplied && name == "indexed" && impl == cluster.Go
			want := 1
			if regenerated || ids[0] == "" {
				want = 2
			}
			if (ids[0] != ids[1]) != regenerated || len(got) != want || got[0] != ids[0] || got[want-1] != ids[1] {
				return fmt.Errorf("%s attempts=%q history=%q", name, ids, got)
			}
			local, err := fullLocalHistory(ctx, api, ns, run)
			if err != nil || !proto.Equal(local, h) {
				return fmt.Errorf("%s history differs: %v", name, err)
			}
		}
	}
	fmt.Printf("Signal retry frontend=%s losses=8 caller_ids=4\n", impl)
	return nil
}
