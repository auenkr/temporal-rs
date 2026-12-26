package scenarios

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// The overlay observes successful responses outside History's server interceptors.
// Require exactly one committed response withheld and one successful replay.
func checkStartReplies(path, method, workflow, supplied, run string, started bool) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	var ids []string
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 6 {
			return "", fmt.Errorf("malformed History reply %q", line)
		}
		if fields[0] != method || fields[1] != workflow {
			continue
		}
		fmt.Printf("History reply %s\n", line)
		if fields[3] != run || fields[4] != fmt.Sprint(started) || fields[5] != fmt.Sprint(len(ids) > 0) {
			return "", fmt.Errorf("unexpected History reply %q", line)
		}
		ids = append(ids, fields[2])
	}
	if len(ids) != 2 || ids[0] != ids[1] || (supplied != "" && ids[0] != supplied) {
		return "", fmt.Errorf("%s reply IDs %v, supplied %q", method, ids, supplied)
	}
	_, err = uuid.Parse(ids[0])
	return ids[0], err
}

func FrontendStartLost(path string) Scenario {
	return Scenario{Name: "frontend_start_lost", Once: true, Run: func(ctx context.Context, e *Env) error {
		ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
		defer cancel()
		conn, err := grpc.NewClient("127.0.0.1:7233", grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		api := workflowservice.NewWorkflowServiceClient(conn)
		ns, err := api.DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: e.Namespace})
		if err != nil {
			return err
		}
		queue := &taskqueuepb.TaskQueue{Name: "unpolled-" + uuid.NewString()}
		kind := &commonpb.WorkflowType{Name: "lost-history-reply"}
		seen := make(map[string]bool)
		for _, explicit := range []bool{false, true} {
			nextID := func() string {
				if explicit {
					return uuid.NewString()
				}
				return ""
			}
			workflow := "evals-lost-" + uuid.NewString()
			startID := nextID()
			callbacks := []*commonpb.Callback{{Variant: &commonpb.Callback_Nexus_{Nexus: &commonpb.Callback_Nexus{Url: "http://127.0.0.1:18988/lost"}}}}
			first, err := api.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
				Namespace: e.Namespace, WorkflowId: workflow, TaskQueue: queue, WorkflowType: kind, RequestId: startID, CompletionCallbacks: callbacks,
			})
			if err != nil || !first.GetStarted() || first.GetRunId() == "" {
				return fmt.Errorf("start after loss %v %v", first, err)
			}
			id, err := checkStartReplies(path, "StartWorkflowExecution", workflow, startID, first.RunId, true)
			if err != nil || seen[id] {
				return fmt.Errorf("start ID %q: %v", id, err)
			}
			seen[id] = true
			run := e.Client.GetWorkflow(ctx, workflow, first.RunId)
			if err := inspectRegistration(ctx, ns.GetNamespaceInfo().GetId(), run, id, callbacks); err != nil {
				return err
			}
			for _, fresh := range []bool{false, true} {
				if fresh {
					workflow = "evals-lost-" + uuid.NewString()
				}
				signalID := nextID()
				resp, err := api.SignalWithStartWorkflowExecution(ctx, &workflowservice.SignalWithStartWorkflowExecutionRequest{
					Namespace: e.Namespace, WorkflowId: workflow, TaskQueue: queue, WorkflowType: kind, RequestId: signalID, SignalName: "probe",
				})
				if err != nil || resp.GetRunId() == "" || resp.GetStarted() != fresh || (!fresh && resp.RunId != first.RunId) {
					return fmt.Errorf("signal after loss fresh=%t %v %v", fresh, resp, err)
				}
				id, err := checkStartReplies(path, "SignalWithStartWorkflowExecution", workflow, signalID, resp.RunId, fresh)
				if err != nil || seen[id] {
					return fmt.Errorf("signal ID %q: %v", id, err)
				}
				seen[id] = true
				run := e.Client.GetWorkflow(ctx, workflow, resp.RunId)
				if err := e.wantEvents(ctx, run, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, 1); err != nil {
					return err
				}
				if err := e.wantEvents(ctx, run, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED, 1); err != nil {
					return err
				}
			}
		}
		return nil
	}}
}
