package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	updatepb "go.temporal.io/api/update/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	callbackpb "go.temporal.io/server/chasm/lib/callback/gen/callbackpb/v1"
)

func updateCallbackHandoff(ctx context.Context, env *Env, ns, next string, early bool) error {
	run, err := env.start(ctx, blockedUpdateWorkflow)
	if err != nil {
		return err
	}
	id, requestID := uuid.NewString(), uuid.NewString()
	var deliveries atomic.Int32
	delivered := make(chan error, 1)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(writer http.ResponseWriter, req *http.Request) {
		attempt := deliveries.Add(1)
		var err error
		link := req.Header.Get("Nexus-Link")
		if early {
			var failure struct {
				Message string
				Details struct {
					Source                 string
					ApplicationFailureInfo struct {
						Type         string
						NonRetryable bool
					}
				}
			}
			err = json.NewDecoder(req.Body).Decode(&failure)
			info := failure.Details.ApplicationFailureInfo
			if err == nil && (req.Header.Get("Nexus-Operation-State") != "failed" || failure.Message != "Workflow Update failed because the Workflow completed before the Update completed." || failure.Details.Source != "Server" || info.Type != "AcceptedUpdateCompletedWorkflow" || !info.NonRetryable || req.Header.Get("Nexus-Operation-Close-Time") == "") {
				err = fmt.Errorf("unexpected closure failure %+v headers %v", failure, req.Header)
			}
		} else {
			var value int
			err = json.NewDecoder(req.Body).Decode(&value)
			if err == nil && (value != 2 || req.Header.Get("Nexus-Operation-State") != "succeeded") {
				err = fmt.Errorf("unexpected update result %d", value)
			}
		}
		if err == nil && (req.Method != http.MethodPost || req.URL.Path != "/"+id || !strings.Contains(link, requestID) || !strings.Contains(link, run.GetRunID())) {
			err = fmt.Errorf("unexpected update delivery %s link=%s", req.URL.Path, link)
		}
		if attempt == 1 {
			delivered <- err
		}
		writer.WriteHeader(http.StatusOK)
	}))
	server.Listener.Close()
	server.Listener, err = net.Listen("tcp", "127.0.0.1:18988")
	if err != nil {
		return err
	}
	server.Start()
	defer server.Close()
	args, err := converter.GetDefaultDataConverter().ToPayloads(2)
	if err != nil {
		return err
	}
	service := env.Client.WorkflowService()
	request := &workflowservice.UpdateWorkflowExecutionRequest{
		Namespace:         env.Namespace,
		WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()},
		WaitPolicy:        &updatepb.WaitPolicy{LifecycleStage: enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED},
		Request: &updatepb.Request{
			Meta:      &updatepb.Meta{UpdateId: id},
			RequestId: requestID,
			Input:     &updatepb.Input{Name: addUpdate, Args: args},
			CompletionCallbacks: []*commonpb.Callback{{Variant: &commonpb.Callback_Nexus_{
				Nexus: &commonpb.Callback_Nexus{Url: server.URL + "/" + id},
			}}},
		},
	}
	for pass := 0; pass < 2; pass++ {
		response, err := service.UpdateWorkflowExecution(ctx, request)
		if err != nil {
			return fmt.Errorf("registration pass %d: %w", pass, err)
		}
		if response.GetStage() != enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED || deliveries.Load() != 0 {
			return fmt.Errorf("registration pass %d: stage %v deliveries %d", pass, response.GetStage(), deliveries.Load())
		}
		if err := inspectUpdateCallback(ctx, ns, run, requestID, false); err != nil {
			return err
		}
		if pass == 0 {
			if err := env.Cluster.SwapHistory(ctx, next); err != nil {
				return err
			}
			pending := pendingUpdate{run: run, options: client.UpdateWorkflowOptions{
				WorkflowID: run.GetID(), RunID: run.GetRunID(), UpdateID: id,
			}}
			if err := pending.acceptedAfterTakeover(ctx, env); err != nil {
				return err
			}
		}
	}
	signal := "release"
	if early {
		signal = finishSignal
	}
	if err := env.Client.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), signal, nil); err != nil {
		return err
	}
	select {
	case err := <-delivered:
		if err != nil {
			return err
		}
	case <-time.After(25 * time.Second):
		return fmt.Errorf("missing delivery for update %s run %s", id, run.GetRunID())
	}
	if err := eventually(ctx, 10*time.Second, func() error {
		return inspectUpdateCallback(ctx, ns, run, requestID, true)
	}); err != nil {
		return err
	}
	if early {
		if err := wantResult(ctx, run, 0); err != nil {
			return err
		}
		if err := env.wantEvents(ctx, run, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED, 0); err != nil {
			return err
		}
		fmt.Printf("verified early closure callback on %s run=%s\n", next, run.GetRunID())
		return equal("early closure deliveries", deliveries.Load(), int32(1))
	}
	if err := retryCompletedUpdate(ctx, env, run, id); err != nil {
		return err
	}
	if err := env.Client.SignalWorkflow(ctx, run.GetID(), run.GetRunID(), finishSignal, nil); err != nil {
		return err
	}
	if err := wantResult(ctx, run, 2); err != nil {
		return err
	}
	for _, kind := range []enumspb.EventType{enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED} {
		if err := env.wantEvents(ctx, run, kind, 1); err != nil {
			return err
		}
	}
	if err := inspectUpdateCallback(ctx, ns, run, requestID, true); err != nil {
		return err
	}
	fmt.Printf("verified update callback on %s History run=%s request=%s deliveries=%d\n", next, run.GetRunID(), requestID, deliveries.Load())
	return equal("update callback deliveries", deliveries.Load(), int32(1))
}

func inspectUpdateCallback(ctx context.Context, ns string, run client.WorkflowRun, requestID string, terminal bool) error {
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-v", "ON_ERROR_STOP=1",
		"-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"),
		"-d", os.Getenv("DBNAME"), "-v", "ns="+ns, "-v", "wid="+run.GetID(), "-v", "rid="+run.GetRunID())
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stdin = strings.NewReader(`SELECT encode(data,'hex') FROM chasm_node_maps
WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid' AND run_id=uuid_send(:'rid'::uuid)
AND convert_from(chasm_path,'UTF8') LIKE 'Updates%$Callbacks#%';`)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("inspect update callback: %w (%s)", err, out)
	}
	rows := strings.Fields(string(out))
	if len(rows) != 1 {
		return fmt.Errorf("expected one update callback, found %d", len(rows))
	}
	state, err := decodeCallback(rows[0])
	if err != nil {
		return err
	}
	if state.GetRequestId() != requestID {
		return fmt.Errorf("unexpected callback request ID %s", state.GetRequestId())
	}
	if terminal {
		return verifySuccess(state, 1)
	}
	if state.GetStatus() != callbackpb.CALLBACK_STATUS_STANDBY || state.GetAttempt() != 0 {
		return fmt.Errorf("expected standby callback, got %v", state)
	}
	return nil
}
