"""Runner-only changes to the pinned Go checkout for the sequential SQL test."""
import os
from pathlib import Path

if os.getenv('GITHUB_ACTIONS') != 'true' or os.getenv('SQL_HOST') != '127.0.0.1':
    raise SystemExit('requires isolated Actions fixture')


def replace(file, old, new):
    path = Path('go/service') / file
    source = path.read_text()
    if source.count(old) != 1:
        raise SystemExit(f'unexpected Go pin in {file}: {old}')
    path.write_text(source.replace(old, new))


# Leave the real service lifecycle, SDK options and both handlers intact.
service = 'worker/service.go'
for call in ['s.startScanner()', 's.startReplicator()', 's.workerManager.Start()',
             's.scanner.Stop()', 's.perNamespaceWorkerManager.Stop()', 's.workerManager.Stop()']:
    replace(service, '\t' + call + '\n', '\n')
replace(service, '''s.perNamespaceWorkerManager.Start(
		// TODO: get these from fx instead of passing through Start
		s.hostInfo,
		s.workerServiceResolver,
	)''', '')
processor = 'worker/parentclosepolicy/processor.go'
replace(processor, 'import (', '''import (
    "os"
    "strings"
    sdkclient "go.temporal.io/sdk/client"''')
replace(processor, 'svcClient := s.sdkClientFactory.GetSystemClient()', '''name := os.Getenv("TEMPORAL_WORKER_PARENT_CLOSE_NAMESPACE")
    if !strings.HasPrefix(name, "evals-parent-") { panic("missing disposable namespace") }
    svcClient := s.sdkClientFactory.NewClient(sdkclient.Options{Namespace:name})''')

# Lose exactly the first successful terminate reply after History commits.
handler = 'history/handler.go'
replace(handler, 'import (', 'import (\n    "strings"')
replace(handler, 'func (h *Handler) TerminateWorkflowExecution(', '''var lostParentReply atomic.Bool
func (h *Handler) TerminateWorkflowExecution(''')
replace(handler, '''resp, err := engine.TerminateWorkflowExecution(ctx, request)
	if err != nil {''', '''resp, err := engine.TerminateWorkflowExecution(ctx, request)
    if err == nil && request.ChildWorkflowOnly && strings.HasPrefix(request.TerminateRequest.Namespace, "evals-parent-") && request.TerminateRequest.Identity == "temporal-sys-parent-close-policy-workflow" && lostParentReply.CompareAndSwap(false,true) {
        return nil, serviceerror.NewInvalidArgument("synthetic lost parent reply")
    }
	if err != nil {''')

# Only the routing workflow adds a fail-closed checkpoint at the pinned
# History client's last boundary before creating the SDK signal.
if os.getenv('EVALS_SCENARIO') == 'parent_routing':
    client = 'worker/parentclosepolicy/client.go'
    replace(client, 'import (', '''import (
        "bytes"
        "encoding/json"
        "net/http"
        "os"
        "strings"
        "github.com/google/uuid"
        commonpb "go.temporal.io/api/common/v1"
        taskqueuepb "go.temporal.io/api/taskqueue/v1"
        ws "go.temporal.io/api/workflowservice/v1"
        "go.temporal.io/sdk/converter"
        "google.golang.org/protobuf/types/known/durationpb"
        "go.temporal.io/api/serviceerror"''')
    replace(client, 'signalCtx, cancel := context.WithTimeout(ctx, signalTimeout)', '''
    endpoint := os.Getenv("PARENT_GATE")
    var requestID string
    if !strings.HasPrefix(endpoint,"http://127.0.0.1:") || len(request.Executions)==0 || c.numWorkflows!=1 {
        return serviceerror.NewUnavailable("missing isolated parent gate")
    }
    payload, err := json.Marshal(request)
    if err != nil { return err }
    transport := &http.Client{Timeout:time.Second, CheckRedirect:func(*http.Request,[]*http.Request)error{return http.ErrUseLastResponse}}
    for {
        probe, err := http.NewRequestWithContext(ctx,http.MethodPost,endpoint,bytes.NewReader(payload))
        if err != nil { return serviceerror.NewUnavailable("invalid parent gate") }
        response,err:=transport.Do(probe)
        if err != nil { return serviceerror.NewUnavailable("parent gate offline") }
        response.Body.Close()
        if response.StatusCode==http.StatusAlreadyReported { return nil }
        if response.StatusCode==http.StatusNoContent {
            requestID=response.Header.Get("X-Parent-Request-Id")
            id,e:=uuid.Parse(requestID)
            if e!=nil || id==uuid.Nil || id.String()!=requestID {return serviceerror.NewUnavailable("invalid parent request ID")}
            switch response.Header.Get("X-Parent-Attempt") {
            case "1":
                fmt.Println("synthetic issued parent permit lost before send")
                return serviceerror.NewUnavailable("permit lost")
            case "2":
            default: return serviceerror.NewUnavailable("invalid parent attempt")
            }
            break
        }
        select {
        case <-ctx.Done():return serviceerror.NewUnavailable("parent handoff pending")
        case <-time.After(100*time.Millisecond):
        }
    }
    sdkClient := c.sdkClientFactory.NewClient(sdkclient.Options{Namespace:request.Executions[0].Namespace})
    defer sdkClient.Close()
    signalCtx, cancel := context.WithTimeout(ctx, signalTimeout)''')
    replace(client, '''sdkClient := c.sdkClientFactory.GetSystemClient()
	_, err := sdkClient.SignalWithStartWorkflow(signalCtx, workflowID, processorChannelName, request, workflowOptions, processorWFTypeName, nil)
	return err''', '''dc:=converter.GetDefaultDataConverter()
    input,err:=dc.ToPayloads(nil); if err!=nil{return err}
    signal,err:=dc.ToPayloads(request); if err!=nil{return err}
    _,err=sdkClient.WorkflowService().SignalWithStartWorkflowExecution(signalCtx,&ws.SignalWithStartWorkflowExecutionRequest{
        Namespace:request.Executions[0].Namespace,WorkflowId:workflowID,RequestId:requestID,
        WorkflowType:&commonpb.WorkflowType{Name:processorWFTypeName},TaskQueue:&taskqueuepb.TaskQueue{Name:workflowOptions.TaskQueue},
        WorkflowTaskTimeout:durationpb.New(workflowOptions.WorkflowTaskTimeout),WorkflowIdReusePolicy:enumspb.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
        Input:input,SignalName:processorChannelName,SignalInput:signal,Identity:"history-service",
    })
    if err == nil && os.Getenv("PARENT_DROP_ACK")=="1" {
        fmt.Println("synthetic lost parent signal acknowledgement")
        return serviceerror.NewUnavailable("synthetic lost parent signal acknowledgement")
    }
    return err''')
