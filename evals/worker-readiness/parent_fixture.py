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
        "go.temporal.io/api/serviceerror"''')
    replace(client, 'signalCtx, cancel := context.WithTimeout(ctx, signalTimeout)', '''
    endpoint := os.Getenv("PARENT_GATE")
    if !strings.HasPrefix(endpoint,"http://127.0.0.1:") || len(request.Executions)==0 {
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
        if response.StatusCode==http.StatusNoContent { break }
        select {
        case <-ctx.Done():return serviceerror.NewUnavailable("parent handoff pending")
        case <-time.After(100*time.Millisecond):
        }
    }
    sdkClient := c.sdkClientFactory.NewClient(sdkclient.Options{Namespace:request.Executions[0].Namespace})
    defer sdkClient.Close()
    signalCtx, cancel := context.WithTimeout(ctx, signalTimeout)''')
    replace(client, '''sdkClient := c.sdkClientFactory.GetSystemClient()
	_, err := sdkClient.SignalWithStartWorkflow''', '''_, err = sdkClient.SignalWithStartWorkflow''')
    replace(client, '''processorWFTypeName, nil)
	return err''', '''processorWFTypeName, nil)
    if err == nil && os.Getenv("PARENT_DROP_ACK")=="1" {
        fmt.Println("synthetic lost parent signal acknowledgement")
        return serviceerror.NewUnavailable("synthetic lost parent signal acknowledgement")
    }
    return err''')
