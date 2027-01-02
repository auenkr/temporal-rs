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
