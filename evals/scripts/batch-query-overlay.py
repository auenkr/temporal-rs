"""Observe successful ListWorkflowExecutions exchanges on the pinned Go Frontend."""
import json
import os
from pathlib import Path
import sys

tmp = Path(sys.argv[1])
source = Path('go/service/frontend/workflow_handler.go').resolve()
text = source.read_text()
start = text.index('func (wh *WorkflowHandler) ListWorkflowExecutions(')
end = text.index('\n}', start)
method = text[start:end]
signature, body = method.split('\n', 1)
marker = 'return &workflowservice.ListWorkflowExecutionsResponse{'
if body.count(marker) != 1:
    raise ValueError('unexpected list implementation')
observe = r'''
    if len(request.GetNamespace()) >= 13 && request.GetNamespace()[:13] == "evals-canary-" {
        var pairs string
        for _, row := range persistenceResp.Executions {
            pairs += row.GetExecution().GetWorkflowId()+"/"+row.GetExecution().GetRunId()+","
        }
        if requestedPageSize == 1000 && req.PageSize == 2 {
            fmt.Printf("batch-at %s %x %d in=%x\n", request.GetNamespace(), request.GetQuery(), batchRequestAt, request.GetNextPageToken())
            fmt.Printf("batch-cap %s %x %d %d %x %x %s\n", request.GetNamespace(), request.GetQuery(), requestedPageSize, req.PageSize, request.GetNextPageToken(), persistenceResp.NextPageToken, pairs)
        }
        fmt.Printf("batch-page %s %x %d %x %x %s\n", request.GetNamespace(), request.GetQuery(), requestedPageSize, request.GetNextPageToken(), persistenceResp.NextPageToken, pairs)
    }
'''
replacement = signature + '\n batchRequestAt := time.Now().UnixNano()\n requestedPageSize := request.GetPageSize()\n' + body.replace(marker, observe + marker)
dest = tmp / 'batch-list.go'
text = text[:start] + replacement + text[end:]
if os.getenv('CANARY_BATCH_ALIGNED') == 'true':
    text = text.replace('import (', 'import (\n "os"', 1)
    gate = r'''
    if dir := os.Getenv("BATCH_GATE_DIR"); dir != "" && request.Namespace == os.Getenv("BATCH_GATE_NS") &&
        strings.HasPrefix(request.Namespace, "evals-canary-") && request.Identity == "batch-canceler" {
        seq := batchCalls.Add(1)
        key := request.WorkflowExecution.GetWorkflowId()+"/"+request.WorkflowExecution.GetRunId()
        _, stopped := os.Stat(dir+"/stopped.json")
        if seq > 2 && stopped != nil {
            suffix := fmt.Sprint(seq)
            if err := os.WriteFile(dir+"/held-"+suffix, []byte(key), 0600); err != nil { return nil, err }
            // This path never falls through to History, even after replacement.
            select {
            case <-ctx.Done():
                if err := os.WriteFile(dir+"/aborted-"+suffix, []byte(key), 0600); err != nil { return nil, err }
                return nil, ctx.Err()
            case <-time.After(30*time.Second):
                return nil, serviceerror.NewUnavailable("batch gate timed out")
            }
        }
        fmt.Printf("batch-forward %s %d %s %d\n", request.Namespace, seq, key, time.Now().UnixNano())
    }
'''
    if os.getenv('CANARY_BATCH_EXPLICIT_SWAP') == 'true' or os.getenv('CANARY_BATCH_MEMBERSHIP') == 'true':
        gate = gate.replace('seq > 2', 'seq > 3').replace(
            'batch-forward %s %d %s %d', 'batch-forward %s %d %s %d %s').replace(
            'key, time.Now().UnixNano())', 'key, time.Now().UnixNano(), request.GetRequestId())')
    hook = '_, err = wh.historyClient.RequestCancelWorkflowExecution(ctx,'
    if text.count(hook) != 1:
        raise ValueError('unexpected cancellation handler')
    text = text.replace(hook, gate + hook) + '\nvar batchCalls atomic.Int64\n'
dest.write_text(text)
(tmp / 'batch-list.json').write_text(json.dumps({'Replace': {str(source): str(dest)}}))
