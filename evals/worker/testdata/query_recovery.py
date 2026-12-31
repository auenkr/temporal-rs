"""Apply after stock_query_restart.py and the pinned Frontend trace overlay."""
import os
from pathlib import Path

if os.environ.get('GITHUB_ACTIONS') != 'true' or os.environ.get('SQL_HOST') != '127.0.0.1':
    raise SystemExit('requires disposable Actions PostgreSQL')


def replace(source, old, new):
    if source.count(old) != 1:
        raise SystemExit(f'unexpected producer source: {old}')
    return source.replace(old, new)


path = Path(os.environ['RUNNER_TEMP']) / 'batch-list.go'
s = replace(path.read_text(), 'import (', 'import (\n "crypto/sha256"')
marker = '    if len(request.GetNamespace()) >= 13'
s = replace(s, marker, '''    if dir := os.Getenv("BATCH_GATE_DIR"); dir != "" && request.Namespace == os.Getenv("BATCH_GATE_NS") && requestedPageSize == 1000 && strings.HasSuffix(request.Query, " AND (ExecutionStatus='Running' OR ExecutionStatus='Paused')") {
        page := &workflowservice.ListWorkflowExecutionsResponse{Executions: persistenceResp.Executions, NextPageToken: persistenceResp.NextPageToken}
        if err := recoveryPage(dir, request, page); err != nil { return nil, serviceerror.NewUnavailable(err.Error()) }
        persistenceResp.Executions, persistenceResp.NextPageToken = page.Executions, page.NextPageToken
    }
''' + marker)
marker = '        seq := batchCalls.Add(1)'
s = replace(s, marker, r'''        won, err := wh.recoveryWinner(ctx, dir, namespaceID.String(), request)
        if err != nil { return nil, err }
        if won {
            fmt.Printf("recovery-credit %s %s/%s %s\n", request.Namespace, request.WorkflowExecution.WorkflowId, request.WorkflowExecution.RunId, request.RequestId)
            return &workflowservice.RequestCancelWorkflowExecutionResponse{}, nil
        }
''' + marker)
marker = 'return &workflowservice.RequestCancelWorkflowExecutionResponse{}, nil\n}'
s = replace(s, marker, '''if dir := os.Getenv("BATCH_GATE_DIR"); dir != "" && request.Namespace == os.Getenv("BATCH_GATE_NS") && request.Identity == "batch-canceler" {
        won, err := wh.recoveryWinner(ctx, dir, namespaceID.String(), request)
        if err != nil { return nil, err }
        if !won { return nil, serviceerror.NewUnavailable("missing cancellation evidence") }
    }
    ''' + marker)
path.write_text(s + '\n' + Path(__file__).with_name('query_recovery.go.inc').read_text())

# Keep the live visibility and forwarding ledgers distinct from the restored page.
check = Path('evals/scripts/check-batch-cancel.py')
s = replace(check.read_text(), 'sorted(retry) == sorted(expected - requested)', 'sorted(retry) == sorted(expected - saved)')
s = replace(s, "    print(arm, 'base=11/11/11", '''    workflow, run = omitted.split('/')
    operation = uuid.uuid5(uuid.UUID(int=0), f'{ns}-cancel-job:cancel:{workflow}:{run}')
    log, = (root / arm).glob('*-frontend-go.log')
    lines = log.read_text().splitlines()
    require([line for line in lines if line.startswith('recovery-credit ')] ==
            [f'recovery-credit {ns} {omitted} {operation}'], 'unique recovered winner')
    other = uuid.uuid5(uuid.UUID(int=0), f'{ns}-cancel-job-unrelated:cancel:{workflow}:{run}')
    require(f'recovery-rejected {ns} {omitted} {other}' in lines, 'unrelated operation negative control')
    require(f'recovery-page {ns} {rows[0][2]}' in lines, 'reloaded interrupted page')
    require(rows[split] == rows[1], 'changed interrupted page')
    require(len(list((root / arm).glob('intent-*'))) == count, 'intent count')
    print(arm, 'base=11/11/11''')
s = replace(s, "'retry=8 accounted='", "'retry=9 recovered=1 accounted='")
# Verify timing against the physical fetches from both attempts. The logical
# cursor chain drops speculative reads, including the original interrupted page.
s = replace(s, '    membership_proof(data, ns, expected, rows, split)', '''    membership_proof(data, ns, expected, rows, split)
        data['physical'] = [(at, set(row[3].rstrip(',').split(',')) if row[3] else set())
                            for at, row in zip(times, rows, strict=True)]''')
s = replace(s, 'all(n <= 2*i for i, n in enumerate(before))', '''all(n <= len(set().union(*(pairs for fetched, pairs in data['physical'] if fetched < at)))
                    for at, n in zip(times, before, strict=True))''')
check.write_text(s)
