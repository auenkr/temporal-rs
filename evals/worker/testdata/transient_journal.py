"""Adapt the pinned single-attempt canary for an isolated journal outage."""
import os
from pathlib import Path

phase = os.environ['OUTAGE']
page = os.environ.get('RECOVERY') == 'page'
assert phase in (('before', 'after', 'before-competitor', 'after-competitor') if page else ('intent', 'outcome', 'competitor'))
assert os.environ['JOURNAL_CASE'] == 'disabled'
from runtime_journal import edit, launcher

edit(launcher, '"LOG_LEVEL=info",', '''"LOG_LEVEL=debug",
    "TEMPORAL_WORKER_BATCH_JOURNAL_URL=postgres://temporal:temporal@127.0.0.1:55432/journal_test?sslmode=disable",''')
checker = 'scripts/check-batch-cancel.py'
if phase.endswith('competitor'):
    batch = 'cmd/sdk-canary/batch_cancel.go'
    edit(batch, 'desc.CompleteOperationCount != int64(count)-0 || desc.FailureOperationCount != 0',
         'desc.CompleteOperationCount != int64(count)-1 || desc.FailureOperationCount != 1')
    edit(batch, 'if err := observeCanceled(ctx, c, ns, dir, filter, count, runs); err != nil {', '''
        path := filepath.Join(dir, "outage-target")
        if err := poll(ctx, func() error { _, err := os.Stat(path); return err }); err != nil { return err }
        raw,err:=os.ReadFile(path)
        if err!=nil {return err}
        for _,r:=range runs[:count] {
            if r.GetRunID()!=string(raw) {continue}
            id:=uuid.NewSHA1(uuid.Nil,[]byte(job+"-other:cancel:"+r.GetID()+":"+r.GetRunID())).String()
            _,err:=svc.RequestCancelWorkflowExecution(ctx,&api.RequestCancelWorkflowExecutionRequest{
                Namespace:ns,WorkflowExecution:&common.WorkflowExecution{WorkflowId:r.GetID(),RunId:r.GetRunID()},
                Identity:"outage-client", Reason:"competing cancellation",RequestId:id,
            })
            if err!=nil {return err}
            if err:=os.WriteFile(filepath.Join(dir,"outage-winner"),[]byte(id),0600);err!=nil{return err}
        }
        if err := observeCanceled(ctx, c, ns, dir, filter, count, runs); err != nil {''')
    edit(checker, "int(job['completeOperationCount']) == count - 0 and int(job.get('failureOperationCount', 0)) == 0",
         "int(job['completeOperationCount']) == count - 1 and int(job.get('failureOperationCount', 0)) == 1")
    edit(checker, 'foreign = None', "foreign = (root / arm / 'outage-target').read_text()")
if page or os.environ.get('RECOVERY') == 'activity':
    # Wait for History to schedule each retry, without changing the job policy.
    edit('cmd/sdk-canary/main.go', 'context.WithTimeout(ctx, 40*time.Second)',
         'context.WithTimeout(ctx, 150*time.Second)')
    edit('cmd/sdk-canary/batch_cancel.go', '"go.temporal.io/sdk/client"',
         '"go.temporal.io/sdk/client"\n    "go.temporal.io/sdk/converter"')
    marker = 'if err := observeCanceled(ctx, c, ns, dir, filter, count, runs); err != nil {'
    retry = Path(__file__).with_name('journal_retry.go.inc').read_text()
    if page:
        retry = retry.replace('batch journal target retries exhausted', 'batch journal page save interrupted')
        retry = retry.replace('point.CurrentPage!=5', 'point.CurrentPage!=2').replace('!=10', '!=4').replace('complete=10', 'complete=4')
        retry = retry.replace('var point batchCheckpoint', 'var point struct { batchCheckpoint; PendingSelection map[string]any }')
    edit('cmd/sdk-canary/batch_cancel.go', marker, retry + marker)
    edit(checker, "activity['attempt'] == (2 if swap else 1)", "activity['attempt'] == 3")
edit(checker, "print('disabled journal, single Worker attempt, 11/11 successes, 2 exclusions')",
     Path(__file__).with_name('transient_checks.py.inc').read_text())
