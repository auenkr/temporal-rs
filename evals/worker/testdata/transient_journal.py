"""Adapt the pinned single-attempt canary for an isolated journal outage."""
import os
from pathlib import Path

phase = os.environ['OUTAGE']
assert phase in ('intent', 'outcome', 'competitor')
assert os.environ['JOURNAL_CASE'] == 'disabled'
from runtime_journal import edit, launcher

edit(launcher, '"LOG_LEVEL=info",', '''"LOG_LEVEL=debug",
    "TEMPORAL_WORKER_BATCH_JOURNAL_URL=postgres://temporal:temporal@127.0.0.1:55432/journal_test?sslmode=disable",''')
checker = 'scripts/check-batch-cancel.py'
if phase == 'competitor':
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
edit(checker, "print('disabled journal, single Worker attempt, 11/11 successes, 2 exclusions')",
     Path(__file__).with_name('transient_checks.py.inc').read_text())
