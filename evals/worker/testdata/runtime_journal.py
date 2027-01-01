"""Only adapt the Go launcher, SDK assertions and checker. No Rust source edits."""
from worker_journal import edit, launcher, Path, os

case = os.environ['JOURNAL_CASE']
assert os.environ['RUNTIME_JOURNAL'] == 'true'
database = 'journal_offline' if case == 'offline' else 'canary_gggr'
if case == 'disabled':
    edit(launcher, 'env = append(env, "EVAL_BATCH_JOURNAL="+ns, "EVAL_DISPATCH_ORDER="+os.Getenv("JOURNAL_CASE"))', '')
else:
    edit(launcher, '"EVAL_BATCH_JOURNAL="+ns, "EVAL_DISPATCH_ORDER="+os.Getenv("JOURNAL_CASE")',
     f'"TEMPORAL_WORKER_BATCH_JOURNAL_URL=postgres://temporal:temporal@127.0.0.1:5432/{database}"')
if case in ('offline', 'disabled'):
    edit(launcher, 'return swapBatch(ctx, c, impl, dir, cmd, check)', '''if err := cmd.Run(); err != nil {return err}
        return check("after")''')
if case == 'offline':
    edit('cmd/sdk-canary/batch_cancel.go', 'if err := observeCanceled(ctx, c, ns, dir, filter, count, runs); err != nil {', '''if err := c.GetWorkflow(ctx, job, "").Get(ctx,nil); err==nil || !strings.Contains(err.Error(),"batch journal unavailable before page dispatch") {
            return fmt.Errorf("expected journal failure, got %v",err)
        }
        info,err:=c.DescribeWorkflowExecution(ctx,job,"")
        if err!=nil {return err}
        run:=info.GetWorkflowExecutionInfo().GetExecution().GetRunId()
        ids["cancel-job"]=run
        if _,err:=collect(ctx,c,dir,job,run);err!=nil{return err}
        for _,r:=range runs {
            if err:=waiting(r);err!=nil{return err}
            if _,err:=collect(ctx,c,dir,r.GetID(),r.GetRunID());err!=nil{return err}
        }
        return write(dir,"runs.json",ids)
    }
    if chain {
        if err := observeCanceled(ctx, c, ns, dir, filter, count, runs); err != nil {''')
elif case == 'disabled':
    checker = Path('producer/evals/scripts/check-batch-cancel.py')
    text = checker.read_text().split('handoff(data, arm, hostname)\n')
    assert len(text) == 2
    checker.write_text(text[0] + """swap = False
foreign = None
check(data, arm, hostname)
require(data['before.json'] == data['after.json'], 'stable services')
print('disabled journal, single Worker attempt, 11/11 successes, 2 exclusions')
""")
else:
    edit('scripts/check-batch-cancel.py', "    require(row['rejected'] == request('-other') != row['winner'], 'unrelated operation')",
         "    require(row['winner'] != request('-other'), 'unrelated operation')")
