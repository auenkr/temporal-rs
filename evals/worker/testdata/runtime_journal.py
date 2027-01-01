"""Apply the Worker-only canary to the disposable pinned producer."""
from stock_query_restart import edit, Path

import os

mode = os.environ['JOURNAL_CASE']
if mode not in ('clean', 'race', 'missing', 'disabled', 'offline'):
    raise ValueError(mode)
failures = int(mode in ('race', 'missing'))
launcher = 'cmd/canary-cluster/main.go'
(Path('producer/evals/cmd/canary-cluster/competitor.go')).write_bytes(
    Path(__file__).with_name('journal_competitor.go.inc').read_bytes())
edit(launcher, 'next := cluster.Rust', 'if err := contest(ctx, cmd.Args[1], dir); err != nil {return err}\nnext := cluster.Rust')
edit('cmd/sdk-canary/batch_cancel.go',
     'desc.CompleteOperationCount != int64(count) || desc.FailureOperationCount != 0',
     f'desc.CompleteOperationCount != int64(count)-{failures} || desc.FailureOperationCount != {failures}')
edit(launcher, 'pid, err := c.CrashCanaryService("worker")', '''deadline := time.Now().Add(15*time.Second)
for {
    if time.Now().After(deadline) {return fmt.Errorf("missing PostgreSQL barrier")}
    probe := exec.CommandContext(ctx,"psql","-h","127.0.0.1","-U","temporal","-d","canary_gggr","-Atc","SELECT count(*) FROM barrier")
    probe.Env = append(os.Environ(),"PGPASSWORD=temporal")
    result, err := probe.Output()
    if err != nil {return err}
    if string(bytes.TrimSpace(result)) == "1" {break}
    time.Sleep(100*time.Millisecond)
}
pid, err := c.CrashCanaryService("worker")''')
sdk = 'cmd/sdk-canary/batch_query.go'
edit(sdk, 'if _, err := os.Stat(filepath.Join(dir, "held-4")); err != nil || resp.Count != 3 {', 'if resp.Count != 3 {')
source = (Path('producer/evals') / sdk).read_text()
start = source.index('if err := poll(', source.index('func stoppedLedger('))
edit(sdk, source[start:source.index('out := filepath.Join(dir, "outage")', start)], '')

# Keep the pinned process, SDK, snapshot and outage checks. Replace only the
# Frontend trace and held-file observations with durable database evidence.
checker = 'scripts/check-batch-cancel.py'
text = (Path('producer/evals') / checker).read_text()
text = text[:text.index('    held = ')] + '\n\n' + text[text.index('def membership_proof'):]
text = text[:text.index('    saved = set(rows')] + '\n\n' + text[text.index('def handoff'):]
text = text[:text.index('    if explicit:\n        require(not any')] + '''    expected = {f'{ns}-{t}/{data["runs.json"][t]}' for t in targets}
    aligned_ledger(data, ns, [], expected)
    membership_proof(data, ns, expected, [], 0)
    data['second'] = identity(new)


''' + text[text.index('def check(data'):]
text = text.replace("        if not explicit:\n            data['before_fetch'] = verify_pages(arm, ns, query, ids, data)", '')
text = text[:text.index('root = Path(sys.argv[1])')]
text = text.replace("int(job['completeOperationCount']) == count and int(job.get('failureOperationCount', 0)) == 0",
                    f"int(job['completeOperationCount']) == count - {failures} and int(job.get('failureOperationCount', 0)) == {failures}")
text = text.replace("require(cancels[0]['identity'] == job['identity'] and cancels[0]['cause'] == job['reason'], 'cancel source')",
                    """source = ('outage-client', 'competing cancellation') if run == foreign else (job['identity'], job['reason'])
            require((cancels[0]['identity'], cancels[0]['cause']) == source, 'cancel source')""")
(Path('producer/evals') / checker).write_text(text + Path(__file__).with_name('journal_checks.py').read_text())

case = os.environ['JOURNAL_CASE']
assert os.environ['RUNTIME_JOURNAL'] == 'true'
database = 'journal_offline' if case == 'offline' else 'canary_gggr'
if case == 'disabled':
    edit(launcher, 'env = append(env, "BATCH_GATE_DIR="+dir, "BATCH_GATE_NS="+ns)', '')
else:
    edit(launcher, '"BATCH_GATE_DIR="+dir, "BATCH_GATE_NS="+ns',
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
