"""Run the scheduled mixed arms against unmodified server builds."""
from runtime_journal import edit, launcher, Path, os

scenario = os.environ['MIXED_CASE']
assert scenario in ('go-source', 'rust-source', 'rust-boundary')
assert os.environ['CANARY_BATCH_RESTART'] == 'false'
query = 'cmd/sdk-canary/batch_query.go'
batch = 'cmd/sdk-canary/batch_cancel.go'
checker = 'scripts/check-batch-cancel.py'
if scenario == 'go-source':
    # Stock Go has no journal trigger. Kill on the first public 2/3 sample
    # and reject the run unless the outage ledger proves the exact boundary.
    path = Path('producer/evals') / launcher
    text = path.read_text()
    edit(launcher, text[text.index('deadline := time.Now().Add(15*time.Second)'):text.index('pid, err := c.CrashCanaryService')], '')
    edit(launcher, '5432/canary_gggr', '5432/canary_gggg')
    edit('cmd/sdk-canary/main.go', 'time.After(500 * time.Millisecond)', 'time.After(75 * time.Millisecond)')
    edit(query, 'pending = false', 'pending = false\n            return nil')
    path = Path('producer/evals') / batch
    tail = path.read_text().split('if err := c.GetWorkflow(ctx, job, "").Get(ctx, nil); err != nil {', 1)
    assert len(tail) == 2
    path.write_text(tail[0] +  '''if err := c.GetWorkflow(ctx, job, "").Get(ctx,nil); err == nil || !strings.Contains(err.Error(),"missing or mismatched first-dispatch page") {
        return fmt.Errorf("expected missing selection failure: %v",err)
    }
    desc,err:=svc.DescribeBatchOperation(ctx,&api.DescribeBatchOperationRequest{Namespace:ns,JobId:job})
    if err!=nil{return err}
    if desc.State!=enum.BATCH_OPERATION_STATE_FAILED || desc.JobId!=job || desc.Query!=query || desc.CompleteOperationCount!=0 || desc.FailureOperationCount!=0 || desc.TotalOperationCount!=0 {return fmt.Errorf("unexpected failed Describe: %v",desc)}
    raw,err:=protojson.Marshal(desc)
    if err!=nil{return err}
    if err:=os.WriteFile(filepath.Join(dir,"batch.json"),raw,0600);err!=nil{return err}
    jobInfo,err:=c.DescribeWorkflowExecution(ctx,job,"")
    if err!=nil{return err}
    ids["cancel-job"]=jobInfo.GetWorkflowExecutionInfo().GetExecution().GetRunId()
    for name,id:=range ids {
        if _,err:=collect(ctx,c,dir,prefix+name,id);err!=nil{return err}
    }
    if err:=write(dir,"runs.json",ids);err!=nil{return err}
    return membershipSnapshot(ctx,c,ns,dir,filter,"final")
}

''')
    for unused in ('"go.temporal.io/sdk/temporal"', '"google.golang.org/protobuf/proto"'):
        edit(batch, unused, '')
    edit(checker, "('final', expected)", "('final', requested)")
else:
    # Keep the original public SDK result assertion. A strict count mismatch
    # still fails the job after the launcher saves all evidence.
    if scenario == 'rust-boundary':
        edit(launcher, 'if batchQuery && !capped {', 'if batchQuery {')
        edit(launcher, 'TEMPORAL_WORKER_BATCH_PAGE_SIZE=2', 'TEMPORAL_WORKER_BATCH_PAGE_SIZE=1')
        edit(query, 'p.SuccessCount != 2*p.CurrentPage', 'p.SuccessCount != p.CurrentPage')
        edit(query, 'if resp.Count != 3 {', 'if resp.Count != 3 || point.SuccessCount != 3 {')
        edit(query, 'saved, observed := 2, 2', 'saved, observed := 3, 2')
        edit(checker, '(2, 3) if membership', '(3, 3) if membership')
        edit(checker, "== 2*p['CurrentPage']", "== p['CurrentPage']")

path = Path('producer/evals') / checker
text = path.read_text().split('root = Path(sys.argv[1])')[0]
path.write_text(text + Path(__file__).with_name('mixed_checks.py.inc').read_text())
