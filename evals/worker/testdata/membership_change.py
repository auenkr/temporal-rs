"""Change real query membership while the first Worker is fenced."""
import os
from multipage_handoff import edit, query, checker
from repeated_handoff import launcher, Path

change = os.environ['MEMBERSHIP_CHANGE']
if change == 'lag-stable':
    import visibility_lag
    raise SystemExit(0)
if change == 'stable':
    if os.getenv("DELAY_SOURCE_EXIT") == "true":
        import delayed_source
    raise SystemExit(0)
assert change in ('finish','reuse','replace','lag-new','lag-replace')
edit(launcher,'cmd.Env = append(cmd.Env, "CANARY_BATCH_SWAP=true")',
     'cmd.Env = append(cmd.Env, "CANARY_BATCH_SWAP=true", "MEMBERSHIP_CHANGE="+os.Getenv("MEMBERSHIP_CHANGE"))')
edit(launcher,'if err:=guard.Run();err!=nil{return fmt.Errorf("handoff refused: %w",err)}', '''if err:=guard.Run();err!=nil {
        exit,ok:=err.(*exec.ExitError)
        if !ok || exit.ExitCode()!=42 || prefix!="" {return fmt.Errorf("unexpected guard error: %w",err)}
        select {
        case err:=<-done: return err
        case <-time.After(20*time.Second): return fmt.Errorf("post-refusal SDK timeout")
        }
    } else {return fmt.Errorf("accepted changed membership")}
''')
# After the kernel-confirmed reap, close an untouched target or reuse the ID
# of a canceled target. The latter is newer than the cursor's sort key.
edit(query,'stopped, err := readCheckpoint(ctx, c, ns, count)', '''var added client.WorkflowRun
            if os.Getenv("MEMBERSHIP_CHANGE")=="finish" {
                target:=runs[0]
                if err:=c.SignalWorkflow(ctx,target.GetID(),target.GetRunID(),"finish","independent");err!=nil{return err}
                var result string
                if err:=target.Get(ctx,&result);err!=nil || result!="independent" {return fmt.Errorf("unexpected finish %q: %v",result,err)}
            }else if os.Getenv("MEMBERSHIP_CHANGE")=="reuse" {
                target:=runs[10]
                if _,err:=c.DescribeWorkflowExecution(ctx,target.GetID(),target.GetRunID());err!=nil{return err}
                added,err=c.ExecuteWorkflow(ctx,client.StartWorkflowOptions{ID:target.GetID(),TaskQueue:"sdk-canary",WorkflowExecutionTimeout:4*time.Minute},BatchTarget)
                if err!=nil{return err}
                if added.GetRunID()==target.GetRunID(){return fmt.Errorf("run ID reused")}
                if err:=write(dir,"added.json",added.GetID()+"/"+added.GetRunID());err!=nil{return err}
            }
            stopped, err := readCheckpoint(ctx, c, ns, count)''')
edit(query,'round++; pending = round<=2','''if err:=poll(ctx,func()error{_,err:=os.Stat(filepath.Join(dir,"refusal.json"));return err});err!=nil{return err}
            after:=filepath.Join(dir,"after-refusal")
            if err:=os.Mkdir(after,0700);err!=nil{return err}
            if err:=stoppedLedger(ctx,c,after,runs,4);err!=nil{return err}
            if added!=nil {if _,err:=collect(ctx,c,after,added.GetID(),added.GetRunID());err!=nil{return err}}
            return nil''')
edit('cmd/sdk-canary/batch_cancel.go','if err := c.GetWorkflow(ctx, job, "").Get(ctx, nil); err != nil {', '''if os.Getenv("MEMBERSHIP_CHANGE")!="" {return write(dir,"runs.json",ids)}
    if err := c.GetWorkflow(ctx, job, "").Get(ctx, nil); err != nil {''')
path=Path('producer/evals')/checker
path.write_text(path.read_text().split('root = Path(sys.argv[1])')[0]+Path(__file__).with_name('membership_checks.py.inc').read_text())

if change == 'replace':
    # Retain real pre-change observations so the stale-read probe is independent
    # of visibility indexing speed. Repeat the uncursored scan after ID reuse.
    edit(query,'info,err:=c.WorkflowService().DescribeNamespace', '''target:=runs[0]
            if err:=c.SignalWorkflow(ctx,target.GetID(),target.GetRunID(),"finish","independent");err!=nil{return err}
            var result string
            if err:=target.Get(ctx,&result);err!=nil || result!="independent" {return fmt.Errorf("unexpected finish %q: %v",result,err)}
            added,err=c.ExecuteWorkflow(ctx,client.StartWorkflowOptions{ID:target.GetID(),TaskQueue:"sdk-canary",WorkflowExecutionTimeout:4*time.Minute},BatchTarget)
            if err!=nil{return err}
            if added.GetRunID()==target.GetRunID(){return fmt.Errorf("run ID reused")}
            if err:=write(dir,"added.json",added.GetID()+"/"+added.GetRunID());err!=nil{return err}
            if err:=membershipSnapshot(ctx,c,ns,dir,query,"fresh");err!=nil{return err}
            info,err:=c.WorkflowService().DescribeNamespace''')

if change in ('lag-new','lag-replace'):
    import visibility_lag

if change == 'lag-replace' and os.environ['ARM'] == 'gggg':
    # One processor, burst one. Leave room for a throttled heartbeat and
    # visibility indexing between completions four and five. This is pacing,
    # never a fence. Keep every checkpoint, ledger and refusal assertion.
    edit('cmd/sdk-canary/batch_cancel.go', 'request.MaxOperationsPerSecond = 1.34',
         'request.MaxOperationsPerSecond = 0.085')
    # Once partial.json requests a kill the operation is irreversible. Stop
    # only the outer retry loop, leaving the SDK and nested waits their ctx.
    edit(query, 'err := poll(ctx, func() error {\n\t\tresp, err := c.CountWorkflow(ctx, &api.CountWorkflowExecutionsRequest{Namespace: ns, Query: filter})',
         '''observe, stopObserving := context.WithCancel(ctx)
    defer stopObserving()
    err := poll(observe, func() error {
        resp, err := c.CountWorkflow(ctx, &api.CountWorkflowExecutionsRequest{Namespace: ns, Query: filter})''')
    edit(query, 'if err := write(dir, "partial.json", point);', '''stopObserving()
            fmt.Printf("requesting source stop page=%d saved=%d visible=%d at=%d\\n",point.CurrentPage,point.SuccessCount,point.Visible,time.Now().UnixNano())
            if err := write(dir, "partial.json", point);''')
