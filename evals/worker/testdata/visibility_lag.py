"""Delay real PostgreSQL visibility writes on a private Actions cluster."""
from repeated_handoff import edit, launcher, query, Path
import os

change = os.environ['MEMBERSHIP_CHANGE']
assert change in ('lag-replace','lag-new','lag-stable')
# SHARE conflicts with the visibility writer's RowExclusiveLock but permits
# ordinary SELECTs. Never install a trigger or change the server binaries.
edit(launcher,'"bytes"','"bytes"\n"bufio"')
edit(launcher,'if err := os.WriteFile(filepath.Join(dir, prefix+"reaped.json")', '''
    db:="canary_visibility_"+filepath.Base(dir)
    if db!="canary_visibility_gggg" && db!="canary_visibility_gggr" {return fmt.Errorf("unexpected database")}
    lockCtx, cancelLock:=context.WithTimeout(ctx,18*time.Second)
    defer cancelLock()
    sql:=func()*exec.Cmd{
        proc:=exec.CommandContext(lockCtx,"psql","-XqAt","-v","ON_ERROR_STOP=1","-h","127.0.0.1","-U","temporal","-d",db)
        proc.Stderr=os.Stderr
        return proc
    }
    locker:=sql()
    input,err:=locker.StdinPipe();if err!=nil{return err}
    output,err:=locker.StdoutPipe();if err!=nil{return err}
    if err:=locker.Start();err!=nil{return err}
    fmt.Fprintln(input,"BEGIN; SET LOCAL lock_timeout='2s'; SET LOCAL idle_in_transaction_session_timeout='15s'; LOCK TABLE executions_visibility IN SHARE MODE; SELECT pg_backend_pid();")
    var backend int
    if _,err:=fmt.Fscanln(bufio.NewReader(output),&backend);err!=nil || backend<=0{return fmt.Errorf("visibility barrier unavailable: %v",err)}
    release:=func()error{
        fmt.Fprintln(input,"ROLLBACK;")
        input.Close()
        if err:=locker.Wait();err!=nil{return err}
        cancelLock()
        return os.WriteFile(filepath.Join(dir,prefix+"released.json"),[]byte(fmt.Sprint(time.Now().UnixNano())),0600)
    }
    if err := os.WriteFile(filepath.Join(dir, prefix+"reaped.json")''')
if change=='lag-stable':
    edit(launcher,'next := cluster.Rust','if err:=release();err!=nil{return err}\nnext := cluster.Rust')
else:
    edit(launcher,'select {\n        case err:=<-done: return err', '''probe:=sql()
        probe.Stdin=bytes.NewBufferString(fmt.Sprintf("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND %d=ANY(pg_blocking_pids(pid));",backend))
        result,err:=probe.Output();if err!=nil{return err}
        var blocked int
        if _,err:=fmt.Sscan(string(result),&blocked);err!=nil || blocked<1{return fmt.Errorf("missing blocked visibility writer: %s",result)}
        if err:=os.WriteFile(filepath.Join(dir,"blocked.json"),bytes.TrimSpace(result),0600);err!=nil{return err}
        if err:=release();err!=nil{return err}
        select {
        case err:=<-done: return err''')
    if change=='lag-new':
        edit('cmd/sdk-canary/batch_cancel.go','query = "WorkflowId IN ("', '''literals=append(literals,"'"+prefix+"target-12'")
            query = "WorkflowId IN ("''')
    edit(query,'var added client.WorkflowRun', '''var added client.WorkflowRun
            id:=ns+"-target-12"
            if os.Getenv("MEMBERSHIP_CHANGE")=="lag-replace" {
                target:=runs[0];id=target.GetID()
                if err:=c.SignalWorkflow(ctx,id,target.GetRunID(),"finish","independent");err!=nil{return err}
                var result string
                if err:=target.Get(ctx,&result);err!=nil || result!="independent" {return fmt.Errorf("unexpected finish %q: %v",result,err)}
            }
            added,err=c.ExecuteWorkflow(ctx,client.StartWorkflowOptions{ID:id,TaskQueue:"sdk-canary",WorkflowExecutionTimeout:4*time.Minute},BatchTarget)
            if err!=nil{return err}
            infoAdded,err:=c.DescribeWorkflowExecution(ctx,id,added.GetRunID())
            if err!=nil || infoAdded.GetWorkflowExecutionInfo().GetStatus()!=enum.WORKFLOW_EXECUTION_STATUS_RUNNING{return fmt.Errorf("missing new run: %v",err)}
            if err:=write(dir,"added.json",id+"/"+added.GetRunID());err!=nil{return err}
            if err:=write(dir,"committed.json",time.Now().UnixNano());err!=nil{return err}''')
    edit(query,'after:=filepath.Join(dir,"after-refusal")','''if err:=poll(ctx,func()error{_,err:=os.Stat(filepath.Join(dir,"released.json"));return err});err!=nil{return err}
            catchup,cancelCatchup:=context.WithTimeout(ctx,10*time.Second);defer cancelCatchup()
            if err:=poll(catchup,func()error{
                resp,err:=c.CountWorkflow(catchup,&api.CountWorkflowExecutionsRequest{Namespace:ns,Query:query})
                if err!=nil{return err};if resp.Count!=12{return fmt.Errorf("visibility still stale: %d",resp.Count)};return nil
            });err!=nil{return err}
            if err:=write(dir,"caught.json",time.Now().UnixNano());err!=nil{return err}
            if err:=membershipSnapshot(ctx,c,ns,dir,query,"fresh");err!=nil{return err}
            after:=filepath.Join(dir,"after-refusal")''')
