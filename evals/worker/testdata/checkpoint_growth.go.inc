
func growing(ctx context.Context,c client.Client,ns,dir,source,phase string)error{
    out:=filepath.Join(dir,"growing-"+source)
    wid:=ns+"-growth-"+source
    queue:="growth-"+source
    if phase=="setup" {if err:=os.Mkdir(out,0700);err!=nil{return err}}
    runPath:=filepath.Join(out,"original")
    raw,err:=os.ReadFile(runPath);if err!=nil && phase!="setup"{return err}
    id:=string(raw)
    if phase=="setup" || phase=="grow" {
        if os.Getenv("READ_TERMINAL")!=""{return fmt.Errorf("reader cannot stage growth")}
        w:=worker.New(c,queue,worker.Options{})
        w.RegisterWorkflow(BatchTarget)
        if err:=w.Start();err!=nil{return err};defer w.Stop()
        if phase=="grow" {
            _,err:=c.WorkflowService().RequestCancelWorkflowExecution(ctx,&api.RequestCancelWorkflowExecutionRequest{
                Namespace:ns,WorkflowExecution:&common.WorkflowExecution{WorkflowId:wid,RunId:id},
                Identity:"competing-client",Reason:"external cancellation",RequestId:uuid.NewString()})
            if err!=nil{return err}
            if err:=poll(ctx,func()error{
                d,err:=c.DescribeWorkflowExecution(ctx,wid,id);if err!=nil{return err}
                if d.WorkflowExecutionInfo.Status!=enum.WORKFLOW_EXECUTION_STATUS_CANCELED{return fmt.Errorf("waiting for closure")};return nil
            });err!=nil{return err}
            runPath=filepath.Join(out,"replacement")
        }
        r,err:=c.ExecuteWorkflow(ctx,client.StartWorkflowOptions{ID:wid,TaskQueue:queue,WorkflowExecutionTimeout:4*time.Minute,WorkflowIDReusePolicy:enum.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE},BatchTarget)
        if err!=nil{return err}
        if err:=poll(ctx,func()error{_,err:=c.QueryWorkflow(ctx,wid,r.GetRunID(),"state");return err});err!=nil{return err}
        return os.WriteFile(runPath,[]byte(r.GetRunID()),0600)
    }
    if os.Getenv("READ_TERMINAL")!="true"{return fmt.Errorf("unfenced reader")}
    req:=&api.GetWorkflowExecutionHistoryRequest{Namespace:ns,Execution:&common.WorkflowExecution{WorkflowId:wid,RunId:id},MaximumPageSize:1,HistoryEventFilterType:enum.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT}
    save:=func(name string,h *history.History)error{
        raw,err:=protojson.Marshal(h);if err!=nil{return err}
        return os.WriteFile(filepath.Join(out,name+".json"),raw,0600)
    }
    cursor:=filepath.Join(out,".cursor")
    get:=c.WorkflowService().GetWorkflowExecutionHistory
    if phase=="prefix" {
        if _,err:=collect(ctx,c,out,wid,id);err!=nil{return err}
        first,err:=get(ctx,req);if err!=nil{return err}
        if len(first.NextPageToken)==0{return fmt.Errorf("running history had no continuation")}
        if err:=save("prefix",first.History);err!=nil{return err}
        req.NextPageToken=first.NextPageToken
        if err:=os.WriteFile(cursor,first.NextPageToken,0600);err!=nil{return err}
        if err:=write(out,"issued.json",fmt.Sprintf("%x",sha256.Sum256(first.NextPageToken)));err!=nil{return err}
        // The interceptor retains a private copy and withholds the response.
        short,stop:=context.WithTimeout(ctx,2*time.Second);defer stop()
        if _,err:=get(short,req);err==nil{return fmt.Errorf("growth page unexpectedly delivered")}
        return nil
    }
    req.NextPageToken,err=os.ReadFile(cursor);if err!=nil{return err}
    if len(req.NextPageToken)==0{return fmt.Errorf("empty growth token")}
    if err:=write(out,phase+"-token.json",fmt.Sprintf("%x",sha256.Sum256(req.NextPageToken)));err!=nil{return err}
    if phase=="resume" {if err:=os.Remove(cursor);err!=nil{return err}}
    prefix,err:=os.ReadFile(filepath.Join(out,"prefix.json"));if err!=nil{return err}
    h:=&history.History{};if err:=protojson.Unmarshal(prefix,h);err!=nil{return err}
    ends:=[]int{len(h.Events)}
    for len(req.NextPageToken)>0 {
        if len(ends)>64{return fmt.Errorf("unbounded growth pagination")}
        page,err:=get(ctx,req);if err!=nil{return err}
        for _,e:=range page.GetHistory().GetEvents(){
            if e.EventId!=int64(len(h.Events)+1){return fmt.Errorf("event gap or duplicate")}
            h.Events=append(h.Events,e)
        }
        ends=append(ends,len(h.Events));req.NextPageToken=page.NextPageToken
    }
    if err:=save(phase,h);err!=nil{return err}
    if err:=write(out,phase+"-ends.json",ends);err!=nil{return err}
    fresh:=filepath.Join(out,phase+"-fresh");if err:=os.Mkdir(fresh,0700);err!=nil{return err}
    replacement,err:=os.ReadFile(filepath.Join(out,"replacement"));if err!=nil{return err}
    for _,run:=range []string{id,string(replacement)}{
        if _,err:=collect(ctx,c,fresh,wid,run);err!=nil{return err}
    }
    return nil
}
