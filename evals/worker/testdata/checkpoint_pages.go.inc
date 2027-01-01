if id != fixture["original"] {
    if _,err:=collect(ctx,c,out,ns+"-"+name,id);err!=nil{return err}
    continue
}
if _,err:=collect(ctx,c,out,ns+"-"+name,fixture["replacement"]);err!=nil{return err}
req:=&api.GetWorkflowExecutionHistoryRequest{Namespace:ns,Execution:&common.WorkflowExecution{WorkflowId:ns+"-"+name,RunId:id},MaximumPageSize:1,HistoryEventFilterType:enum.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT}
full:=&history.History{}
ends:=[]int{}
for page:=1;page<=64;page++ {
    if page==2 {
        if len(req.NextPageToken)==0{return fmt.Errorf("missing continuation")}
        blocked.Store(true)
        short,stop:=context.WithTimeout(ctx,time.Second)
        _,err:=c.WorkflowService().GetWorkflowExecutionHistory(short,req)
        stop()
        if err==nil || !hit.Load(){return fmt.Errorf("continuation outage was not observed")}
        if err:=write(out,"unavailable.json",map[string]string{"run":id,"error":err.Error()});err!=nil{return err}
        raw,err:=protojson.Marshal(full);if err!=nil{return err}
        if err:=os.WriteFile(filepath.Join(out,"partial.json"),raw,0600);err!=nil{return err}
        blocked.Store(false)
    }
    resp,err:=c.WorkflowService().GetWorkflowExecutionHistory(ctx,req);if err!=nil{return err}
    for _,event:=range resp.GetHistory().GetEvents(){
        if event.EventId!=int64(len(full.Events)+1){return fmt.Errorf("noncontiguous history on page %d",page)}
        full.Events=append(full.Events,event)
    }
    ends=append(ends,len(full.Events))
    req.NextPageToken=resp.NextPageToken
    if len(req.NextPageToken)==0 {break}
}
if len(req.NextPageToken)>0 || !hit.Load(){return fmt.Errorf("missing or incomplete pagination")}
if err:=write(out,"ends.json",ends);err!=nil{return err}
raw,err:=protojson.Marshal(full);if err!=nil{return err}
if err:=os.WriteFile(filepath.Join(out,id+".json"),raw,0600);err!=nil{return err}
