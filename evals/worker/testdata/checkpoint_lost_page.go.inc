if blocked.Load() && id==fixture["original"] && len(r.NextPageToken)>0 {
    if !hit.Load() {
        // The SDK's response object stays empty. Only the offline checker
        // sees this successful response, never the continuation reader.
        private:=new(api.GetWorkflowExecutionHistoryResponse)
        if err:=invoke(ctx,method,req,private,cc,options...);err!=nil{return err}
        source:="rust"
        if os.Getenv("GO_READER")=="true" {source="go"}
        out:=filepath.Join(dir,source+"-status")
        raw,err:=protojson.Marshal(private.GetHistory());if err!=nil{return err}
        if err:=write(out,"lost.json",map[string]any{
            "run":id,"input":fmt.Sprintf("%x",sha256.Sum256(r.NextPageToken)),
            "history":json.RawMessage(raw),"hasMore":len(private.NextPageToken)>0,
        });err!=nil{return err}
        hit.Store(true)
    }
    // Do not allow an automatic SDK retry to consume the page locally.
    return status.Error(codes.Unavailable,"synthetic loss after successful History read")
}
