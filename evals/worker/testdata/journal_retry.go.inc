// Observe real server retries before the relay permits database restoration.
for i, reason := range []string{"batch journal target retries exhausted", "batch journal unavailable during page recovery"} {
    want := int32(i+2)
    if err := poll(ctx, func() error {
        info, err := c.DescribeWorkflowExecution(ctx,job,"")
        if err != nil { return err }
        if len(info.PendingActivities)!=1 {return fmt.Errorf("missing pending activity for attempt %d",want)}
        a:=info.PendingActivities[0]
        f:=a.GetLastFailure()
        if a.Attempt!=want || a.State!=enum.PENDING_ACTIVITY_STATE_SCHEDULED || f.GetMessage()!=reason ||
            f.GetApplicationFailureInfo().GetType()!="BatchJournalUnavailable" || f.GetApplicationFailureInfo().GetNonRetryable() {
            return fmt.Errorf("waiting for scheduled attempt %d, got %v",want,a)
        }
        var point batchCheckpoint
        if err:=converter.GetDefaultDataConverter().FromPayloads(a.GetHeartbeatDetails(),&point);err!=nil{return err}
        if point.CurrentPage!=5 || point.SuccessCount!=10 || point.ErrorCount!=0 || point.TotalEstimate!=11 || len(point.PageToken)==0 {
            return fmt.Errorf("unexpected checkpoint: %+v",point)
        }
        point.Attempt=want
        point.Run=info.GetWorkflowExecutionInfo().GetExecution().GetRunId()
        desc,err:=svc.DescribeBatchOperation(ctx,&api.DescribeBatchOperationRequest{Namespace:ns,JobId:job})
        if err!=nil {return err}
        if desc.State!=enum.BATCH_OPERATION_STATE_RUNNING || desc.CompleteOperationCount!=10 || desc.FailureOperationCount!=0 || desc.TotalOperationCount!=11 {
            return fmt.Errorf("unexpected pending batch: %v",desc)
        }
        fmt.Printf("scheduled attempt=%d complete=10 failed=0 total=11 reason=%s\n",want,reason)
        return write(dir,fmt.Sprintf("retry-%d.json",want),point)
    }); err!=nil {return err}
}
