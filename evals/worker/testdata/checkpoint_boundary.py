"""Isolated Actions instrumentation for exact protobuf sizes and list counts."""
import os
from pathlib import Path

from transient_journal import edit

size = int(os.environ['CHECKPOINT_BYTES'])
assert size in (1048575, 1048576, 1048577)
assert os.environ['RECOVERY'] == 'page' and os.environ['OUTAGE'] in ('before', 'after')
batch = 'cmd/sdk-canary/batch_cancel.go'
if size <= 1048576:
    edit(batch, 'var point struct { batchCheckpoint; PendingSelection map[string]any }', '''
        wire,err:=proto.Marshal(a.GetHeartbeatDetails())
        if err!=nil{return err}
        if len(wire)!=SIZE {return fmt.Errorf("stored checkpoint size %d, expected SIZE",len(wire))}
        fmt.Printf("attempt=%d stored checkpoint bytes=%d\\n",want,len(wire))
        var point struct { batchCheckpoint; PendingSelection map[string]any }'''.replace('SIZE',str(size)))
else:
    # The failed terminal job has no stats memo. Check the four effects directly.
    path = Path('producer/evals') / batch
    source = path.read_text()
    source = source[:source.index('// Observe real server retries')]
    path.write_text(source + '''
        if err:=c.GetWorkflow(ctx,job,"").Get(ctx,nil); err==nil || !strings.Contains(err.Error(),"batch page save checkpoint is 1048577 bytes, limit is 1048576 bytes") {
            return fmt.Errorf("unexpected oversized outcome: %v",err)
        }
        desc,err:=svc.DescribeBatchOperation(ctx,&api.DescribeBatchOperationRequest{Namespace:ns,JobId:job})
        if err!=nil{return err}
        if desc.State!=enum.BATCH_OPERATION_STATE_FAILED || desc.JobId!=job || desc.Query!=query || desc.CompleteOperationCount!=0 || desc.FailureOperationCount!=0 || desc.TotalOperationCount!=0 {return fmt.Errorf("unexpected terminal counts: %v",desc)}
        raw,err:=protojson.Marshal(desc)
        if err!=nil{return err}
        if err:=os.WriteFile(filepath.Join(dir,"batch.json"),raw,0600);err!=nil{return err}
        info,err:=c.DescribeWorkflowExecution(ctx,job,"")
        if err!=nil{return err}
        ids["cancel-job"]=info.GetWorkflowExecutionInfo().GetExecution().GetRunId()
        if err:=poll(ctx,func() error {
            visible,err:=c.CountWorkflow(ctx,&api.CountWorkflowExecutionsRequest{Namespace:ns,Query:"("+filter+") AND ExecutionStatus = 'Canceled'"})
            if err!=nil{return err}
            if visible.Count!=4{return fmt.Errorf("expected four visible cancellations, got %d",visible.Count)}
            return nil
        });err!=nil{return err}
        for name,id:=range ids {
            if _,err:=collect(ctx,c,dir,prefix+name,id);err!=nil{return err}
        }
        return write(dir,"runs.json",ids)
    }
    return fmt.Errorf("expected chained batch")
}
''')
    for unused in ('"go.temporal.io/sdk/temporal"', '"google.golang.org/protobuf/proto"', '"go.temporal.io/sdk/converter"'):
        edit(batch, unused, '')
