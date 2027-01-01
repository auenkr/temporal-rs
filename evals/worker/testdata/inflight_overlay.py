"""Build-only Go Frontend gate for a single isolated canary namespace."""
import json
import os
from pathlib import Path

assert os.environ['GITHUB_ACTIONS'] == 'true' and os.environ['SQL_HOST'] == '127.0.0.1'
tmp = Path(os.environ['RUNNER_TEMP'])
source = Path('go/service/frontend/workflow_handler.go').resolve()
text = source.read_text().replace('import (', 'import (\n "os"', 1)
call = '_, err = wh.historyClient.RequestCancelWorkflowExecution(ctx,'
reply = 'return &workflowservice.RequestCancelWorkflowExecutionResponse{}, nil'
assert text.count(call) == text.count(reply) == 1
before = r'''
    var held string
    var dropDir, dropName string
    var key string
    if dir := os.Getenv("FLIGHT_DIR"); dir != "" && request.Namespace == os.Getenv("FLIGHT_NS") {
        key = request.WorkflowExecution.GetWorkflowId()+"/"+request.WorkflowExecution.GetRunId()+" "+request.GetRequestId()
        if replayDir := flightReplay(dir,key,request.GetIdentity(),request.GetReason()); replayDir != "" {
            name := fmt.Sprintf("retry-%d",flightRetries.Add(1))
            if os.Getenv("LOSS_WINDOW")=="true" && !flightOpen(replayDir+"/window-closed") {
                dropDir,dropName=replayDir,name
                if err:=flightMark(replayDir,"attempt-"+name,key);err!=nil{return nil,err}
            } else if err:=flightWait(ctx,replayDir,name,"retry-permit",key);err!=nil{return nil,err}
            if flightOpen(replayDir+"/claims.launch") || flightOpen(replayDir+"/reaped.json") {
                return nil,serviceerror.NewUnavailable("source no longer admitted")
            }
        } else {
        seq := flightCalls.Add(1)
        if request.Identity != "batch-canceler" || seq > 11 ||
            (seq > 4 && !flightOpen(dir+"/claims.launch")) || (seq > 8 && !flightOpen(dir+"/second/claims.launch")) {
            _ = os.WriteFile(dir+"/unexpected-flight", []byte(key), 0600)
            return nil, serviceerror.NewUnavailable("canary admission closed")
        }
        if err := os.WriteFile(fmt.Sprintf("%s/dispatch-%d",dir,seq), []byte(key),0600); err != nil {return nil,err}
        if seq == 4 || seq == 8 {
            held = dir
            if seq == 8 {held += "/second"}
            if err:=flightWait(ctx,held,"admitted","forward",key);err!=nil{return nil,err}
        }
        }
    }
'''
after = r'''
    if held != "" {
        if os.Getenv("LOSE_REPLY") == "true" {
            if err:=flightMark(held,"lost",key);err!=nil{return nil,err}
            return nil,serviceerror.NewUnavailable("fixture discarded committed cancellation reply")
        }
        if err:=flightWait(ctx,held,"committed","reply",key);err!=nil{return nil,err}
    }
'''
# Suppress even a duplicate's error response before normal error handling.
boundary = text.index('if err != nil {', text.index(call), text.index(reply))
text = text[:boundary] + r'''
    if dropDir != "" {
        if markErr:=flightMark(dropDir,"discarded-"+dropName,key);markErr!=nil{return nil,markErr}
        return nil,serviceerror.NewUnavailable("fixture discarded retry response")
    }
''' + text[boundary:]
text = text.replace(call, before + call).replace(reply, after + reply) + r'''
var flightCalls atomic.Int64
var flightRetries atomic.Int64
func flightReplay(dir,key,identity,reason string) string {
    if os.Getenv("LOSE_REPLY") != "true" || identity!="batch-canceler" || reason!="scoped cancellation" {return ""}
    switch flightCalls.Load() {
    case 4:
    case 8: dir+="/second"
    default: return ""
    }
    original,err:=os.ReadFile(dir+"/lost")
    if err!=nil || string(original)!=key || flightOpen(dir+"/claims.launch") {return ""}
    return dir
}
func flightOpen(path string) bool { _,err:=os.Stat(path); return err==nil }
func flightMark(dir,stage,key string) error {
    if err:=os.WriteFile(dir+"/"+stage+".tmp",[]byte(key),0600);err!=nil{return err}
    return os.Rename(dir+"/"+stage+".tmp",dir+"/"+stage)
}
func flightWait(ctx context.Context,dir,stage,permit,key string) error {
    if err:=flightMark(dir,stage,key);err!=nil{return err}
    deadline:=time.After(12*time.Second)
    for !flightOpen(dir+"/"+permit) {
        select {
        case <-ctx.Done(): return ctx.Err()
        case <-deadline: return serviceerror.NewUnavailable("flight permit timeout")
        case <-time.After(5*time.Millisecond):
        }
    }
    return nil
}
'''
dest = tmp / 'flight.go'
dest.write_text(text)
(tmp / 'flight.json').write_text(json.dumps({'Replace': {str(source): str(dest)}}))
