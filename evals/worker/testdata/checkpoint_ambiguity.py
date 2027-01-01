"""Stage conflicting evidence, then run two fenced, read-only SDK clients."""
from checkpoint_status import edit
from pathlib import Path
import os

# Set up only after capturing the original four effects. Never infer a run
# from visibility order. Use the exact SDK handles from fixture creation.
edit('cmd/sdk-canary/batch_cancel.go', 'return write(dir,"runs.json",ids)', '''
        var closed,open client.WorkflowRun
        for _,r:=range runs[:count] {
            info,err:=c.DescribeWorkflowExecution(ctx,r.GetID(),r.GetRunID());if err!=nil{return err}
            switch info.WorkflowExecutionInfo.Status {
            case enum.WORKFLOW_EXECUTION_STATUS_CANCELED: closed=r
            case enum.WORKFLOW_EXECUTION_STATUS_RUNNING: open=r
            }
        }
        if closed==nil || open==nil{return fmt.Errorf("missing fixture runs")}
        foreign:=uuid.NewString()
        _,err=svc.RequestCancelWorkflowExecution(ctx,&api.RequestCancelWorkflowExecutionRequest{
            Namespace:ns,WorkflowExecution:&common.WorkflowExecution{WorkflowId:open.GetID(),RunId:open.GetRunID()},
            Identity:"competing-client",Reason:"external cancellation",RequestId:foreign})
        if err!=nil{return err}
        if err:=poll(ctx,func() error {
            d,err:=c.DescribeWorkflowExecution(ctx,open.GetID(),open.GetRunID());if err!=nil{return err}
            if d.WorkflowExecutionInfo.Status!=enum.WORKFLOW_EXECUTION_STATUS_CANCELED{return fmt.Errorf("waiting for competitor")}
            return nil
        });err!=nil{return err}
        fresh,err:=c.ExecuteWorkflow(ctx,client.StartWorkflowOptions{ID:closed.GetID(),TaskQueue:"sdk-canary",WorkflowExecutionTimeout:4*time.Minute,WorkflowIDReusePolicy:enum.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE},BatchTarget)
        if err!=nil{return err}
        if err:=poll(ctx,func() error{return waiting(fresh)});err!=nil{return err}
        if err:=write(dir,"fixture.json",map[string]string{"name":strings.TrimPrefix(closed.GetID(),prefix),"original":closed.GetRunID(),"replacement":fresh.GetRunID(),"external":open.GetRunID(),"request":foreign});err!=nil{return err}
        return write(dir,"runs.json",ids)''')
launcher = 'cmd/canary-cluster/main.go'
edit(launcher, 'if err:=c.SwapQuotaFrontend(ctx,cluster.Rust);err!=nil{return err}', '''
        first:=exec.CommandContext(ctx,"../bin/sdk-canary",ns,dir)
        first.Env=[]string{"GITHUB_ACTIONS=true","READ_TERMINAL=true","GO_READER=true"}
        first.Stdout,first.Stderr=os.Stdout,os.Stderr
        if err:=first.Run();err!=nil{return err}
        if err:=c.SwapQuotaFrontend(ctx,cluster.Rust);err!=nil{return err}''')
main = 'cmd/sdk-canary/main.go'
edit(main, '"go.temporal.io/sdk/client"', '''"go.temporal.io/sdk/client"
    "google.golang.org/grpc"
    "google.golang.org/grpc/codes"
    "google.golang.org/grpc/status"
    "sync/atomic"''')
edit(main, 'c, err := client.DialContext(ctx, opts)', '''
    var fixture map[string]string
    var blocked,hit atomic.Bool
    if os.Getenv("READ_TERMINAL")=="true" {
        raw,err:=os.ReadFile(filepath.Join(dir,"fixture.json"));if err!=nil{return err}
        if err:=json.Unmarshal(raw,&fixture);err!=nil{return err}
        opts.ConnectionOptions.DialOptions=[]grpc.DialOption{grpc.WithChainUnaryInterceptor(func(ctx context.Context,method string,req,resp any,cc *grpc.ClientConn,invoke grpc.UnaryInvoker,options ...grpc.CallOption)error{
            switch r:=req.(type){
            case *api.GetWorkflowExecutionHistoryRequest:
                id:=r.GetExecution().GetRunId()
                if id==""{panic("unscoped read")}
                if blocked.Load() && id==fixture["original"] {hit.Store(true);return status.Error(codes.Unavailable,"synthetic target history outage")}
            case *api.GetSystemInfoRequest,*api.DescribeBatchOperationRequest:
            default: panic("unexpected reader RPC: "+method)
            }
            return invoke(ctx,method,req,resp,cc,options...)
        })}
    }
    c, err := client.DialContext(ctx, opts)''')
edit(main, 'out:=filepath.Join(dir,"rust-status")', '''out:=filepath.Join(dir,"rust-status")
        if os.Getenv("GO_READER")=="true"{out=filepath.Join(dir,"go-status")}''')
if os.environ.get('PAGED_HISTORY') == 'true':
    edit(main, '"go.temporal.io/sdk/client"', '"go.temporal.io/sdk/client"\n    common "go.temporal.io/api/common/v1"')
    edit(main, 'if blocked.Load() && id==fixture["original"]', 'if blocked.Load() && id==fixture["original"] && len(r.NextPageToken)>0')
    edit(main, 'if _,err:=collect(ctx,c,out,ns+"-"+name,id);err!=nil{return err}',
         Path(__file__).with_name('checkpoint_pages.go.inc').read_text())
else:
    edit(main, 'if _,err:=collect(ctx,c,out,ns+"-"+name,id);err!=nil{return err}\n        }', '''
            if id==fixture["original"] {
                blocked.Store(true)
                short,stop:=context.WithTimeout(ctx,time.Second)
                _,err:=collect(short,c,out,ns+"-"+name,id);stop()
                if err==nil || !hit.Load(){return fmt.Errorf("history outage was not observed")}
                if err:=write(out,"unavailable.json",map[string]string{"run":id,"error":err.Error()});err!=nil{return err}
                continue
            }
            if _,err:=collect(ctx,c,out,ns+"-"+name,id);err!=nil{return err}
        }
        if _,err:=collect(ctx,c,out,ns+"-"+fixture["name"],fixture["replacement"]);err!=nil{return err}
        blocked.Store(false)
        if _,err:=collect(ctx,c,out,ns+"-"+fixture["name"],fixture["original"]);err!=nil{return err}
        ''')
