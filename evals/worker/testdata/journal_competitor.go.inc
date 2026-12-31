package main

import (
    "bytes"
    "context"
    "encoding/json"
    "fmt"
    "os"
    "os/exec"
    "path/filepath"
    "time"

    "github.com/google/uuid"
    common "go.temporal.io/api/common/v1"
    enum "go.temporal.io/api/enums/v1"
    api "go.temporal.io/api/workflowservice/v1"
    "google.golang.org/grpc"
    "google.golang.org/grpc/codes"
    "google.golang.org/grpc/credentials/insecure"
    "google.golang.org/grpc/status"
)

// Called only after the old process has been reaped and outage snapshots saved.
func contest(ctx context.Context, ns, dir string) error {
    mode := os.Getenv("JOURNAL_CASE")
    if mode == "clean" {return nil}
    ctx,cancel := context.WithTimeout(ctx,60*time.Second)
    defer cancel()
    sql := func(query string) ([]byte,error) {
        cmd := exec.CommandContext(ctx,"psql","-XAt","-v","ON_ERROR_STOP=1","-h","127.0.0.1","-U","temporal","-d","canary_gggr","-c",query)
        cmd.Env=append(os.Environ(),"PGPASSWORD=temporal")
        return cmd.Output()
    }
    if mode == "missing" {
        removed,err := sql(`WITH gone AS (DELETE FROM intent WHERE target=(SELECT members::json->0->>1 FROM selection WHERE page=1) AND confirmed RETURNING *) SELECT row_to_json(gone) FROM gone`)
        if err!=nil{return err}
        return os.WriteFile(filepath.Join(dir,"removed.json"),removed,0600)
    }
    dispatch := mode=="client-first" || mode=="worker-first"
    if !dispatch && mode!="race" {return fmt.Errorf("unknown case %q",mode)}
    members,err := sql(`SELECT members FROM selection WHERE page=1 AND attempt=1`)
    if err!=nil{return err}
    var pair [][]string
    if json.Unmarshal(members,&pair)!=nil || len(pair)!=2 {return fmt.Errorf("missing interrupted page")}
    conn,err:=grpc.NewClient("127.0.0.1:7233",grpc.WithTransportCredentials(insecure.NewCredentials()))
    if err!=nil{return err}
    defer conn.Close()
    svc:=api.NewWorkflowServiceClient(conn)
    var calls []map[string]string
    if dispatch {pair=pair[1:]}
    for i,x:=range pair {
        id:=uuid.NewSHA1(uuid.Nil,[]byte(ns+"-cancel-job-other:cancel:"+x[0]+":"+x[1])).String()
        if uuid.Validate(x[1])!=nil {return fmt.Errorf("invalid run")}
        mark:=func(stage string) error {
            _,err:=sql(fmt.Sprintf(`INSERT INTO dispatch_trace(target,stage,request) VALUES('%s','%s','%s')`,x[1],stage,id))
            return err
        }
        wait:=func(stage string) error {
            for {
                rows,err:=sql(fmt.Sprintf(`SELECT count(*) FROM dispatch_trace WHERE target='%s' AND stage='%s'`,x[1],stage))
                if err!=nil{return err}
                if string(bytes.TrimSpace(rows))=="1" {return nil}
                time.Sleep(50*time.Millisecond)
            }
        }
        closed:=func() error {
            for {
                info,err:=svc.DescribeWorkflowExecution(ctx,&api.DescribeWorkflowExecutionRequest{Namespace:ns,Execution:&common.WorkflowExecution{WorkflowId:x[0],RunId:x[1]}})
                if err!=nil{return err}
                if info.GetWorkflowExecutionInfo().GetStatus()==enum.WORKFLOW_EXECUTION_STATUS_CANCELED {return nil}
                time.Sleep(25*time.Millisecond)
            }
        }
        if dispatch {
            if err:=wait("unowned");err!=nil{return err}
            if err:=mark("client-ready");err!=nil{return err}
            if mode=="worker-first" {
                if err:=wait("worker-ok");err!=nil{return err}
                if err:=closed();err!=nil{return err}
            }
            if err:=mark("client-send");err!=nil{return err}
        }
        _,err:=svc.RequestCancelWorkflowExecution(ctx,&api.RequestCancelWorkflowExecutionRequest{
            Namespace:ns,WorkflowExecution:&common.WorkflowExecution{WorkflowId:x[0],RunId:x[1]},
            Identity:"outage-client",Reason:"competing cancellation",RequestId:id,
        })
        if dispatch {
            if err!=nil{return err}
            if err:=closed();err!=nil{return err}
            if err:=mark("client-ok");err!=nil{return err}
        }
        if (i==1 && err!=nil) || (i==0 && err!=nil && status.Code(err)!=codes.NotFound && status.Code(err)!=codes.FailedPrecondition && status.Code(err)!=codes.AlreadyExists) {return err}
        calls=append(calls,map[string]string{"workflow":x[0],"target":x[1],"request":id,"status":status.Code(err).String()})
    }
    raw,err:=json.Marshal(calls)
    if err!=nil{return err}
    return os.WriteFile(filepath.Join(dir,"competitor.json"),raw,0600)
}
