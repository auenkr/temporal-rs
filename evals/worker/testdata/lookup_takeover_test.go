package main

import (
    "context"
    "fmt"
    "os"
    "os/exec"
    "path/filepath"
    "strings"
    "testing"
    "time"

    "github.com/auenkr/temporal-rs/evals/internal/cluster"
    "github.com/stretchr/testify/require"
    enums "go.temporal.io/api/enums/v1"
    "go.temporal.io/sdk/client"
    "go.temporal.io/sdk/converter"
    "go.temporal.io/sdk/worker"
    "go.temporal.io/sdk/workflow"
    "go.temporal.io/server/common/config"
    "go.temporal.io/server/common/log"
    "go.temporal.io/server/common/metrics"
    "go.temporal.io/server/common/persistence"
    "go.temporal.io/server/common/persistence/serialization"
    "go.temporal.io/server/common/persistence/sql"
    "go.temporal.io/server/common/resolver"
    deletion "go.temporal.io/server/service/worker/deletenamespace"
)

func TestGoLookupProcess(t *testing.T) {
    if os.Getenv("LOOKUP_CHILD")!="1" { t.Skip("subprocess only") }
    require.Equal(t,"true",os.Getenv("GITHUB_ACTIONS"))
    require.Equal(t,"worker_replay",os.Getenv("DBNAME"))
    ns,mode:=os.Getenv("LOOKUP_NAMESPACE"),os.Getenv("LOOKUP_MODE")
    require.True(t,strings.HasPrefix(ns,"evals-"))
    require.Contains(t,[]string{"id","name","protected"},mode)
    serializer:=serialization.NewSerializer()
    logger:=log.NewNoopLogger()
    factory:=sql.NewFactory(config.SQL{PluginName:"postgres12",DatabaseName:"worker_replay",ConnectProtocol:"tcp",ConnectAddr:"127.0.0.1:5432",User:"temporal",Password:"temporal",MaxConns:3,MaxIdleConns:1},resolver.NewNoopResolver(),"active",logger,metrics.NoopMetricsHandler,serializer)
    defer factory.Close()
    store,err:=factory.NewMetadataStore()
    require.NoError(t,err)
    manager:=persistence.NewMetadataManagerImpl(store,serializer,logger,"active")
    probe:=deletion.NewLookupProbe(manager,ns,mode=="protected")
    probe.OnCall=func(label string){
        block:=label=="ValidateProtectedNamespacesActivity" && os.Getenv("LOOKUP_BLOCK")=="1"
        if block {label="blocked"}
        file,err:=os.OpenFile(os.Getenv("LOOKUP_CALLS"),os.O_APPEND|os.O_CREATE|os.O_WRONLY,0600)
        if err!=nil {panic(err)}
        if _,err=fmt.Fprintln(file,label);err!=nil{panic(err)}
        if err=file.Close();err!=nil{panic(err)}
        if block {<-t.Context().Done()}
    }
    cli,err:=client.Dial(client.Options{HostPort:cluster.FrontendAddress,Namespace:ns})
    require.NoError(t,err)
    defer cli.Close()
    w:=worker.New(cli,"evals-lookup-"+mode,worker.Options{LocalActivityWorkerOnly:true,Identity:fmt.Sprintf("go-lookup-%d",os.Getpid())})
    w.RegisterWorkflowWithOptions(probe.Prefix,workflow.RegisterOptions{Name:"LookupReplayProbe"})
    probe.Register(w)
    require.NoError(t,w.Start())
    defer w.Stop()
    <-t.Context().Done()
}

type lookupOwner struct{
    cmd *exec.Cmd
    identity,path string
}

func startLookupOwner(t *testing.T,ctx context.Context,impl,mode,ns,id,block string) *lookupOwner {
    t.Helper()
    var cmd *exec.Cmd
    if impl=="go" {
        cmd=exec.CommandContext(ctx,os.Args[0],"-test.run=^TestGoLookupProcess$","-test.v")
    }else{
        require.Equal(t,"rust",impl)
        cmd=exec.CommandContext(ctx,os.Getenv("RUST_LOOKUP_PRODUCER"),"--ignored","--exact","produce_lookup_history","--nocapture")
    }
    path:=filepath.Join(os.Getenv("RESULTS"),mode+"-"+impl+".calls")
    cmd.Env=append(os.Environ(),"LOOKUP_CHILD=1","LOOKUP_MODE="+mode,"LOOKUP_NAMESPACE="+ns,"LOOKUP_ID="+id,"LOOKUP_CALLS="+path,"LOOKUP_BLOCK="+block)
    cmd.Stdout,cmd.Stderr=os.Stdout,os.Stderr
    require.NoError(t,cmd.Start())
    owner:=&lookupOwner{cmd:cmd,identity:fmt.Sprintf("%s-lookup-%d",impl,cmd.Process.Pid),path:path}
    t.Cleanup(func(){if cmd.ProcessState==nil{_=cmd.Process.Kill();_=cmd.Wait()}})
    return owner
}

func (owner *lookupOwner) calls(t *testing.T) []string {
    t.Helper()
    data,err:=os.ReadFile(owner.path)
    require.NoError(t,err)
    return strings.Fields(string(data))
}

func (owner *lookupOwner) interrupt(t *testing.T,ctx context.Context,cli client.Client,run client.WorkflowRun){
    t.Helper()
    require.Eventually(t,func()bool{
        it:=cli.GetWorkflowHistory(ctx,run.GetID(),run.GetRunID(),false,enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
        for it.HasNext(){
            event,err:=it.Next()
            if err!=nil{return false}
            marker:=event.GetMarkerRecordedEventAttributes()
            if marker.GetMarkerName()!="LocalActivity"{continue}
            var data struct{ActivityType string}
            if converter.GetDefaultDataConverter().FromPayloads(marker.Details["data"],&data)!=nil{return false}
            return data.ActivityType=="GetNamespaceInfoActivity" && marker.Failure==nil && marker.Details["result"]!=nil
        }
        return false
    },30*time.Second,100*time.Millisecond)
    require.Equal(t,[]string{"lookup","blocked"},owner.calls(t))
    require.NoError(t,owner.cmd.Process.Kill())
    require.Error(t,owner.cmd.Wait())
    require.True(t,owner.cmd.ProcessState.Exited() || !owner.cmd.ProcessState.Success())
}
