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
    "github.com/auenkr/temporal-rs/evals/internal/scenarios"
    "github.com/stretchr/testify/require"
    enums "go.temporal.io/api/enums/v1"
    historypb "go.temporal.io/api/history/v1"
    ws "go.temporal.io/api/workflowservice/v1"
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
    _ "go.temporal.io/server/common/persistence/sql/sqlplugin/postgresql"
    "go.temporal.io/server/common/resolver"
    deletion "go.temporal.io/server/service/worker/deletenamespace"
    "google.golang.org/protobuf/proto"
)

func TestLookupReplay(t *testing.T) {
    require.Equal(t,"true",os.Getenv("GITHUB_ACTIONS"))
    require.Equal(t,"worker_replay",os.Getenv("DBNAME"))
    require.Equal(t,"127.0.0.1",os.Getenv("SQL_HOST"))
    ctx,cancel:=context.WithTimeout(t.Context(),3*time.Minute)
    defer cancel()
    env,err:=serverEnvironment()
    require.NoError(t,err)
    impl:=map[string]string{}
    for _,svc:=range cluster.Services{impl[svc]=cluster.Go}
    servers,err:=cluster.Start(ctx,cluster.Config{Binaries:map[string]string{cluster.Go:os.Getenv("GO_SERVER")},Impl:impl,Env:env,LogDir:t.TempDir()})
    require.NoError(t,err)
    defer servers.Kill()
    fixture,err:=scenarios.Setup(ctx,servers)
    require.NoError(t,err)
    defer fixture.Close()
    cli:=fixture.Client
    desc,err:=cli.WorkflowService().DescribeNamespace(ctx,&ws.DescribeNamespaceRequest{Namespace:fixture.Namespace})
    require.NoError(t,err)
    serializer:=serialization.NewSerializer()
    logger:=log.NewNoopLogger()
    factory:=sql.NewFactory(config.SQL{PluginName:"postgres12",DatabaseName:"worker_replay",ConnectProtocol:"tcp",ConnectAddr:"127.0.0.1:5432",User:"temporal",Password:"temporal",MaxConns:3,MaxIdleConns:1},resolver.NewNoopResolver(),"active",logger,metrics.NoopMetricsHandler,serializer)
    defer factory.Close()
    store,err:=factory.NewMetadataStore()
    require.NoError(t,err)
    manager:=persistence.NewMetadataManagerImpl(store,serializer,logger,"active")
    for _,mode:=range []string{"id","name","protected"}{
        t.Run(mode,func(t *testing.T){
            id,name:="",fixture.Namespace
            if mode=="id" {id,name=desc.NamespaceInfo.Id,""}
            probe:=deletion.NewLookupProbe(manager,fixture.Namespace,mode=="protected")
            queue:="evals-lookup-"+mode
            options:=workflow.RegisterOptions{Name:"LookupReplayProbe"}
            producer:=os.Getenv("RUST_LOOKUP_PRODUCER")
            calls:=filepath.Join(os.Getenv("RESULTS"),mode+".calls")
            identity:=""
            first:=os.Getenv("LOOKUP_FIRST")
            var source,successor *lookupOwner
            if first!="" {
                source=startLookupOwner(t,ctx,first,mode,fixture.Namespace,desc.NamespaceInfo.Id,"1")
            } else if producer!="" {
                cmd:=exec.CommandContext(ctx,producer,"--ignored","--exact","produce_lookup_history","--nocapture")
                cmd.Env=append(os.Environ(),"LOOKUP_MODE="+mode,"LOOKUP_NAMESPACE="+fixture.Namespace,"LOOKUP_ID="+desc.NamespaceInfo.Id,"LOOKUP_CALLS="+calls)
                cmd.Stdout,cmd.Stderr=os.Stdout,os.Stderr
                require.NoError(t,cmd.Start())
                defer func(){ _=cmd.Process.Kill(); _=cmd.Wait() }()
                identity=fmt.Sprintf("rust-lookup-%d",cmd.Process.Pid)
            } else {
                w:=worker.New(cli,queue,worker.Options{LocalActivityWorkerOnly:true})
                w.RegisterWorkflowWithOptions(probe.Prefix,options)
                probe.Register(w)
                require.NoError(t,w.Start())
                defer w.Stop()
            }
            run,err:=cli.ExecuteWorkflow(ctx,client.StartWorkflowOptions{ID:queue,TaskQueue:queue,WorkflowTaskTimeout:2*time.Second}, "LookupReplayProbe",id,name)
            require.NoError(t,err)
            if source!=nil {
                source.interrupt(t,ctx,cli,run)
                next:=map[string]string{"go":"rust","rust":"go"}[first]
                successor=startLookupOwner(t,ctx,next,mode,fixture.Namespace,desc.NamespaceInfo.Id,"0")
            }
            var outcome string
            require.NoError(t,run.Get(ctx,&outcome))
            expected:=[4]int32{1,1,1,1}
            types:=[]string{"GetNamespaceInfoActivity","ValidateProtectedNamespacesActivity","ValidateNexusEndpointsActivity","MarkNamespaceDeletedActivity"}
            if mode=="protected"{
                require.Equal(t,"FailedPrecondition",outcome)
                expected=[4]int32{1,1,0,0}
                types=types[:2]
            } else { require.Equal(t,"Boundary",outcome) }
            checkCalls:=func(){
                if source!=nil {
                    require.Equal(t,[4]int32{},probe.Counts())
                    require.Equal(t,[]string{"lookup","blocked"},source.calls(t))
                    require.Equal(t,types[1:],successor.calls(t))
                    return
                }
                if producer=="" {
                    require.Equal(t,expected,probe.Counts())
                    return
                }
                require.Equal(t,[4]int32{},probe.Counts())
                data,err:=os.ReadFile(calls)
                require.NoError(t,err)
                require.Equal(t,append([]string{"lookup"},types[1:]...),strings.Fields(string(data)))
            }
            checkCalls()
            history:=&historypb.History{}
            iter:=cli.GetWorkflowHistory(ctx,run.GetID(),run.GetRunID(),false,enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
            var activities []string
            var tasks []int64
            versions:=0
            switched:=false
            var timedOut,started int64
            var owners []string
            for iter.HasNext(){
                event,err:=iter.Next()
                require.NoError(t,err)
                history.Events=append(history.Events,event)
                if task:=event.GetWorkflowTaskStartedEventAttributes();task!=nil {
                    if source!=nil {
                        started=event.EventId
                        owners=append(owners,task.Identity)
                        if task.Identity==successor.identity { switched=true }
                        if switched { require.Equal(t,successor.identity,task.Identity) } else { require.Equal(t,source.identity,task.Identity) }
                    } else if producer!="" {require.Equal(t,identity,task.Identity)}
                }
                require.Nil(t,event.GetWorkflowTaskFailedEventAttributes())
                if timeout:=event.GetWorkflowTaskTimedOutEventAttributes();timeout!=nil {
                    require.NotNil(t,source)
                    require.False(t,switched)
                    require.Zero(t,timedOut)
                    require.Equal(t,enums.TIMEOUT_TYPE_START_TO_CLOSE,timeout.TimeoutType)
                    require.Equal(t,started,timeout.StartedEventId)
                    timedOut=event.EventId
                }
                require.Nil(t,event.GetStartChildWorkflowExecutionInitiatedEventAttributes())
                require.Nil(t,event.GetActivityTaskScheduledEventAttributes())
                marker:=event.GetMarkerRecordedEventAttributes()
                if marker.GetMarkerName()=="Version"{versions++}
                if marker.GetMarkerName()!="LocalActivity"{continue}
                var data struct{ActivityType string; Attempt int32}
                require.NoError(t,converter.GetDefaultDataConverter().FromPayloads(marker.Details["data"],&data))
                require.Equal(t,int32(1),data.Attempt)
                if source!=nil {require.Equal(t,len(activities)>0,switched)}
                activities=append(activities,data.ActivityType)
                tasks=append(tasks,marker.WorkflowTaskCompletedEventId)
            }
            require.Equal(t,types,activities)
            if source!=nil {
                require.True(t,switched)
                require.Greater(t,timedOut,tasks[0])
                require.Less(t,timedOut,tasks[1])
                t.Logf("handoff %s owners=%v timeout=%d source=%v successor=%v",mode,owners,timedOut,source.calls(t),successor.calls(t))
            }
            require.Equal(t,1,versions)
            require.Greater(t,tasks[1],tasks[0])
            if mode!="protected"{require.Greater(t,tasks[3],tasks[2])}
            raw,err:=proto.Marshal(history)
            require.NoError(t,err)
            require.NoError(t,os.WriteFile(filepath.Join(os.Getenv("RESULTS"),mode+".pb"),raw,0600))
            for range 2 {
                replayer:=worker.NewWorkflowReplayer()
                replayer.RegisterWorkflowWithOptions(probe.Prefix,options)
                require.NoError(t,replayer.ReplayWorkflowHistory(log.NewSdkLogger(logger),history))
                checkCalls()
            }
            t.Logf("verified %s run=%s tasks=%v calls=%v outcome=%s",mode,run.GetRunID(),tasks,probe.Counts(),outcome)
        })
    }
    after,err:=cli.WorkflowService().DescribeNamespace(ctx,&ws.DescribeNamespaceRequest{Namespace:fixture.Namespace})
    require.NoError(t,err)
    require.True(t,proto.Equal(desc.NamespaceInfo,after.NamespaceInfo))
}
