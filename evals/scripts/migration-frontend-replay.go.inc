package migration

import (
    "context"
    "encoding/json"
    "fmt"
    "os"
    "path/filepath"
    "testing"
    "time"

    "github.com/stretchr/testify/require"
    enums "go.temporal.io/api/enums/v1"
    historypb "go.temporal.io/api/history/v1"
    wf "go.temporal.io/api/workflowservice/v1"
    "go.temporal.io/sdk/activity"
    "go.temporal.io/sdk/client"
    "go.temporal.io/sdk/converter"
    "go.temporal.io/sdk/temporal"
    "go.temporal.io/sdk/worker"
    "go.temporal.io/sdk/workflow"
)

const captureQuery = "WorkflowType = 'MigrationSeed'"

// The cursor lives only in workflow history. A completed capture is an
// external effect that must not be reissued when the workflow replays.
func capturedListing(ctx workflow.Context, ns string) error {
    ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
        StartToCloseTimeout: 15*time.Second,
        RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 1},
    })
    var token []byte
    for i, size := range []int32{2, 1, 3, 1000} {
        req := &wf.ListWorkflowExecutionsRequest{Namespace: ns, Query: captureQuery, PageSize: size, NextPageToken: token}
        var page listWorkflowsResponse
        if err := workflow.ExecuteActivity(ctx, "ListWorkflows", req).Get(ctx, &page); err != nil { return err }
        if len(page.Executions) != []int{2,1,3,0}[i] || (len(page.NextPageToken)==0) != (i==3) {
            return fmt.Errorf("unexpected page %d", i)
        }
        if len(page.Executions) > 0 {
            if err := workflow.ExecuteActivity(ctx, "CaptureTargets", page.Executions).Get(ctx, nil); err != nil { return err }
        }
        token = page.NextPageToken
        if i == 0 {
            var resume bool
            workflow.GetSignalChannel(ctx, "resume").Receive(ctx, &resume)
            if !resume { return fmt.Errorf("invalid resume signal") }
        }
    }
    return nil
}

func TestMigrationHistoryReplay(t *testing.T) {
    require.Equal(t,"true",os.Getenv("GITHUB_ACTIONS"))
    require.Equal(t,"127.0.0.1",os.Getenv("SQL_HOST"))
    require.Equal(t,"temporal_visibility_business_ids",os.Getenv("VISIBILITY_DBNAME"))
    var in struct { Namespace, Direction string; Resume bool; Expected []*ExecutionInfo }
    require.NoError(t,json.NewDecoder(os.Stdin).Decode(&in))
    require.Regexp(t,`^evals-migration-[0-9a-f-]{36}$`,in.Namespace)
    require.Contains(t,[]string{"go-rust","rust-go"},in.Direction)
    require.Len(t,in.Expected,6)
    dir := os.Getenv("LIST_CAPTURE_DIR")
    require.NotEmpty(t,dir)
    prefix := filepath.Join(dir,"history-"+in.Direction)
    id := "listing-"+in.Direction
    queue := in.Namespace+"-"+id
    identity := fmt.Sprintf("%s-%d",queue,os.Getpid())
    ctx, cancel := context.WithTimeout(t.Context(),65*time.Second)
    defer cancel()
    cli, err := client.DialContext(ctx,client.Options{HostPort:"127.0.0.1:7233", Namespace:in.Namespace, Identity:identity})
    require.NoError(t,err)
    defer cli.Close()
    worker.SetStickyWorkflowCacheSize(0)
    w := worker.New(cli,queue,worker.Options{DisableEagerActivities:true})
    w.RegisterWorkflow(capturedListing)
    a := &activities{frontendClient:cli.WorkflowService()}
    w.RegisterActivityWithOptions(a.ListWorkflows,activity.RegisterOptions{Name:"ListWorkflows"})
    w.RegisterActivityWithOptions(func(_ context.Context, rows []*ExecutionInfo) error {
        f, err := os.OpenFile(prefix+".jsonl",os.O_CREATE|os.O_APPEND|os.O_WRONLY,0600)
        if err != nil { return err }
        defer f.Close()
        for _, row := range rows {
            if err := json.NewEncoder(f).Encode(row); err != nil { return err }
        }
        return f.Sync()
    },activity.RegisterOptions{Name:"CaptureTargets"})
    require.NoError(t,w.Start())
    defer w.Stop()
    var runID string
    history := func() []*historypb.HistoryEvent {
        it := cli.GetWorkflowHistory(ctx,id,runID,false,enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
        var events []*historypb.HistoryEvent
        for it.HasNext() {
            e, err := it.Next(); require.NoError(t,err)
            events = append(events,e)
        }
        return events
    }
    if !in.Resume {
        run, err := cli.ExecuteWorkflow(ctx,client.StartWorkflowOptions{ID:id,TaskQueue:queue,WorkflowExecutionTimeout:4*time.Minute},capturedListing,in.Namespace)
        require.NoError(t,err)
        runID = run.GetRunID()
        require.NoError(t,os.WriteFile(prefix+".run",[]byte(runID),0600))
        for {
            events := history()
            completed := 0
            for _, e := range events { if e.GetActivityTaskCompletedEventAttributes()!=nil { completed++ } }
            if completed==2 && events[len(events)-1].GetWorkflowTaskCompletedEventAttributes()!=nil { break }
            if events[len(events)-1].GetWorkflowExecutionFailedEventAttributes()!=nil { t.Fatalf("listing failed: %v",events[len(events)-1]) }
            time.Sleep(300*time.Millisecond)
        }
    } else {
        data, err := os.ReadFile(prefix+".run"); require.NoError(t,err); runID=string(data)
        require.NoError(t,cli.SignalWorkflow(ctx,id,runID,"resume",true))
        require.NoError(t,cli.GetWorkflow(ctx,id,runID).Get(ctx,nil))
    }
    events := history()
    data, err := json.Marshal(events); require.NoError(t,err)
    require.NoError(t,os.WriteFile(fmt.Sprintf("%s-%t.json",prefix,in.Resume),data,0600))
    dc := converter.GetDefaultDataConverter()
    var cursor []byte
    var owner, method string
    var scheduled int64
    var pages, effects, signals, starts int
    var targets []*ExecutionInfo
    for _, e := range events {
        require.Nil(t,e.GetWorkflowTaskFailedEventAttributes())
        require.Nil(t,e.GetWorkflowTaskTimedOutEventAttributes())
        if e.GetWorkflowExecutionSignaledEventAttributes()!=nil {
            require.Equal(t,1,pages); require.Equal(t,1,effects); signals++
        }
        if s := e.GetActivityTaskScheduledEventAttributes(); s!=nil {
            require.Zero(t,scheduled)
            scheduled=e.EventId; method=s.ActivityType.Name
            require.Equal(t,queue,s.TaskQueue.Name)
            if method=="ListWorkflows" {
                require.Less(t,pages,4)
                var req wf.ListWorkflowExecutionsRequest
                require.NoError(t,dc.FromPayloads(s.Input,&req))
                require.Equal(t,in.Namespace,req.Namespace); require.Equal(t,captureQuery,req.Query)
                require.Equal(t,[]int32{2,1,3,1000}[pages],req.PageSize)
                require.Equal(t,cursor,req.NextPageToken)
                if pages>0 { require.Equal(t,1,signals) }
            } else { require.Equal(t,"CaptureTargets",method) }
        }
        if s := e.GetActivityTaskStartedEventAttributes(); s!=nil {
            require.Equal(t,scheduled,s.ScheduledEventId); require.EqualValues(t,1,s.Attempt)
            if starts==0 { owner=s.Identity; require.NotEmpty(t,owner) }
            if signals==0 { require.Equal(t,owner,s.Identity) } else { require.NotEqual(t,owner,s.Identity); require.Equal(t,identity,s.Identity) }
            starts++
        }
        if result := e.GetActivityTaskCompletedEventAttributes(); result!=nil {
            require.Equal(t,scheduled,result.ScheduledEventId); scheduled=0
            if method=="ListWorkflows" {
                var page listWorkflowsResponse
                require.NoError(t,dc.FromPayloads(result.Result,&page))
                cursor=page.NextPageToken; pages++
                targets=append(targets,page.Executions...)
            } else { effects++ }
        }
    }
    require.Zero(t,scheduled)
    want := in.Expected[:2]
    if in.Resume {
        want=in.Expected
        require.Equal(t,[]int{4,3,1,7},[]int{pages,effects,signals,starts})
        require.Empty(t,cursor)
        require.NotNil(t,events[len(events)-1].GetWorkflowExecutionCompletedEventAttributes())
    } else {
        require.Equal(t,[]int{1,1,0,2},[]int{pages,effects,signals,starts})
        require.NotEmpty(t,cursor)
        require.Equal(t,identity,owner)
    }
    require.Equal(t,want,targets)
    f, err := os.Open(prefix+".jsonl"); require.NoError(t,err); defer f.Close()
    var captured []*ExecutionInfo
    decoder := json.NewDecoder(f)
    for decoder.More() { var row ExecutionInfo; require.NoError(t,decoder.Decode(&row)); captured=append(captured,&row) }
    require.Equal(t,want,captured)
    t.Logf("Migration history verified %s resume=%t run=%s owner=%s current=%s pages=%d effects=%d targets=%d",in.Direction,in.Resume,runID,owner,identity,pages,effects,len(captured))
}
