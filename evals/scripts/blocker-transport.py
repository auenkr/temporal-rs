"""Observe existing Go Frontend and Matching History channels without initiating connections."""
import json
import os
from pathlib import Path
import sys

out = Path(sys.argv[1])
source = Path('api/historyservice/v1/service_grpc.pb.go').resolve()
text = source.read_text()
anchor = 'return &historyServiceClient{cc}'
assert text.count(anchor) == 1 and text.count('import (') == 1
text = text.replace('import (', '''import (
    "os"
    "fmt"
    "time"
    "google.golang.org/grpc/peer"
    "google.golang.org/grpc/connectivity"''').replace(anchor, '''if conn, ok := cc.(*grpc.ClientConn); ok && os.Getenv("EVALS_BLOCKER_TRACE") == "1" {
        go observeHistoryState(conn)
        cc = blockerConn{conn}
    }
    ''' + anchor)
trace = r'''
func observeHistoryState(conn *grpc.ClientConn) {
    for {
        state := conn.GetState()
        fmt.Fprintf(os.Stderr, "blocker-channel at=%s conn=%p target=%s state=%s\n", time.Now().UTC().Format(time.RFC3339Nano), conn, conn.Target(), state)
        if state == connectivity.Shutdown || !conn.WaitForStateChange(context.Background(), state) { return }
    }
}

type blockerConn struct { *grpc.ClientConn }

func (c blockerConn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
    if req, ok := args.(*RecordWorkflowTaskStartedRequest); ok {
        var p peer.Peer
        start, state := time.Now().UTC(), c.GetState()
        err := c.ClientConn.Invoke(ctx, method, args, reply, append(opts, grpc.Peer(&p))...)
        fmt.Fprintf(os.Stderr, "target-record start=%s end=%s conn=%p target=%s peer=%v run=%s event=%d state=%s err=%v\n",
            start.Format(time.RFC3339Nano), time.Now().UTC().Format(time.RFC3339Nano), c.ClientConn, c.Target(), p.Addr,
            req.GetWorkflowExecution().GetRunId(), req.GetScheduledEventId(), state, err)
        return err
    }
    r, ok := args.(*GetWorkflowExecutionHistoryRequest)
    if !ok { return c.ClientConn.Invoke(ctx, method, args, reply, opts...) }
    start, state := time.Now().UTC(), c.GetState()
    err := c.ClientConn.Invoke(ctx, method, args, reply, opts...)
    fmt.Fprintf(os.Stderr, "blocker-rpc start=%s end=%s conn=%p run=%s state=%s code=%s\n", start.Format(time.RFC3339Nano), time.Now().UTC().Format(time.RFC3339Nano), c.ClientConn, r.GetRequest().GetExecution().GetRunId(), state, status.Code(err))
    return err
}
'''
if os.getenv('SCHEDULER_LOST_START') == 'true':
    if os.getenv('GITHUB_ACTIONS') != 'true' or os.getenv('SCHEDULER_BACKOFF_SOURCE') != 'go' or os.getenv('SCHEDULER_TARGET_START_FAULT') == 'true':
        raise RuntimeError('requires isolated Go-source History comparison')
    marker = 'var p peer.Peer'
    assert trace.count(marker) == 1
    text = text.replace('import (', 'import (\n    "sync/atomic"\n    "go.temporal.io/api/serviceerror"', 1)
    trace += '\nvar lostStart atomic.Bool\n'
    trace = trace.replace(marker, r'''if path := os.Getenv("EVALS_LOST_START"); path != "" && req.GetScheduledEventId() == 2 {
            run, readErr := os.ReadFile(path)
            if readErr == nil && string(run) == req.GetWorkflowExecution().GetRunId() {
                err := c.ClientConn.Invoke(ctx, method, args, reply, opts...)
                resp := reply.(*RecordWorkflowTaskStartedResponse)
                drop := err == nil && lostStart.CompareAndSwap(false, true)
                fmt.Fprintf(os.Stderr, "lost-start run=%s request=%s scheduled=%d started=%d next=%d attempt=%d time=%d drop=%t code=%s at=%d\n",
                    run, req.GetRequestId(), resp.GetScheduledEventId(), resp.GetStartedEventId(), resp.GetNextEventId(),
                    resp.GetAttempt(), resp.GetStartedTime().AsTime().UnixNano(), drop, status.Code(err), time.Now().UnixNano())
                if drop {
                    proof := fmt.Sprintf("%s %d %d", req.GetRequestId(), resp.GetStartedEventId(), resp.GetStartedTime().AsTime().UnixNano())
                    if err := os.WriteFile(path+".reply", []byte(proof), 0600); err != nil { panic(err) }
                    resp.Reset()
                    // Invoke already ran the service error interceptor. Match its client-side type.
                    return serviceerror.NewUnavailable("eval lost committed task start")
                }
                return err
            }
        }
        ''' + marker)
dest = out / 'blocker-grpc.go'
dest.write_text(text + trace)

# The same Go Matching process serves both History implementations. Observe
# existing calls without issuing a probe or changing any request or response.
matching = Path('service/matching/matching_engine.go').resolve()
engine = matching.read_text()
workflow = 'partition, err := tqid.PartitionFromProto(addRequest.TaskQueue, addRequest.NamespaceId, enumspb.TASK_QUEUE_TYPE_WORKFLOW)'
assert engine.count(workflow) == 1
engine = engine.replace(workflow, r'''arrival := time.Now().UTC()
    defer func() {
        fmt.Printf("target-add start=%s end=%s run=%s event=%d sync=%t err=%v\n",
            arrival.Format(time.RFC3339Nano), time.Now().UTC().Format(time.RFC3339Nano), addRequest.GetExecution().GetRunId(),
            addRequest.GetScheduledEventId(), syncMatch, err)
    }()
    ''' + workflow)
add = 'partition, err := tqid.PartitionFromProto(addRequest.TaskQueue, addRequest.GetNamespaceId(), enumspb.TASK_QUEUE_TYPE_ACTIVITY)'
record = 'return e.historyClient.RecordActivityTaskStarted(ctx, recordStartedRequest)'
assert engine.count(add) == engine.count(record) == 1
engine = engine.replace(add, r'''received := time.Now().UnixNano()
    defer func() {
        fmt.Printf("watcher-add run=%s event=%d received=%d sync=%t err=%v\n",
            addRequest.GetExecution().GetRunId(), addRequest.GetScheduledEventId(), received, syncMatch, err)
    }()
    ''' + add).replace(record, r'''pickup := time.Now().UnixNano()
    response, recordErr := e.historyClient.RecordActivityTaskStarted(ctx, recordStartedRequest)
    if response.GetScheduledEvent().GetActivityTaskScheduledEventAttributes().GetActivityType().GetName() == "WatchWorkflow" {
        policy := response.GetScheduledEvent().GetActivityTaskScheduledEventAttributes().GetRetryPolicy()
        fmt.Printf("watcher-pickup run=%s event=%d attempt=%d initial=%v scheduled=%d pickup=%d started=%d err=%v\n",
            recordStartedRequest.GetWorkflowExecution().GetRunId(), recordStartedRequest.GetScheduledEventId(),
            response.GetAttempt(), policy.GetInitialInterval().AsDuration(), response.GetCurrentAttemptScheduledTime().AsTime().UnixNano(),
            pickup, response.GetStartedTime().AsTime().UnixNano(), recordErr)
    }
    return response, recordErr''')
extra = {}
if os.environ.get('SCHEDULER_TARGET_START_FAULT') == 'true':
    if os.getenv('GITHUB_ACTIONS') != 'true' or os.getenv('SCHEDULER_MATCHING_PAIR') != 'true':
        raise RuntimeError('requires disposable Matching pair')
    handler = Path('service/history/handler.go').resolve()
    code = handler.read_text().replace('import (', 'import (\n "os"', 1)
    start = 'response, err := engine.RecordWorkflowTaskStarted(ctx, request)'
    assert code.count(start) == 1
    code = code.replace(start, r'''run := workflowExecution.GetRunId()
    inject := run != "" && run == os.Getenv("EVALS_START_RUN") && workflowID == os.Getenv("EVALS_START_WORKFLOW") && request.GetScheduledEventId() == 2
    if inject {
        firstStart.Do(func() { rejectedStart = request.GetRequestId() })
        if request.GetRequestId() == rejectedStart {
            fmt.Printf("target-fault run=%s request=%s outcome=Unavailable at=%d\n", run, rejectedStart, time.Now().UnixNano())
            return nil, serviceerror.NewUnavailable("eval first target start")
        }
    }
    ''' + start + r'''
    if inject && err == nil {
        fmt.Printf("target-fault run=%s request=%s outcome=started at=%d\n", run, request.GetRequestId(), time.Now().UnixNano())
    }''')
    fault = out / 'target-start.go'
    fault.write_text(code + '\nvar firstStart sync.Once\nvar rejectedStart string\n')
    extra[str(handler)] = str(fault)
    logical = 'resp, err := e.historyClient.RecordWorkflowTaskStarted(ctx, recordStartedRequest)'
    assert engine.count(logical) == 1
    engine = engine.replace(logical, logical + r'''
    fmt.Printf("target-logical run=%s request=%s failed=%t err=%v\n", recordStartedRequest.GetWorkflowExecution().GetRunId(), recordStartedRequest.GetRequestId(), err != nil, err)''')
engine_path = out / 'watcher-matching.go'
engine_path.write_text(engine)
keys = Path('service/history/shard/task_key_generator.go').resolve()
generator = keys.read_text()
assign = 'task.SetVisibilityTime(taskScheduledTime)'
assert generator.count(assign) == 1
key_path = out / 'watcher-keys.go'
key_path.write_text(generator.replace(assign, r'''if timer, ok := task.(*tasks.ActivityTimeoutTask); ok {
                    fmt.Printf("watcher-key run=%s event=%d attempt=%d type=%v now=%d requested=%d cursor=%d assigned=%d id=%d\n",
                        timer.GetRunID(), timer.EventID, timer.Attempt, timer.TimeoutType, now.UnixNano(),
                        timer.GetVisibilityTime().UnixNano(), a.taskMinScheduledTime.UnixNano(), taskScheduledTime.UnixNano(), id)
                }
                ''' + assign))
pool = Path('client/history/connections.go').resolve()
pool_text = pool.read_text()
change = 'case event := <-ch:'
assert pool_text.count(change) == 1
pool_path = out / 'matching-pool.go'
pool_path.write_text(pool_text.replace('import (', 'import (\n "os"', 1).replace(change, change + r'''
            if os.Getenv("EVALS_BLOCKER_TRACE") == "1" {
                for _, h := range event.HostsRemoved {
                    fmt.Printf("history-membership at=%s removed=%s delay=%s\n", time.Now().UTC().Format(time.RFC3339Nano), h.GetAddress(), c.connectionCloseDelay())
                }
                for _, h := range event.HostsAdded {
                    fmt.Printf("history-membership at=%s added=%s\n", time.Now().UTC().Format(time.RFC3339Nano), h.GetAddress())
                }
            }'''))
(out / 'blocker.json').write_text(json.dumps({'Replace': {
    **extra,
    str(pool): str(pool_path),
    str(source): str(dest), str(matching): str(engine_path), str(keys): str(key_path),
}}))
