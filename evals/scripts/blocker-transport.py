"""Observe the existing Go Frontend History channel without initiating connections."""
import json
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
    r, ok := args.(*GetWorkflowExecutionHistoryRequest)
    if !ok { return c.ClientConn.Invoke(ctx, method, args, reply, opts...) }
    start, state := time.Now().UTC(), c.GetState()
    err := c.ClientConn.Invoke(ctx, method, args, reply, opts...)
    fmt.Fprintf(os.Stderr, "blocker-rpc start=%s end=%s conn=%p run=%s state=%s code=%s\n", start.Format(time.RFC3339Nano), time.Now().UTC().Format(time.RFC3339Nano), c.ClientConn, r.GetRequest().GetExecution().GetRunId(), state, status.Code(err))
    return err
}
'''
dest = out / 'blocker-grpc.go'
dest.write_text(text + trace)

# The same Go Matching process serves both History implementations. Observe
# existing calls without issuing a probe or changing any request or response.
matching = Path('service/matching/matching_engine.go').resolve()
engine = matching.read_text()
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
(out / 'blocker.json').write_text(json.dumps({'Replace': {
    str(source): str(dest), str(matching): str(engine_path), str(keys): str(key_path),
}}))
