"""Go build overlay for the disposable scale-down poll experiment."""
import json
from pathlib import Path
import sys

out = Path(sys.argv[1])
files = {}


def instrument(path, needle, replacement):
    source = Path("service", path).resolve()
    text = source.read_text()
    assert text.count(needle) == 1, path
    dest = out / ("scale-" + source.name)
    dest.write_text(text.replace(needle, replacement))
    files[str(source)] = str(dest)


start = "response, err := engine.RecordWorkflowTaskStarted(ctx, request)"
instrument("history/handler.go", start, start + """
    if len(workflowID) >= 12 && workflowID[:12] == "drain-probe-" {
        fmt.Println("probe history", time.Now().UnixNano(), workflowExecution.GetRunId(), request.GetScheduledEventId(), err)
        if err == nil && request.GetScheduledEventId() == 2 {
            time.Sleep(300 * time.Millisecond)
            fmt.Println("probe reply", time.Now().UnixNano(), workflowExecution.GetRunId(), ctx.Err())
        }
    }""")

record = "resp, err := e.recordWorkflowTaskStarted(ctx, requestClone, task)"
instrument("matching/matching_engine.go", record, """
    println("probe target", time.Now().UnixNano(), pollerID, req.GetForwardedSource(), task.event.Data.GetRunId())
    """ + record + """
    println("probe recorded", time.Now().UnixNano(), pollerID, task.event.Data.GetRunId(), err == nil)""")

forward = "task, err := ForwardPollWithTarget(callCtx, meta, tm.client, tm.partition, target)"
instrument("matching/pri_matcher.go", forward, """
    traceID, _ := callCtx.Value(pollerIDKey).(string)
    println("probe forward", time.Now().UnixNano(), traceID, ft == priorityBacklogPollForwarder)
    """ + forward + """
    println("probe result", time.Now().UnixNano(), traceID, err == nil, ctx.Err() != nil, poller.forwardCtx.Err() != nil)""")

call = """matchingResp, err := wh.matchingClient.PollWorkflowTaskQueue(childCtx, &matchingservice.PollWorkflowTaskQueueRequest{
		NamespaceId: namespaceID.String(),
		PollerId:    pollerID,
		PollRequest: request,
	})"""
instrument("frontend/workflow_handler.go", call, call + """
    fmt.Println("probe frontend", time.Now().UnixNano(), pollerID, matchingResp.GetWorkflowExecution().GetRunId(), matchingResp.GetStartedEventId(), err)""")
(out / "scale-trace.json").write_text(json.dumps({"Replace": files}))
