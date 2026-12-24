"""Adds timestamps to Go's Matching and tests. Only for a diagnosis, never to be landed."""
import pathlib, sys
root = pathlib.Path(sys.argv[1])
def insert(path, anchor, text, after=False):
    f = root / path
    s = f.read_text()
    assert s.count(anchor) == 1, (path, anchor, s.count(anchor))
    f.write_text(s.replace(anchor, anchor + text if after else text + anchor))
def p(what, args, values):
    return f'fmt.Println("PROBE", time.Now().UTC().Format("15:04:05.000"), "{what}", {args}{values})\n'
T = "common/testing/taskpoller/taskpoller.go"
call = "\tresp, err := p.client.PollWorkflowTaskQueue(ctx, req)\n"
insert(T, call, p("poll", "req.Namespace", ", req.GetDeploymentOptions().GetBuildId()"))
insert(T, call, p("polled", "req.Namespace", ', err, resp.GetWorkflowExecution().GetRunId(), "started event", resp.GetStartedEventId(), resp.GetStartedTime().AsTime()'), after=True)
insert("tests/versioning_test_env.go", "\t_, err := env.FrontendClient().SignalWorkflowExecution(s.Context(), &workflowservice.SignalWorkflowExecutionRequest{\n\t\tNamespace:         env.Namespace().String(),\n\t\tWorkflowExecution: execution,\n", p("signal", "env.Namespace().String()", ""))
M = "service/matching/matching_engine.go"
rec = "\tresp, err := e.historyClient.RecordWorkflowTaskStarted(ctx, recordStartedRequest)\n"
insert(M, rec, p("record", "pollReq.Namespace", ', task.event.Data.GetScheduledEventId(), "sync", task.isSyncMatchTask(), "target", sentTargetVersion, "revision", task.taskDispatchRevisionNumber'))
insert(M, rec, p("recorded", "pollReq.Namespace", ', "error", err'), after=True)
P = "service/matching/task_queue_partition_manager.go"
s = (root / P).read_text()
if '\t"fmt"\n' not in s:
    insert(P, 'import (\n', '\t"fmt"\n', after=True)
insert(P, "\thookVersion := taskHookVersion(syncMatchQueue, directive, params.sessionDirective)\n\n\tsyncMatchTask := newInternalTaskForSyncMatch(params.taskInfo,",
       p("add", "pm.ns.Name().String()", ', pm.partition.RpcName(), params.taskInfo.GetScheduledEventId(), "forwarded", params.forwardInfo != nil, "directive", directive, "target", targetVersion, "revision", taskDispatchRevisionNumber'))
insert(P, "\treturn syncMatchQueue.AddSpooledTaskToMatcher(task)\n",
       p("spooled", "pm.ns.Name().String()", ', pm.partition.RpcName(), taskInfo.GetScheduledEventId(), "target", targetVersion, "revision", taskDispatchRevisionNumber'))
