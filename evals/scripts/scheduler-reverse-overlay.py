"""Actions-only fault injection after a real Go start, before CHASM persistence."""
import json
import os
import pathlib
import sys

source = pathlib.Path('chasm/lib/scheduler/invoker_tasks.go').resolve()
out = pathlib.Path(sys.argv[1])
text = source.read_text()
anchor = '\t// Record action results on the Invoker (internal state), as well as the'
assert text.count(anchor) == 1 and text.count('import (') == 1
text = text.replace('import (', 'import (\n\t"os"\n\t"strings"', 1).replace(anchor, '''
    if path := os.Getenv("EVALS_HOLD_SCHEDULER_REPLY"); path != "" && len(result.CompletedStarts) == 1 {
        start := result.CompletedStarts[0]
        fmt.Fprintf(os.Stderr, "scheduler held reply %s %s %s\\n", start.RequestId, start.WorkflowId, start.RunId)
        deadline := time.Now().Add(100*time.Second)
        for {
            if _, err := os.Stat(path); err == nil { break }
            if time.Now().After(deadline) { return serviceerror.NewUnavailable("scheduler acknowledgment barrier timed out") }
            select { case <-ctx.Done(): return ctx.Err(); case <-time.After(20*time.Millisecond): }
        }
    }
    if os.Getenv("EVALS_DROP_SCHEDULER_REPLY") == "1" && len(result.CompletedStarts) == 1 {
        start := result.CompletedStarts[0]
        fmt.Fprintf(os.Stderr, "scheduler dropped reply %s %s %s\\n", start.RequestId, start.WorkflowId, start.RunId)
        return serviceerror.NewUnavailable("injected lost scheduler reply")
    }
''' + anchor)
before = '\tictx := h.newInvokerTaskHandlerContext(ctx, scheduler)'
assert text.count(before) == 1
text = text.replace(before, r'''
    if marker, ok := ctx.Value("eval-scheduler-transfer").(string); ok && len(invoker.getEligibleBufferedStarts()) == 1 {
        fmt.Fprintln(os.Stderr, marker)
    }
    if strings.HasPrefix(os.Getenv("EVALS_SCHEDULER_QUEUE"), "replay:") && len(invoker.getEligibleBufferedStarts()) > 0 {
        fmt.Fprintln(os.Stderr, "scheduler unexpected replay start")
    }
    if os.Getenv("EVALS_BLOCK_SCHEDULER_DISPATCH") == "1" {
        if starts := invoker.getEligibleBufferedStarts(); len(starts) == 1 {
            fmt.Fprintf(os.Stderr, "scheduler blocked dispatch %s %s\n", starts[0].RequestId, starts[0].WorkflowId)
        }
        return serviceerror.NewUnavailable("injected scheduler dispatch barrier")
    }
''' + before)
rpc = 'result, err := h.frontendClient.StartWorkflowExecution(ctx, request)'
assert text.count(rpc) == 1
if os.environ.get('SCHEDULER_FIRST_GRANT') == '1' and os.environ.get('SCHEDULER_GO_TARGET') != '1':
    text = text.replace(rpc, '''
        if start.Attempt == 1 && strings.HasPrefix(request.WorkflowId, "chain-reverse-retry-grant-") {
            return serviceerror.NewUnavailable("handover before target creation")
        }
    ''' + rpc)
if os.environ.get('EVALS_SCENARIO') == 'scheduler_transfer_limit':
    # Seed a pending retry on Go without creating a target. The next
    # owner reaches the real Frontend, which rejects the start below.
    text = text.replace(rpc, '''
        if start.Attempt == 1 && strings.HasPrefix(request.WorkflowId, "chain-reverse-retry-terminal-") {
            return serviceerror.NewUnavailable("seed terminal transfer handover")
        }
    ''' + rpc)
text = text.replace(rpc, rpc + r'''
    if err == nil && os.Getenv("EVALS_LOSE_START_RESPONSE") == "1" && strings.HasPrefix(request.WorkflowId, "chain-reverse-retry-") {
        fmt.Fprintf(os.Stderr, "scheduler lost start response %s %s\n", request.RequestId, result.RunId)
        return serviceerror.NewUnavailable("injected lost start response")
    }
''')
replacement = out / 'scheduler-invoker.go'
record = 'newlyStarted, droppedDuplicates, latestStartTime, startOnlyActions := i.recordExecuteResult(ctx, &result)'
assert text.count(record) == 1
text = text.replace(anchor, 'recorded, _ := ctx.Value("eval-scheduler-recorded").(*bool)\n' + anchor)
text = text.replace(record, record + '''
            if recorded != nil && newlyStarted == 1 { *recorded = true }
''')
replacement.write_text(text)
replacements = {str(source): str(replacement)}

if os.environ.get('EVALS_SCENARIO') == 'scheduler_transfer_limit':
    frontend = pathlib.Path('service/frontend/workflow_handler.go').resolve()
    handler = frontend.read_text()
    prepare = 'if request, err = wh.prepareStartWorkflowRequest(ctx, request); err != nil {'
    assert handler.count(prepare) == 1
    handler = handler.replace(prepare, r'''
        if strings.HasPrefix(request.GetWorkflowId(), "chain-reverse-retry-terminal-") {
            fmt.Printf("scheduler terminal InvalidArgument %s %s\n", request.RequestId, request.WorkflowId)
            return nil, serviceerror.NewInvalidArgument("injected terminal scheduler start")
        }
        if strings.HasPrefix(request.GetWorkflowId(), "chain-reverse-retry-limit-") {
            fmt.Printf("scheduler limit RPC %s %s\n", request.RequestId, request.WorkflowId)
        }
    ''' + prepare)
    path = out / 'scheduler-start-frontend.go'
    path.write_text(handler)
    replacements[str(frontend)] = str(path)

# Lose the queue acknowledgment only after the actual Go handler returns.
# History converts CHASM NotFound errors to the scheduler display name.
executor = pathlib.Path('service/history/transfer_queue_active_task_executor.go').resolve()
transfer = executor.read_text()
call = 'err = t.executeChasmSideEffectTransferTask(ctx, task)'
assert transfer.count(call) == 1
transfer = transfer.replace('import (', 'import (\n\t"os"\n\t"strings"', 1).replace(call, r'''
        var recorded bool
        if strings.HasPrefix(task.WorkflowID, "chain-reverse-retry-") && task.Info.GetTypeId() == chasm.GenerateTypeID("scheduler.execute") {
            ctx = context.WithValue(ctx, "eval-scheduler-transfer", fmt.Sprintf("scheduler retry task %s %d", task.RunID, task.TaskID))
        }
        if os.Getenv("EVALS_SCHEDULER_QUEUE") == "hold:"+task.RunID {
            ctx = context.WithValue(ctx, "eval-scheduler-recorded", &recorded)
        }
''' + call + r'''
        if probe := os.Getenv("EVALS_SCHEDULER_QUEUE"); probe != "" && task.Info.GetTypeId() == chasm.GenerateTypeID("scheduler.execute") {
            var missing *serviceerror.NotFound
            stale := errors.As(err, &missing) && missing.Error() == "scheduler not found for ID: "+task.WorkflowID
            fmt.Fprintf(os.Stderr, "scheduler queue result %s %d %d %v\n", task.RunID, task.TaskID, task.Attempt, err)
            if probe == "hold:"+task.RunID && ((err == nil && recorded) || stale) {
                if err == nil && recorded {
                    fmt.Fprintf(os.Stderr, "scheduler queue hold %s %d %d\n", task.RunID, task.TaskID, task.Attempt)
                }
                err = serviceerror.NewUnavailable("injected lost scheduler queue acknowledgment")
            }
            if probe == "replay:"+task.RunID && stale {
                fmt.Fprintf(os.Stderr, "scheduler queue empty %s %d\nscheduler queue replay %s %d %d\n", task.RunID, task.TaskID, task.RunID, task.TaskID, task.Attempt)
            }
        }
''')
executor_path = out / 'scheduler-transfer.go'
executor_path.write_text(transfer)
replacements[str(executor)] = str(executor_path)

# Only the first Go owner gets a nonempty release file. Park the actual
# acknowledgment mutation after it has captured its original range, before
# opening a transaction. Give the resumed write a fresh, bounded I/O deadline
# so cancellation cannot masquerade as rejection by the real SQL range check.
sql = pathlib.Path('common/persistence/sql/execution.go').resolve()
store = sql.read_text()
anchor = '\treturn m.txExecuteShardLocked(ctx,\n\t\t"UpdateWorkflowExecution",'
assert store.count(anchor) == 1
store = store.replace('import (', 'import (\n\t"os"', 1).replace(anchor, r'''
    var parkedRequest string
    if path := os.Getenv("EVALS_HOLD_SCHEDULER_REPLY"); path != "" {
        marker, _ := os.ReadFile(path)
        fields := bytes.Fields(marker)
        if len(fields) == 2 {
            for _, node := range request.UpdateWorkflowMutation.UpsertChasmNodes {
                data := node.Data.GetData()
                if !bytes.Contains(data, fields[0]) || !bytes.Contains(data, fields[1]) { continue }
                parkedRequest = string(fields[0])
                fmt.Fprintf(os.Stderr, "scheduler parked write %s %d\n", parkedRequest, request.RangeID)
                deadline := time.Now().Add(100*time.Second)
                for {
                    if _, err := os.Stat(path+".resume"); err == nil { break }
                    if time.Now().After(deadline) { return serviceerror.NewUnavailable("stale write barrier timed out") }
                    time.Sleep(20*time.Millisecond)
                }
                var cancel context.CancelFunc
                ctx, cancel = context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
                defer cancel()
                break
            }
        }
    }
    writeErr := m.txExecuteShardLocked(ctx,
        "UpdateWorkflowExecution",''')
end = '\t\t\treturn m.updateWorkflowExecutionTx(ctx, tx, request)\n\t\t})'
assert store.count(end) == 1
store = store.replace(end, end + r'''
    if parkedRequest != "" {
        fmt.Fprintf(os.Stderr, "scheduler stale rejection %s %v\n", parkedRequest, writeErr)
    }
    return writeErr''')
store_path = out / 'scheduler-execution.go'
store_path.write_text(store)
replacements[str(sql)] = str(store_path)
(out / 'scheduler-overlay.json').write_text(json.dumps({'Replace': replacements}))
