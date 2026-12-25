"""Actions-only fault injection after a real Go start, before CHASM persistence."""
import json
import pathlib
import sys

source = pathlib.Path('chasm/lib/scheduler/invoker_tasks.go').resolve()
out = pathlib.Path(sys.argv[1])
text = source.read_text()
anchor = '\t// Record action results on the Invoker (internal state), as well as the'
assert text.count(anchor) == 1 and text.count('import (') == 1
text = text.replace('import (', 'import (\n\t"os"', 1).replace(anchor, '''
    if path := os.Getenv("EVALS_HOLD_SCHEDULER_REPLY"); path != "" && len(result.CompletedStarts) == 1 {
        start := result.CompletedStarts[0]
        fmt.Fprintf(os.Stderr, "scheduler held reply %s %s %s\\n", start.RequestId, start.WorkflowId, start.RunId)
        deadline := time.Now().Add(45*time.Second)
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
    if os.Getenv("EVALS_BLOCK_SCHEDULER_DISPATCH") == "1" {
        if starts := invoker.getEligibleBufferedStarts(); len(starts) == 1 {
            fmt.Fprintf(os.Stderr, "scheduler blocked dispatch %s %s\n", starts[0].RequestId, starts[0].WorkflowId)
        }
        return serviceerror.NewUnavailable("injected scheduler dispatch barrier")
    }
''' + before)
rpc = '\tresult, err := h.frontendClient.StartWorkflowExecution(ctx, request)'
assert text.count(rpc) == 1
text = text.replace('import (', 'import (\n\t"strings"', 1)
text = text.replace(rpc, r'''
    if strings.HasPrefix(start.WorkflowId, "chain-reverse-early-closed-inject-") && start.Completed != nil && start.Attempt == 1 && os.Getenv("EVALS_DROP_SCHEDULER_REPLY") == "" {
        fmt.Fprintf(os.Stderr, "scheduler rpc %s status=Unavailable injected=true\n", start.RequestId)
        return serviceerror.NewUnavailable("injected transient after closure")
    }
''' + rpc + r''' 
    if err != nil {
        fmt.Fprintf(os.Stderr, "scheduler rpc %s status=%s err=%v\n", start.RequestId, serviceerror.ToStatus(err).Code(), err)
    } else {
        fmt.Fprintf(os.Stderr, "scheduler rpc %s status=OK run=%s\n", start.RequestId, result.RunId)
    }
''')
replacement = out / 'scheduler-invoker.go'
replacement.write_text(text)
(out / 'scheduler-overlay.json').write_text(json.dumps({'Replace': {str(source): str(replacement)}}))
