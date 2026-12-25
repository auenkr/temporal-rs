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
    if os.Getenv("EVALS_DROP_SCHEDULER_REPLY") == "1" && len(result.CompletedStarts) == 1 {
        start := result.CompletedStarts[0]
        fmt.Fprintf(os.Stderr, "scheduler dropped reply %s %s %s\\n", start.RequestId, start.WorkflowId, start.RunId)
        return serviceerror.NewUnavailable("injected lost scheduler reply")
    }
''' + anchor)
replacement = out / 'scheduler-invoker.go'
replacement.write_text(text)
(out / 'scheduler-overlay.json').write_text(json.dumps({'Replace': {str(source): str(replacement)}}))
