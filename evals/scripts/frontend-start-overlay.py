"""Lose one successful History response per marked method and workflow on Actions."""
import json
import pathlib
import sys

out = pathlib.Path(sys.argv[1])
source = pathlib.Path('api/historyservice/v1/service_grpc.pb.go').resolve()
text = source.read_text()
assert text.count('import (') == 1
text = text.replace('import (', 'import (\n\t"fmt"\n\t"os"\n\t"strings"\n\t"sync"', 1)
for method, getter in [('StartWorkflowExecution', 'GetStartRequest'),
                       ('SignalWithStartWorkflowExecution', 'GetSignalWithStartRequest')]:
    anchor = f'func _HistoryService_{method}_Handler('
    assert text.count(anchor) == 1
    start = text.index(anchor)
    end = text.index('\n}', start)
    body = text[start:end]
    reply = 'return interceptor(ctx, in, info, handler)'
    assert body.count(reply) == 1
    text = text[:start] + body.replace(reply, f'''msg, err := interceptor(ctx, in, info, handler)
    if err != nil {{ return msg, err }}
    req := in.{getter}()
    resp := msg.(*{method}Response)
    if err := evalStartReply("{method}", req.GetWorkflowId(), req.GetRequestId(), resp.GetRunId(), resp.GetStarted()); err != nil {{
        return nil, err
    }}
    return msg, nil''') + text[end:]
text += r'''
var evalStartReplies sync.Map

func evalStartReply(method, workflow, request, run string, started bool) error {
    path := os.Getenv("EVALS_FRONTEND_REPLY_LOG")
    if path == "" || !strings.HasPrefix(workflow, "evals-lost-") { return nil }
    _, replay := evalStartReplies.LoadOrStore(method+":"+workflow, true)
    f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
    if err != nil { return status.Error(codes.Internal, err.Error()) }
    _, err = fmt.Fprintf(f, "%s %s %s %s %t %t\n", method, workflow, request, run, started, replay)
    if closeErr := f.Close(); closeErr != nil { return status.Error(codes.Internal, closeErr.Error()) }
    if err != nil { return status.Error(codes.Internal, err.Error()) }
    if !replay { return status.Error(codes.Unavailable, "eval lost committed History response") }
    return nil
}
'''
replacement = out / 'frontend-start-history.go'
replacement.write_text(text)
(out / 'frontend-start.json').write_text(json.dumps({'Replace': {str(source): str(replacement)}}))
