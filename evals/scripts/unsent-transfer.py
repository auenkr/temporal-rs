"""Instrument only disposable Actions builds at the standalone Matching send boundary."""
import json
import os
from pathlib import Path

if os.environ.get('GITHUB_ACTIONS') != 'true':
    raise SystemExit('requires disposable Actions checkout')

hold_reply = os.getenv('HOLD_MATCHING_REPLY') == 'true'
tmp = Path(os.environ['RUNNER_TEMP'])
src = Path('go/client/matching/client_gen.go').resolve()
text = src.read_text().replace('import (', 'import (\n\t"os"', 1)
pos = text.index('\tp, loadBalance :=', text.index('func (c *clientImpl) AddActivityTask('))
text = text[:pos] + r'''    if phase := os.Getenv("TRANSFER_PHASE"); phase != "" && len(request.GetComponentRef()) > 0 {
        path := os.Getenv("PICKUP_GATE")+"/transfer-"+phase
        if err := os.WriteFile(path, []byte(fmt.Sprintf("%d %s %d", os.Getpid(), request.GetTaskQueue().GetName(), request.GetStamp())), 0600); err != nil { return nil, err }
        if phase != "replacement" { select {} }
    }
''' + text[pos:]
out = tmp / 'unsent.go'
if hold_reply:
    text = text.replace('if phase != "replacement" { select {} }', '')
out.write_text(text)
(tmp / 'pickup.json').write_text(json.dumps({'Replace': {str(src): str(out)}}))

if os.getenv("SWAP_MATCHING") == "true":
    from matching_crash import instrument
    instrument(tmp, src, out)
    raise SystemExit(0)

rust = Path('rust/crates/temporal-server/src/services/history/transfer.rs')
text = rust.read_text()
pos = text.index('                dispatch::activity_task(', text.index('api.prepare_standalone_dispatch'))
patched = (text[:pos] + '''                if let Ok(phase) = std::env::var("TRANSFER_PHASE") {
                    let path = std::path::PathBuf::from(std::env::var("PICKUP_GATE").unwrap()).join(format!("transfer-{phase}"));
                    let queue = &request.task_queue.as_ref().unwrap().name;
                    std::fs::write(path, format!("{} {queue} {}", std::process::id(), request.stamp)).unwrap();
                    if phase != "replacement" { std::future::pending::<()>().await; }
                }
''' + text[pos:])
if hold_reply:
    patched = patched.replace('if phase != "replacement" { std::future::pending::<()>().await; }', '')
    handler = Path('go/service/matching/handler.go').resolve()
    code = handler.read_text().replace('import (', 'import (\n\t"fmt"\n\t"os"', 1)
    pos = code.index('\tif syncMatch {', code.index('func (h *Handler) AddActivityTask('))
    code = code[:pos] + r'''    if dir := os.Getenv("PICKUP_GATE"); dir != "" && err == nil && !syncMatch && request.GetStamp() == 1 && len(request.GetComponentRef()) > 0 {
        line := []byte(fmt.Sprintf("%d %s 1", os.Getpid(), request.GetTaskQueue().GetName()))
        f, e := os.OpenFile(dir+"/transfer-accepted", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
        if e == nil {
            if _, e := f.Write(line); e != nil { return nil, e }
            f.Close()
            <-ctx.Done()
            if ctx.Err() == context.Canceled {
                _ = os.WriteFile(dir+"/transfer-disconnected", line, 0600)
            }
            return nil, ctx.Err()
        }
        if !os.IsExist(e) { return nil, e }
        if _, e := os.Stat(dir+"/transfer-replacement"); e != nil {
            _ = os.WriteFile(dir+"/transfer-early", line, 0600)
        }
        if e := os.WriteFile(dir+"/transfer-replayed", line, 0600); e != nil { return nil, e }
    }
''' + code[pos:]
    overlay = tmp / 'held-reply.go'
    overlay.write_text(code)
    (tmp / 'pickup.json').write_text(json.dumps({'Replace': {str(src): str(out), str(handler): str(overlay)}}))
rust.write_text(patched)
