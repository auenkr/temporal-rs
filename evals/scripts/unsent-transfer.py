"""Instrument only disposable Actions builds before the first Matching send."""
import json
import os
from pathlib import Path

if os.environ.get('GITHUB_ACTIONS') != 'true':
    raise SystemExit('requires disposable Actions checkout')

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
out.write_text(text)
(tmp / 'pickup.json').write_text(json.dumps({'Replace': {str(src): str(out)}}))

rust = Path('rust/crates/temporal-server/src/services/history/transfer.rs')
text = rust.read_text()
pos = text.index('                dispatch::activity_task(', text.index('api.prepare_standalone_dispatch'))
rust.write_text(text[:pos] + '''                if let Ok(phase) = std::env::var("TRANSFER_PHASE") {
                    let path = std::path::PathBuf::from(std::env::var("PICKUP_GATE").unwrap()).join(format!("transfer-{phase}"));
                    let queue = &request.task_queue.as_ref().unwrap().name;
                    std::fs::write(path, format!("{} {queue} {}", std::process::id(), request.stamp)).unwrap();
                    if phase != "replacement" { std::future::pending::<()>().await; }
                }
''' + text[pos:])
