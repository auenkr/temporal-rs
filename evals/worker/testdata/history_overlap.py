"""Disposable History probes for the two overlap arms. Run after worker_journal."""
import json
import os
from pathlib import Path

assert os.environ['GITHUB_ACTIONS'] == 'true' and os.environ['SQL_HOST'] == '127.0.0.1'
arm = os.environ['OWNER_ARM']
assert arm in ('gggr', 'grgr')
base = Path('producer/evals')
fixture = Path(__file__).parent


def patch(path, old, new):
    text = path.read_text()
    if text.count(old) != 1:
        raise ValueError((path, old))
    path.write_text(text.replace(old, new))


launcher = base / 'cmd/canary-cluster/main.go'
for path in [launcher, base / 'cmd/check-canary-sql/batch.go']:
    patch(path, 'arm != "gggg" && arm != "gggr"', f'arm != "{arm}"')
patch(launcher, '"EVAL_BATCH_JOURNAL="+ns', '"EVAL_OWNER_TARGET="+filepath.Join(dir,"armed-run"), "EVAL_BATCH_JOURNAL="+ns')
patch(launcher, 'next := cluster.Rust', '''armTarget := exec.CommandContext(ctx,"psql","-XAt","-h","127.0.0.1","-U","temporal","-d","canary_gggr","-c","SELECT target FROM barrier")
armTarget.Env = append(os.Environ(),"PGPASSWORD=temporal")
armed, err := armTarget.Output()
if err != nil {return err}
if err := os.WriteFile(filepath.Join(dir,"armed-run"),bytes.TrimSpace(armed),0600); err!=nil{return err}
next := cluster.Rust''')
competitor = base / 'cmd/canary-cluster/competitor.go'
patch(competitor, 'if mode=="worker-first" {\n                if err:=wait("worker-ok");err!=nil{return err}\n                if err:=closed();err!=nil{return err}\n            }', '')
worker = Path('rust/crates/temporal-worker/src/batcher/activity/journal.rs')
patch(worker, '''let gate = if mode == "client-first" {
                "client-ok"
            } else {
                "client-ready"
            };''', 'let gate = "client-ready";')
checker = base / 'scripts/check-batch-cancel.py'
patch(checker, "arm = 'gggr'", f"arm = '{arm}'")
patch(checker, "if arm == 'gggr':", "if arm.endswith('r'):")
patch(checker, "        order = ['unowned', 'client-ready'] + (client + worker if foreign else worker + client) + ['observed']", (fixture / 'owner_checks.py.inc').read_text().rstrip())
for path in [launcher, competitor, worker]:
    path.write_text(path.read_text().replace('canary_gggr', 'canary_'+arm))

replacements = {}
if arm == 'gggr':
    src = Path('go/service/history/api/requestcancelworkflow/api.go').resolve()
    out = Path(os.environ['RUNNER_TEMP']) / 'owner.go'
    out.write_text(src.read_text() + '\n' + (fixture / 'history_overlap.go.inc').read_text())
    patch(out, 'import (', 'import (\n"fmt"\n"os"\n"sync/atomic"\n"time"')
    patch(out, 'err = api.GetAndUpdateWorkflowWithNew(', '''armed,_ := os.ReadFile(os.Getenv("EVAL_OWNER_TARGET"))
    enabled := runID!="" && runID==string(armed)
    probe := overlapProbe{runID,request.RequestId,shard.GetShardID(),(request.Identity=="outage-client")== (os.Getenv("EVAL_DISPATCH_ORDER")=="client-first")}
    if enabled {
        probe.event("enter","-")
        if !probe.first {
            if err:=probe.wait(ctx,&overlapLocked); err!=nil{return nil,err}
            probe.event("acquiring","-")
            overlapPeer.Store(true)
        }
    }
    err = api.GetAndUpdateWorkflowWithNew(''')
    patch(out, 'mutableState := workflowLease.GetMutableState()', '''mutableState := workflowLease.GetMutableState()
            if enabled {
                winner := mutableState.GetExecutionInfo().CancelRequestId
                if winner=="" {winner="-"}
                probe.event("acquired",winner)
                if probe.first {
                    overlapLocked.Store(true)
                    if err:=probe.wait(ctx,&overlapPeer);err!=nil{return nil,err}
                    probe.event("mutating","-")
                }
            }''')
    replacements[str(src)] = str(out)
else:
    signal = Path('rust/crates/temporal-history/src/engine/signal.rs')
    probe = Path('rust/evals/history_overlap.rs').resolve()
    patch(signal, 'use super::*;', f'#[path = "{probe}"] mod overlap;\nuse super::*;')
    src = signal.read_text()
    start = src.index('    pub async fn request_cancel_workflow_execution(')
    body = src[start:]
    hook = 'let mut lease = self.request_lease(&shard, key).await?;'
    assert body.count(hook) == 1
    signal.write_text(src[:start] + body.replace(hook, '''let armed = std::env::var("EVAL_OWNER_TARGET").ok().and_then(|path|std::fs::read_to_string(path).ok());
        let probe = (armed.as_deref()==Some(key.run_id.as_str()) && !key.run_id.is_empty()).then(||overlap::Probe {
            run:key.run_id.clone(),id:cancel.request_id.clone(),shard:shard.shard_id(),
            first:(cancel.identity=="outage-client")== (std::env::var("EVAL_DISPATCH_ORDER").as_deref()==Ok("client-first")),
        });
        if let Some(p)=&probe {p.enter().await;}
        let mut lease = self.request_lease(&shard, key).await?;
        if let Some(p)=&probe {
            let winner=lease.state().expect("loaded").execution_info().cancel_request_id.clone();
            p.acquired(&winner).await;
        }'''))
Path(os.environ['RUNNER_TEMP'], 'owner.json').write_text(json.dumps({'Replace': replacements}))
