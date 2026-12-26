"""Hold just one standby child before cache installation in disposable Actions builds."""
import json
import os
from pathlib import Path

if os.environ.get('GITHUB_ACTIONS') != 'true':
    raise RuntimeError('requires isolated Actions checkout')
root = Path(__file__).resolve().parents[2]
tmp = Path(os.environ['RUNNER_TEMP'])
mode = os.environ['CHILD_PEERS']
if mode in ('child-go', 'child-rust-go'):
    source = root / 'go/service/matching/user_data_manager.go'
    text = source.read_text()
    anchor = 'm.setUserDataForNonOwningPartition(res.GetUserData())'
    assert text.count(anchor) == 1
    hold = '''if gate := os.Getenv("MATCHING_CHILD_GATE"); gate != "" && m.partition.TaskType() == enumspb.TASK_QUEUE_TYPE_WORKFLOW {
                for {
                    name, err := os.ReadFile(gate)
                    if err != nil || string(name) != m.partition.RpcName() { break }
                    select {
                    case <-ctx.Done(): return ctx.Err()
                    case <-time.After(25 * time.Millisecond):
                    }
                }
            }
            '''
    copy = tmp / source.name
    copy.write_text(text.replace('import (', 'import (\n\t"os"', 1).replace(anchor, hold + anchor))
    (tmp / 'child.json').write_text(json.dumps({'Replace': {str(source): str(copy)}}))
elif mode in ('child-matching', 'child-go-rust'):
    source = root / 'rust/crates/temporal-matching/src/user_data.rs'
    text = source.read_text()
    anchor = 'has_changed = data.version != known_version;'
    assert text.count(anchor) == 1
    source.write_text(text.replace(anchor, 'include!("../../../evals/matching_child_lag.rs");\n            ' + anchor))
else:
    raise ValueError(mode)
