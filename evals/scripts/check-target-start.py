"""Correlate the replacement's pre-mutation failure with Matching redelivery."""
import os
from pathlib import Path
import re

for lane, impl in [('baseline', 'go'), ('rust_matching', 'rust')]:
    logs = Path(os.environ['RESULTS']) / f'{lane}-logs'
    owners = [p for p in logs.glob('*history-go.log') if 'target-fault ' in p.read_text()]
    if owners != [logs / '08-history-go.log']:
        raise ValueError(f'{lane}: unexpected fault owners {owners}')
    wire = re.findall(r'target-fault run=(\S+) request=(\S+) outcome=(\w+) at=(\d+)', owners[0].read_text())
    print(lane, wire)
    run, rejected, outcome, begin = wire[0]
    accepted = [req for rid, req, result, _ in wire if result == 'started']
    if (outcome != 'Unavailable' or len(accepted) != 1 or rejected in accepted or
            any(rid != run or (req != rejected and result != 'started') for rid, req, result, _ in wire)):
        raise ValueError(f'{lane}: expected a single rejected ID and one distinct start')
    matching = (logs / f'01-matching-{impl}.log').read_text()
    calls = re.findall(rf'target-logical run={re.escape(run)} request=(\S+) failed=(\w+) err=(.*)', matching)
    print(lane, calls)
    if (not any(req == rejected and failed == 'true' for req, failed, _ in calls) or
            [req for req, failed, _ in calls if failed == 'false'] != accepted):
        raise ValueError(f'{lane}: missing logical failure or unexpected success')
