"""Replay recorded transitions at common ages without delaying either owner."""
from datetime import datetime
import json
import os
from pathlib import Path
import re

SECOND = 1_000_000_000
root = Path(os.environ['RESULTS'])
measurements = {}


def timestamp(value):
    whole, _, fraction = value.removesuffix('Z').partition('.')
    return int(datetime.fromisoformat(whole + '+00:00').timestamp()) * SECOND + int(fraction.ljust(9, '0'))


def reconnect(label, launch, wait, held, blocker):
    logs = root / f'{label}-logs'
    frontend, = logs.glob('*-frontend-go.log')
    matching, = logs.glob('*-matching-*.log')
    front = frontend.read_text(errors='replace')
    match = matching.read_text(errors='replace')
    records = [line for line in match.splitlines() if 'target-record start=' in line
               and f'run={held} event=2 ' in line]
    accepted = [line for line in records if line.endswith(('err=<nil>', 'result=None'))]
    if len(accepted) != 1:
        raise ValueError((label, held, records))
    reads = [line for line in front.splitlines() if 'blocker-rpc start=' in line
             and f'run={blocker} ' in line and launch <= timestamp(line.split('start=')[1].split()[0]) <= wait]

    def ready(log, calls):
        # Only attribute transitions on the channel used by the observed RPC.
        ids = {re.search(r'conn=(\S+)', line)[1] for line in calls if 'conn=' in line}
        times = [timestamp(at) for at, conn in re.findall(
            r'blocker-channel at=(\S+) conn=(\S+) target=\S*7234 state=READY', log) if conn in ids]
        return sorted({t - launch for t in times if launch <= t <= wait})

    if label == 'rust_matching':
        # Rust dials on demand. Record the TCP observation, not a Go channel state.
        dials = [int(s) * SECOND + int(ns) for s, ns in re.findall(
            r'matching-dial at=SystemTime \{ tv_sec: (\d+), tv_nsec: (\d+) \} target=\S*7234 peer=Ok\(', match)]
        transport = sorted(t - launch for t in dials if launch <= t <= wait)
    else:
        transport = ready(match, accepted)
    return dict(frontend_ready_ns=ready(front, reads), blocker_calls=reads,
                matching_observation='TCP dial' if label == 'rust_matching' else 'channel READY',
                matching_ready_ns=transport, held_run=held, record_calls=records)


def read(label):
    path = Path(os.environ['RESULTS']) / f'temporal_{label}-watcher.txt'
    hb, timeout, wait, retry, target, strict = path.read_text().split()
    hb, timeout, wait, retry, target = map(int, (hb, timeout, wait, retry, target))
    if not (hb < wait < retry <= target and hb + timeout <= retry and timeout == 65 * SECOND):
        raise ValueError(f'inconsistent watcher timestamps in {path}')
    fields = Path(str(path) + '.timing').read_text().split()
    due, launch, begin, end, elapsed, observed = map(int, fields[:6])
    held, blocker = fields[6:]
    if not (due < launch <= begin <= end <= wait and target <= observed and elapsed > 0
            and strict in ('true', 'false') and (strict == 'true') == (elapsed <= 30 * SECOND)):
        raise ValueError((label, fields, strict))
    transport = reconnect(label, launch, wait, held, blocker)
    if os.getenv('SCHEDULER_ALIGN_HEARTBEAT') == 'true':
        original, request, stopped, wake = map(int, Path(str(path) + '.phase').read_text().split())
        budget = due + 5 * SECOND - original
        if not (hb <= original < request <= stopped < due < wake <= launch
                and SECOND <= request - hb <= SECOND + 100_000_000
                and wake - request == budget):
            raise ValueError(('invalid outage phase or duration', label, original, request, stopped, due, wake, launch))
        transport.update(original_stop_ns=original, request_ns=request, stopped_ns=stopped,
                         wake_ns=wake, outage_budget_ns=budget)
    measurements[label] = dict(heartbeat_ns=hb, due_ns=due, launch_ns=launch, wait_ns=wait,
                               retry_ns=retry, target_ns=target, observed_ns=observed,
                               strict_elapsed_ns=elapsed, strict=strict == 'true',
                               blocker_read_ns=end - begin, **transport)
    ages = wait - hb, retry - hb, target - hb
    print(f'| {label} | {ages[0]/SECOND:.6f} | {ages[1]/SECOND:.6f} | '
          f'{ages[2]/SECOND:.6f} | {(target-retry)/1e6:.3f} | {strict} |')
    return timeout, ages[1], ages[2]


def state(age, row):
    _, retry, target = row
    return 'target started' if target <= age else 'watcher retried' if retry <= age else 'waiting'


print('### Watcher recovery relative to the last persisted heartbeat')
print('| Lane | Wait begins (s) | Watcher retry (s) | Target two (s) | Retry to target (ms) | Strict 30s passed |')
print('|---|---:|---:|---:|---:|---|')
candidate = 'rust_matching' if os.environ.get('SCHEDULER_MATCHING_PAIR') == 'true' else 'rust_history'
go, mixed = read('baseline'), read(candidate)
if go[0] != mixed[0]:
    raise ValueError('different heartbeat timeouts')
if os.getenv('SCHEDULER_ALIGN_HEARTBEAT') == 'true':
    print('\n| Lane | Stop request age (s) | Stopped age (s) | Preserved budget (s) | Offline until launch (s) |')
    print('|---|---:|---:|---:|---:|')
    phases = []
    for label, row in measurements.items():
        age = row['request_ns'] - row['heartbeat_ns']
        phases.append(age)
        print(f"| {label} | {age/SECOND:.6f} | {(row['stopped_ns']-row['heartbeat_ns'])/SECOND:.6f} | "
              f"{row['outage_budget_ns']/SECOND:.6f} | {(row['launch_ns']-row['stopped_ns'])/SECOND:.6f} |")
    print(f'\nStop request phase difference {abs(phases[0]-phases[1])/1e6:.3f} ms.')
print('\n| Heartbeat age (s) | Go | Candidate |\n|---:|---|---|')
# The union of transition times captures every interval of disagreement.
for age in sorted(set(go + mixed)):
    print(f'| {age/SECOND:.9f} | {state(age, go)} | {state(age, mixed)} |')
print(f'\nCandidate minus Go target age {(mixed[2]-go[2])/1e6:+.3f} ms. '
      'Both drained in order. The original 30s check remains independent.')

print('\n| Lane | Launch age (s) | Blocker read (ms) | Remaining heartbeat (s) | Retry past expiry (ms) | SQL observation after wait (s) |')
print('|---|---:|---:|---:|---:|---:|')
for label, row in measurements.items():
    h, w = row['heartbeat_ns'], row['wait_ns']
    print(f"| {label} | {(row['launch_ns']-h)/SECOND:.6f} | {row['blocker_read_ns']/1e6:.3f} | "
          f"{(h+go[0]-w)/SECOND:.6f} | {(row['retry_ns']-h-go[0])/1e6:.3f} | {(row['observed_ns']-w)/SECOND:.6f} |")
print('\nTransport observations in milliseconds after launch. Empty lists mean unobserved.')
for label, row in measurements.items():
    print(f"\n- {label} Frontend READY {[t/1e6 for t in row['frontend_ready_ns']]}, "
          f"Matching {row['matching_observation']} {[t/1e6 for t in row['matching_ready_ns']]}")
print('\nMatched heartbeat phases, historical target start minus each observed wait age. '
      'These projections do not replace the SQL verdict.')
for label, row in measurements.items():
    age = row['wait_ns'] - row['heartbeat_ns']
    print(f'\n- {label} phase {age/SECOND:.6f}s, Go {(go[2]-age)/SECOND:.6f}s, candidate {(mixed[2]-age)/SECOND:.6f}s')
(root / 'watcher-phases.json').write_text(json.dumps(measurements, indent=2) + '\n')
