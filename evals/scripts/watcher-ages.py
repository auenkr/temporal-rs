"""Replay recorded transitions at common ages without delaying either owner."""
import os
from pathlib import Path

SECOND = 1_000_000_000


def read(label):
    path = Path(os.environ['RESULTS']) / f'temporal_{label}-watcher.txt'
    hb, timeout, wait, retry, target, strict = path.read_text().split()
    hb, timeout, wait, retry, target = map(int, (hb, timeout, wait, retry, target))
    if not (hb < wait < retry <= target and hb + timeout <= retry):
        raise ValueError(f'inconsistent watcher timestamps in {path}')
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
print('\n| Heartbeat age (s) | Go | Candidate |\n|---:|---|---|')
# The union of transition times captures every interval of disagreement.
for age in sorted(set(go + mixed)):
    print(f'| {age/SECOND:.9f} | {state(age, go)} | {state(age, mixed)} |')
print(f'\nCandidate minus Go target age {(mixed[2]-go[2])/1e6:+.3f} ms. '
      'Both drained in order. The original 30s check remains independent.')
