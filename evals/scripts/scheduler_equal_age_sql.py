"""Compare existing scheduler observations without polling or revising a verdict."""
import json
import os
from pathlib import Path

SECOND = 10**9
LIMIT = 30 * SECOND


def report(root, candidate):
    lanes = ('baseline', candidate)
    rows = json.loads((root / 'watcher-phases.json').read_text())
    if set(rows) != set(lanes):
        raise ValueError(f'expected exactly {lanes}')
    actual, projections = {}, []
    for lane in lanes:
        row = rows[lane]
        path = root / f'temporal_{lane}-watcher.txt'
        h, timeout, w, retry, target, verdict = path.read_text().split()
        due, launch, begin, end, elapsed, observed, held, blocker = Path(str(path) + '.timing').read_text().split()
        h, timeout, w, retry, target = map(int, (h, timeout, w, retry, target))
        due, launch, begin, end, elapsed, observed = map(int, (due, launch, begin, end, elapsed, observed))
        if not (0 < h < due < launch <= begin <= end <= w < retry <= target <= observed
                and timeout == 65 * SECOND and retry >= h + timeout and held and blocker
                and elapsed > 0 and verdict in ('true', 'false')
                and (verdict == 'true') == (elapsed <= LIMIT)):
            raise ValueError(f'{lane}: invalid timing or verdict')
        expected = dict(heartbeat_ns=h, wait_ns=w, retry_ns=retry, target_ns=target,
                        observed_ns=observed, strict_elapsed_ns=elapsed, strict=verdict == 'true',
                        held_run=held, due_ns=due, launch_ns=launch, blocker_read_ns=end-begin)
        for key, value in expected.items():
            if type(row.get(key)) is not type(value) or row[key] != value:
                raise ValueError(f'{lane}: missing or inconsistent {key}')
        actual[lane] = dict(wait_age_ns=w-h, sql_age_ns=observed-h,
                            strict_elapsed_ns=elapsed, strict=row['strict'])
    for lane, source in actual.items():
        age = source['wait_age_ns']
        projections.append(dict(anchor=lane, wait_age_ns=age, deadline_age_ns=age+LIMIT,
                                sql_offset_ns={k: v['sql_age_ns']-age for k, v in actual.items()}))
    return dict(actual=actual, projections=projections)


def main():
    root = Path(os.environ['RESULTS'])
    candidate = 'rust_matching' if os.getenv('SCHEDULER_MATCHING_PAIR') == 'true' else 'rust_history'
    result = report(root, candidate)
    print('### Original SQL checks (30 s limit)')
    print('| Lane | Strict elapsed (s) | Original result |\n|---|---:|---|')
    for lane, row in result['actual'].items():
        verdict = 'pass' if row['strict'] else 'fail'
        print(f"| {lane} | {row['strict_elapsed_ns']/SECOND:.6f} | {verdict} |")
    print('\n### Historical SQL observations at equal heartbeat ages')
    print('Offsets include diagnostic recovery after misses. They do not change the original checks.')
    print(f'| Anchor | Wait age (s) | Deadline age (s) | Go offset (s) | {candidate} offset (s) |')
    print('|---|---:|---:|---:|---:|')
    for row in result['projections']:
        offsets = row['sql_offset_ns']
        print(f"| {row['anchor']} | {row['wait_age_ns']/SECOND:.6f} | {row['deadline_age_ns']/SECOND:.6f} "
              f"| {offsets['baseline']/SECOND:.6f} | {offsets[candidate]/SECOND:.6f} |")
    (root / 'scheduler-equal-age-sql.json').write_text(json.dumps(result, indent=2) + '\n')


if __name__ == '__main__':
    main()
