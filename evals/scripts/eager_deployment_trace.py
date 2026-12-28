"""Check the sequential deployment fixture, including its terminal workflow task."""
import json
from pathlib import Path
import sys

WFT = 'RespondWorkflowTaskCompleted'
START = 'RecordActivityTaskStarted'
DONE = 'RespondActivityTaskCompleted'


def check(name, rows):
    changed = name.endswith(('-rollout', '-replace'))
    order = ([WFT] if changed else []) + [WFT, START, DONE, DONE, WFT]
    assert [r['method'].rsplit('/', 1)[-1] for r in rows] == order, (name, 'delivery order')
    schedule, pickup, inline, queued, terminal = rows[-5:]
    run = schedule['run']
    auto = name.startswith('eager-auto')
    for i, row in enumerate(rows):
        assert run and row['run'] == run, (name, 'run')
        assert row['deployment'] == name, (name, 'deployment')
        assert row['version'] == ('green' if changed and auto and i else 'blue'), (name, 'build')
        phase = name + '-resumed' if name.endswith('-replace') and i else name
        assert row['scenario'] == phase, (name, 'phase')
        if order[i] == WFT:
            assert row['behavior'] == ('AutoUpgrade' if auto else 'Pinned'), (name, 'behavior')
            if row is not schedule:
                assert not row['requests'] and not row['grants'], (name, 'unexpected grant')
    assert [item['id'] for item in schedule['requests']] == ['inline', 'queued'], (name, 'requests')
    assert all(item['queue'] == pickup['queue'] for item in schedule['requests']), (name, 'queue')
    assert len(schedule['grants']) == 1, (name, 'grant count')
    event = 9 if changed else 5
    for delivery, completion, activity, number in (
        (schedule['grants'][0], inline, 'inline', event), (pickup, queued, 'queued', event + 1)
    ):
        for row in (delivery, completion):
            assert (row['run'], row['id'], row['event'], row['attempt']) == (run, activity, number, 1), (name, 'link')
    assert inline['worker'] == name and pickup['worker'] == queued['worker'] == name + '-poller', (name, 'worker')


def verify_traces(lines, names):
    if not __debug__:
        raise RuntimeError("assertions required")
    traces = {name: [] for name in names}
    for line in lines:
        row = json.loads(line)
        name = row['scenario'].removesuffix('-resumed')
        if name in traces and row['method'].rsplit('/', 1)[-1] in (WFT, START, DONE):
            traces[name].append(row)
    for name, rows in traces.items():
        check(name, rows)
    return traces


def negative_controls(name, rows):
    def reject(reason, mutated):
        try:
            check(name, mutated)
        except AssertionError as exc:
            if exc.args == ((name, reason),):
                return
            raise
        raise AssertionError((name, 'accepted mutation', reason))

    schedule, pickup, inline, queued, terminal = rows[-5:]
    reject('deployment', rows[:-4] + [dict(pickup, deployment='wrong'), inline, queued, terminal])
    reject('build', rows[:-1] + [dict(terminal, version='blue' if terminal['version'] == 'green' else 'green')])
    reject('delivery order', rows[:-1])
    reject('delivery order', rows[:-2] + [terminal, queued])
    reject('run', rows[:-1] + [dict(terminal, run='other')])
    reject('delivery order', rows[:-3] + [pickup] + rows[-3:])
    reject('grant count', rows[:-5] + [dict(schedule, grants=schedule['grants'] * 2)] + rows[-4:])
    reject('link', rows[:-2] + [inline, terminal])
    reject('link', rows[:-4] + [dict(pickup, event=inline['event']), inline, dict(queued, event=inline['event']), terminal])


if __name__ == '__main__':
    names = [f'eager-{behavior}{suffix}' for behavior in ('auto', 'pinned')
             for suffix in ('', '-partial', '-rollout', '-out-replace', '-back-replace')]
    for side in ('go', 'rust'):
        path = Path(sys.argv[1]) / 'history-peers' / side / 'calls.jsonl'
        for name, rows in verify_traces(path.read_text().splitlines(), names).items():
            negative_controls(name, rows)
            print(side, name, 'accepted original and rejected nine mutations')
