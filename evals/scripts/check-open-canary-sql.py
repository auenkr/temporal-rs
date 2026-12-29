"""Bind each pair of held SQL snapshots to the released and completed SDK run."""
import json
import os
import sys
import uuid
from pathlib import Path

root = Path(sys.argv[1])
mode = os.environ['CANARY_CRASH']
activity_mode = os.getenv('CANARY_ACTIVITY_CRASH', 'false')
if mode not in ('true', 'false') or activity_mode not in ('true', 'false'):
    raise ValueError('invalid handoff mode')
crash = mode == 'true'
held = activity_mode == 'true'
if held and not crash:
    raise ValueError('activity barrier without crash')
seen = set()
for arm in ('frontend', 'history', 'matching', 'worker'):
    live = root / arm / 'live'
    if len(list(live.glob('*-sql.json'))) != 4:
        raise ValueError(f'{arm}: incomplete SQL snapshot set')
    for workflow in ('canary-01', 'canary-02'):
        before, after = [json.loads((live / f'{workflow}-{stage}-sql.json').read_text())
                         for stage in ('before', 'after')]
        released = json.loads((live / f'{workflow}.resume').read_text())
        ledger = json.loads((root / arm / f'{workflow}.result').read_text())
        run = before['Run']
        record = live / f'{workflow}-death.json'
        if crash:
            death = json.loads(record.read_text())
            if (death['role'], death['workflow'], death['run'], death['signal']) != (arm, workflow, run, 'SIGKILL'):
                raise ValueError(f'{arm}/{workflow}: SQL and SIGKILL identity mismatch')
        elif record.exists():
            raise ValueError(f'{arm}/{workflow}: unexpected SIGKILL evidence')
        if (before != after or before['Workflow'] != workflow or run in seen
                or [workflow, run] != released or released != ledger[:2]
                or before['Shard'] < 1 or len(bytes.fromhex(before['HistorySHA256'])) != 32):
            raise ValueError(f'{arm}/{workflow}: SQL handoff mismatch')
        for key in ('Run', 'Branch', 'Namespace'):
            if str(uuid.UUID(before[key])) != before[key]:
                raise ValueError(f'{arm}/{workflow}: invalid {key}')
        if ('Pending' in before) != held:
            raise ValueError(f'{arm}/{workflow}: wrong pending activity mode')
        for stage in ('before', 'after'):
            path = live / f'{workflow}-{stage}-open'
            events = json.loads((path / f'{run}.json').read_text())['events']
            if len(events) < 4 or len(events) + 1 != before['Next']:
                raise ValueError(f'{arm}/{workflow}: SDK prefix mismatch')
            if held:
                activity = before['Pending']
                desc = json.loads((path / 'describe.json').read_text())
                pending, = desc['pendingActivities']
                schedule, = [e for e in events if 'activityTaskScheduledEventAttributes' in e]
                attrs = schedule['activityTaskScheduledEventAttributes']
                callback = json.loads((live / f'{workflow}-attempt-2.json').read_text())
                if not (activity['ID'] == pending['activityId'] == attrs['activityId']
                        and activity['Type'] == pending['activityType']['name'] == 'Retry'
                        and activity['Attempt'] == pending['attempt'] == 2
                        and pending['state'] == 'PENDING_ACTIVITY_STATE_STARTED'
                        and activity['Queue'] == 'sdk-canary' and activity['Request'] and activity['Identity']
                        and activity['Started'] == -124 and activity['StartNanos'] > 0
                        and activity['Schedule'] == int(schedule['eventId'])
                        and callback == [workflow, run, activity['ID'], 2]):
                    raise ValueError(f'{arm}/{workflow}: pending activity SQL mismatch')
        seen.add(run)
        print(arm, workflow, run, 'unchanged SQL snapshots linked to SDK release and ledger')
print('16 open SQL snapshots across 8', 'SIGKILL' if crash else 'graceful',
      'pending activity' if held else 'signal-wait', 'handoffs verified')
