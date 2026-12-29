"""Check application process death and retry independently of server identity."""
import base64
import copy
import json
import os
from pathlib import Path
import runpy
import sys

sdk = runpy.run_path(str(Path(__file__).with_name('check-sdk-canary.py')))
load, require = sdk['load'], sdk['require']


def verify(root, run, events, records):
    first, second = [records[f'{root}-{i}.json'] for i in (1, 2)]
    death = records[f'{root}-death.json']
    require(death == {'pickup': first, 'signal': 'SIGKILL'}, 'wrong death')
    require(first['PID'] != second['PID'], 'same application PID')
    for attempt, row in enumerate((first, second), 1):
        pid = records[f'{root}-pid-{attempt}.json']
        require(type(pid) is int and pid > 0 and row == dict(Workflow=root, Run=run, Activity=first['Activity'],
                Attempt=attempt, Identity=f'sdk-app-{pid}', PID=pid), 'application identity')
    desc = records[f'{root}-describe.json']
    info = desc['workflowExecutionInfo']
    pending, = desc['pendingActivities']
    require(info['execution'] == dict(workflowId=root, runId=run)
            and info['status'] == 'WORKFLOW_EXECUTION_STATUS_RUNNING'
            and pending['state'] == 'PENDING_ACTIVITY_STATE_STARTED'
            and pending['attempt'] == 1 and pending['activityId'] == first['Activity']
            and pending['activityType']['name'] == 'Retry', 'missing started barrier')
    scheduled, started, completed = [e for e in events if e['eventType'].startswith('EVENT_TYPE_ACTIVITY_TASK_')]
    attrs = scheduled['activityTaskScheduledEventAttributes']
    start = started['activityTaskStartedEventAttributes']
    end = completed['activityTaskCompletedEventAttributes']
    require(attrs['activityId'] == first['Activity'] and attrs['activityType']['name'] == 'Retry'
            and attrs['startToCloseTimeout'] == '10s' and attrs['retryPolicy']['maximumAttempts'] == 2
            and start['scheduledEventId'] == end['scheduledEventId'] == scheduled['eventId']
            and end['startedEventId'] == started['eventId'], 'activity links')
    require(start['attempt'] == 2 and start['identity'] == second['Identity']
            and end['identity'] == second['Identity'], 'wrong retry worker')
    require(start['lastFailure']['timeoutFailureInfo']['timeoutType'] == 'TIMEOUT_TYPE_START_TO_CLOSE',
            'wrong retry reason')
    payload, = end['result']['payloads']
    require(json.loads(base64.b64decode(payload['data'], validate=True)) == root + '/attempt-2', 'activity result')


folder = Path(sys.argv[1])
require(not os.path.samefile(os.environ['GO_SERVER'], os.environ['RUST_SERVER']), 'same server')
arms = ['gggg', 'rrrr']
rust_worker = os.getenv('CANARY_APP_RUST_WORKER') == 'true'
require(not rust_worker or os.getenv('CANARY_APP_MIXED') == 'true', 'expected mixed mode')
if os.getenv('CANARY_APP_MIXED') == 'true':
    arms = [arm for arm in sdk['ARMS'] if arm.endswith('r' if rust_worker else 'g')]
    require(len(arms) == 8 and (folder / 'arms.txt').read_text().splitlines() == arms, 'wrong mixed plan')
require({p.name for p in folder.iterdir() if p.is_dir()} == set(arms), 'wrong arms')
seen, namespaces = set(), set()
for arm in arms:
    data = sdk['read'](folder / arm)
    runs = sdk['validate'](data, arm)
    sdk['controls'](data, arm)
    ns = data['before.json']['frontend']['namespace']
    if rust_worker:
        require(data['before.json']['worker']['batch_namespace'] == ns, 'worker scope')
    require(ns.startswith('evals-canary-') and ns not in namespaces and seen.isdisjoint(runs), 'shared evidence')
    namespaces.add(ns)
    seen.update(runs)
    actual = sdk['outcomes'](data, runs)
    if arm == arms[0]:
        baseline = actual
    require(actual == baseline, 'application outcomes diverged')
    records = sdk['read'](folder / arm / 'application')
    require(len(records) == 18, 'wrong evidence count')
    for root in data['plan.json']:
        run = data[root + '.result'][1]
        events = data[run + '.json']['events']
        verify(root, run, events, records)
        for reason in ('wrong death', 'same application PID', 'missing started barrier', 'wrong retry reason'):
            bad, history = copy.deepcopy(records), copy.deepcopy(events)
            if reason == 'wrong death':
                bad[root + '-death.json']['signal'] = 'SIGTERM'
            elif reason == 'same application PID':
                bad[root + '-2.json']['PID'] = bad[root + '-1.json']['PID']
            elif reason == 'missing started barrier':
                bad[root + '-describe.json']['pendingActivities'][0]['attempt'] = 2
            else:
                start = next(e['activityTaskStartedEventAttributes'] for e in history if 'activityTaskStartedEventAttributes' in e)
                start['lastFailure']['timeoutFailureInfo']['timeoutType'] = 'TIMEOUT_TYPE_HEARTBEAT'
            try:
                verify(root, run, history, bad)
            except ValueError as err:
                require(str(err) == reason, 'unrelated rejection')
            else:
                raise ValueError('accepted ' + reason)
        print(arm, root, run, 'SIGKILL', records[root + '-1.json']['PID'],
              'StartToClose attempt=2', records[root + '-2.json']['PID'], 'controls=4')
require(len(seen) == 9 * len(arms), 'wrong run count')
print(f'{3 * len(arms)} SDK application worker recoveries, {len(seen)} closed runs, '
      f'{26 * len(arms)} rejection controls passed')
