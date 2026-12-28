"""Join actual eager returns and Matching starts to completion tokens per run."""
from collections import Counter
import json
import os
from pathlib import Path
import subprocess
import sys
from eager_deployment_trace import negative_controls, verify_traces

results = Path(sys.argv[1])
expected = Counter(workflow_activity=1, child_workflow=1, cancellation=1, visibility_list=3)
focused = expected.copy()
persisted = {}
controls = ["eager-optout", "eager-disabled", "eager-denied", "eager-malformed", "eager-error", "eager-paused"]
expected.update(controls)
expected["eager-mixed"] = 3
cancel = "history_eager_cancel"
expected[cancel] = 3
versioned = ["eager-legacy", "eager-assigned"]
expected.update({name: 2 for name in versioned})
cross = ["eager-cross-legacy", "eager-cross-assigned"]
expected.update({cross[0]: 1, cross[1]: 2})
different = ["eager-cross-different-legacy", "eager-cross-different-assigned"]
cross.extend(different)
expected.update({different[0]: 1, different[1]: 2})
redirect = ["eager-cross-redirect", "eager-cross-redirect-denied"]
cross.extend(redirect)
expected.update({redirect[0]: 2, redirect[1]: 1})
deployments = ["eager-pinned", "eager-auto"]
partial = [name + "-partial" for name in deployments]
rollout = [name + "-rollout" for name in deployments]
replacements = [f'{name}-{direction}-replace' for name in deployments for direction in ('out', 'back')]
rollout.extend(replacements)
deployments.extend(partial)
deployments.extend(rollout)
expected.update({name: 2 for name in deployments})
fallbacks = Counter(controls + ["eager-mixed"] + versioned + cross + deployments)
prefix = '/temporal.server.api.historyservice.v1.HistoryService/'


def delivery(name, row):
    assert row['run'] and row['id'] and row['event'] > 0 and row['attempt'] == 1, row
    return name, row['run'], row['id'], row['event']


for label, side in [('baseline', 'go'), ('rust_history', 'rust')]:
    run = json.loads((results / (label + '.json')).read_text())
    assert run['status'] == 'passed' and run['commit'] == os.environ['GITHUB_SHA']
    assert [s['name'] for s in run['scenarios']] == list(expected)
    folder = results / 'history-peers' / side
    current = side
    pid = run['services']['history']['pid']
    seen = {pid}
    for scenario in run['scenarios']:
        assert scenario['status'] == 'passed' and len(scenario['latencies_ms']) == 1
        name = scenario['name']
        for resumed in ([False, True] if name in replacements else [False]):
            phase = name
            if resumed:
                phase += '-resumed'
                current = side if name.endswith('-back-replace') else 'go'
            proof = json.loads((folder / phase / 'history-baseline' / current / 'target.json').read_text())
            assert proof['commit'] == run['commit'] and proof['listener']['address'] == '127.0.0.1:7234'
            if resumed:
                pid = proof['services']['history']['pid']
                assert pid not in seen, proof
                seen.add(pid)
            for service in ('frontend', 'history', 'matching', 'worker'):
                assert proof['services'][service]['pid'] == (pid if service == 'history' else run['services'][service]['pid'])
                assert proof['services'][service]['impl'] == (current if service == 'history' else 'go')
    assert current == side and len(seen) == 5
    requests, grants, starts, completions = [], [], [], []
    canceled_runs = []
    destinations, polls, rejected = {}, {}, {}
    followups = {}
    workflow_counts = Counter()
    replacement_runs = {}
    lines = (folder / 'calls.jsonl').read_text().splitlines()
    for name, rows in verify_traces(lines, deployments).items():
        negative_controls(name, rows)
    for line in lines:
        row = json.loads(line)
        name = row['scenario'].removesuffix('-resumed')
        resumed = name != row['scenario']
        assert not resumed or name in replacements, row
        assert name in expected and row['peer'] == '127.0.0.1:7234', row
        assert row['method'].startswith(prefix)
        method = row['method'][len(prefix):]
        if method not in ('RespondWorkflowTaskCompleted', 'RecordActivityTaskStarted', 'RespondActivityTaskCompleted'):
            continue
        if name in (cross[0], different[0]) and method == "RespondWorkflowTaskCompleted" and row["code"] == "InvalidArgument":
            assert row["caller"] == "frontend" and row["versioned"] and row["build"] == name and not row["grants"], row
            assert row["message"] == "BadScheduleActivityAttributes: Activity with UseCompatibleVersion cannot run on different task queue.", row
            item, = row["requests"]
            assert item["id"] == "compatible" and item["eager"] and item["compatible"] and item["queue"].startswith("destination-"), row
            assert name not in rejected and row["run"], row
            rejected[name] = row["run"]
            continue
        assert row['code'] == 'OK' and not row['message'], row
        assert row['caller'] == ('matching' if method == 'RecordActivityTaskStarted' else 'frontend'), row
        if name in deployments:
            if name in replacements:
                assert resumed == bool(workflow_counts[name]), row
                if not resumed:
                    assert method == 'RespondWorkflowTaskCompleted' and not row['requests'] and row['run'], row
                    replacement_runs[name] = row['run']
                assert row['run'] == replacement_runs[name], row
            build = "green" if name in rollout and name.startswith('eager-auto') and workflow_counts[name] else "blue"
            assert row["deployment"] == name and row["version"] == build, row
            if method == "RespondWorkflowTaskCompleted":
                workflow_counts[name] += 1
                assert row["behavior"] == ("Pinned" if name.startswith("eager-pinned") else "AutoUpgrade"), row
                if row["requests"]:
                    assert [a["id"] for a in row["grants"] or []] == ["inline"], row
            else:
                assert row["worker"] == (name if row["id"] == "inline" else name + "-poller"), row
        if method == 'RespondWorkflowTaskCompleted':
            scheduled = row['requests'] or []
            if name == cancel and scheduled:
                ids = [item["id"] for item in scheduled]
                assert ids == (["removed"] if not canceled_runs else ["removed", "survivor"]), row
                assert row["run"] and row["run"] not in canceled_runs, row
                canceled_runs.append(row["run"])
            if name in versioned + cross and scheduled:
                assert row["versioned"] and row["build"] == name, row
                wanted = [("default", False), ("compatible", True)][:expected[name]]
                if name == redirect[1]:
                    wanted = [("compatible", True)]
                assert [(a["id"], a["compatible"]) for a in scheduled] == wanted, row
                assert [a["id"] for a in row["grants"] or []] == (["compatible"] if expected[name] == 2 else []), row
                if name in cross:
                    queue, = {a["queue"] for a in scheduled}
                    assert queue.startswith("destination-"), row
                    destinations[row["run"]] = queue
            if name in redirect and not scheduled:
                assert row['versioned'] and row['build'] == ('terminal' if name == redirect[1] else name), row
                assert name not in followups, row
                followups[name] = row['run']
            for item in scheduled:
                assert item['eager'] == (name != 'eager-optout' and not (name in deployments and name not in partial and item['id'] == 'queued')), row
                requests.append((name, row['run'], item['id']))
            for grant in row['grants'] or []:
                assert grant['run'] == row['run'] and grant['id'] in [a['id'] for a in scheduled], row
                grants.append(delivery(name, grant))
        elif method == 'RecordActivityTaskStarted':
            starts.append(delivery(name, row))
            if name in cross:
                assert row["id"] == ("compatible" if name == redirect[1] else "default"), row
                polls[row["run"]] = row["queue"]
                if name in redirect:
                    assert row['worker'] == row['pollBuild'] == 'terminal' and row['redirectFrom'] == name, row
                if name in different:
                    assert row["worker"] == "destination-" + name, row
                    assert row["pollBuild"] == ("" if name == different[0] else row["worker"]), row
        else:
            if name in redirect:
                worker = name if name == redirect[0] and row['id'] == 'compatible' else 'terminal'
                assert row['worker'] == row['build'] == worker, row
            if name in different:
                worker = name if row["id"] == "compatible" else "destination-" + name
                assert row["worker"] == row["build"] == worker, row
            completions.append(delivery(name, row))
    assert set(rejected) == {cross[0], different[0]} and set(rejected.values()).isdisjoint(destinations), rejected
    assert len(destinations) == len(cross) and destinations == polls, (destinations, polls)
    assert set(followups) == set(redirect) and all(run_id in polls for run_id in followups.values()), followups
    print(side, 'requests', requests, 'returned', grants, 'matching', starts, 'completed', completions)
    assert Counter(key[0] for key in requests) == expected and len(set(requests)) == sum(expected.values())
    # Both runs cancel schedule 5 in the scheduling task. Only the second has a survivor.
    assert len(canceled_runs) == 2
    removed = Counter((cancel, run_id, "removed") for run_id in canceled_runs)
    assert [k for k in grants if k[0] == cancel] == [(cancel, canceled_runs[1], "survivor", 6)]
    assert Counter(requests) == removed + Counter(key[:3] for key in grants + starts)
    assert Counter(grants + starts) == Counter(completions)
    assert Counter(key[0] for key in starts) == fallbacks
    assert Counter(key[0] for key in grants) == expected - fallbacks - Counter({cancel: 2})
    assert [(k[2], k[3]) for k in grants if k[0] == "eager-mixed"] == [("first", 5), ("last", 7)]
    assert [(k[2], k[3]) for k in starts if k[0] == "eager-mixed"] == [("middle", 6)]
    logs = ''.join(path.read_text() for path in (results / (label + '-logs')).glob('*matching-go.log'))
    for mode in ('mixed', 'denied', 'malformed', 'error'):
        assert logs.count(f'eager grant control {mode} eager-{mode}-') == 1, mode
    assert logs.count('eager grant control denied destination-denied-') == 1
    for name in rollout:
        assert workflow_counts[name] == 3, workflow_counts
    for name in partial:
        assert logs.count('eager partial deployment grant ' + name) == 1, name
    print(side, "verified", len(grants), "inline grants,", len(starts), "fallback starts,", len(completions), "completions, two cancellations and two legacy cross-queue rejections")

    # Join only the original six single-activity runs. Mixed and canceled
    # schedules have different terminal conditions and retain their own gates.
    inline = [key for key in grants if key[0] in focused]
    assert Counter(key[0] for key in inline) == focused
    assert len({key[1] for key in inline}) == sum(focused.values())
    keys = [dict(Scenario=name, Run=run_id, Activity=activity, Scheduled=event, Route='inline')
            for name, run_id, activity, event in inline]
    rows = json.loads(subprocess.check_output(
        ['go', 'run', './scripts/testdata/eager_history.go', 'temporal_' + label],
        input=json.dumps(keys), text=True))
    assert Counter((r['Scenario'], r['Run'], r['Activity'], r['Scheduled']) for r in rows) == Counter(inline)
    for row in rows:
        ids = (row['Scheduled'], row['Started'], row['Completed'], row['Next'])
        assert ids == ((11, 12, 13, 18) if row['Scenario'] == 'cancellation' else (5, 6, 7, 12)), row
    persisted[side] = rows
    print(side, 'persisted activity events', rows)


def event_ids(rows):
    return Counter((r['Scenario'], r['Activity'], r['Scheduled'], r['Started'], r['Completed'], r['Next'])
                   for r in rows)


(results / 'history-peers' / 'activity-events.json').write_text(json.dumps(persisted, indent=2) + '\n')
assert event_ids(persisted['go']) == event_ids(persisted['rust']), persisted
