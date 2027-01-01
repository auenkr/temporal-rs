"""Reconcile only exact runs against journal ownership and public History."""
import os
from checkpoint_checks import arm, before, ids, job, json, ns, read, rows, selected

fixture = read('fixture')
old, new, foreign = (fixture[k] for k in ('original', 'replacement', 'external'))
assert ids[fixture['name']] == old and old in selected and new not in ids.values()
assert foreign in ids.values() and foreign not in selected
reader = read('reader')
assert reader == read('reconciled')
assert before['frontend']['impl'] == 'go' and reader['frontend']['impl'] == 'rust'
assert before['frontend']['pid'] != reader['frontend']['pid']
swap_history = os.environ.get('SWAP_HISTORY') == 'true'
for role in (('matching', 'worker') if swap_history else ('history', 'matching', 'worker')):
    assert reader[role] == before[role]
# checkpoint_checks already validated deterministic request IDs, winners,
# job run, confirmed flags, page chain and the full Worker dispatch trace.
owned = {r['target']: r['winner'] for r in rows}
assert fixture['request'] not in owned.values()
targets = {run: ns+'-'+name for name,run in ids.items() if name.startswith('target-')}
assert foreign in targets


def classify(run, history, owners, *, complete=True):
    if not complete or not history:
        return 'unknown'
    events = history['events']
    start = events[0]['workflowExecutionStartedEventAttributes']
    if start.get('originalExecutionRunId') != run:
        return 'unknown'
    calls = [e['workflowExecutionCancelRequestedEventAttributes'] for e in events
             if 'workflowExecutionCancelRequestedEventAttributes' in e]
    if not calls and run not in owners and not any(
            e['eventType'].startswith('EVENT_TYPE_WORKFLOW_EXECUTION_') for e in events[1:]):
        return 'remaining'
    if len(calls) != 1 or events[-1]['eventType'] != 'EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED':
        return 'unknown'
    source = calls[0].get('identity'), calls[0].get('cause')
    if run in owners and selected.get(run) == targets[run] and source == ('batch-canceler','scoped cancellation'):
        return 'confirmed'
    if run not in owners and source == ('competing-client','external cancellation'):
        return 'external'
    return 'unknown'


snapshots = []
for frontend in ('go','rust'):
    directory = arm / (frontend+'-status')
    def load(key):
        return json.loads((directory / (key+'.json')).read_text())
    unavailable = load('unavailable')
    assert unavailable['run'] == old and unavailable['error']
    assert load('batch') == read('batch') and load(job) == read(job)
    histories = {run:load(run) for run in [*ids.values(),new] if run != old}
    for run in ids.values():
        if run not in (old,foreign):
            assert histories[run] == read(run), run
    assert classify(new,histories[new],owned) == 'remaining'
    assert classify(old,histories[new],owned) == 'unknown'
    if os.environ.get('PAGED_HISTORY') == 'true':
        prefix = load('partial')
        ends = load('ends')
        original = read(old)['events']
        assert len(ends) >= 2 and ends == sorted(ends) and ends[-1] == len(original)
        interrupted = 4 if os.environ.get('LOST_HISTORY_PAGE') == 'true' else 2
        assert len(ends) >= interrupted
        boundary = ends[interrupted-2]
        assert 0 < boundary < len(original) and prefix['events'] == original[:boundary]
        cancel, = [i for i,event in enumerate(original) if 'workflowExecutionCancelRequestedEventAttributes' in event]
        assert cancel >= boundary
        if interrupted == 4:
            lost = load('lost')
            assert lost['run'] == old and lost['input'] == load('issued') and lost['hasMore']
            assert load('prefix-ends') == ends[:3]
            assert boundary <= cancel < ends[3]
            assert lost['history']['events'] == original[boundary:ends[3]]
            print(frontend, 'lost successful page matched replay', boundary+1, 'through', ends[3])
        assert classify(old,prefix,{},complete=False) == 'unknown'
        histories[old] = prefix
        print(frontend, 'page ends', ends, 'cancel event', cancel+1, 'interrupted page', interrupted)
    reports = []
    for recovered in (False,True):
        if recovered:
            histories[old] = load(old)
            assert histories[old] == read(old)
            assert classify(old,histories[old],{}) == 'unknown'
        report = {k:[] for k in ('confirmed','unknown','remaining','external')}
        for run in targets:
            report[classify(run,histories.get(run),owned,complete=run != old or recovered)].append(run)
        assert set(report['confirmed']) == set(owned) - (set() if recovered else {old})
        assert report['unknown'] == ([] if recovered else [old])
        assert report['external'] == [foreign]
        assert set(report['remaining']) == set(targets) - set(owned) - {foreign}
        reports.append(report)
        print(frontend, 'restored' if recovered else 'unavailable', {k:len(v) for k,v in report.items()})
    snapshots.append((histories,reports))
    (directory/'reconciliation.json').write_text(json.dumps({'job':job,'excluded_replacement':new,
        'unavailable':reports[0],'restored':reports[1]},indent=2))
assert snapshots[0] == snapshots[1]
print('Both Frontends agree on 15 histories, original-only attribution, no redispatch')
