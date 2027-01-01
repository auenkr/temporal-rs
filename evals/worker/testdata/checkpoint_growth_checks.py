"""Compare the pre-growth snapshot, source replay and destination replay."""
from checkpoint_cross_checks import arm, before, json, reader
from checkpoint_evidence import classify, ids, owned

seen = set(ids.values())
for source, stage in [('go',before),('rust',reader)]:
    folder = arm / ('growing-'+source)
    def load(key):
        return json.loads((folder / (key+'.json')).read_text())
    old, new = [(folder/key).read_text() for key in ('original','replacement')]
    assert old != new and not seen.intersection((old,new))
    seen.update((old,new))
    assert not (folder/'.cursor').exists()
    issued, lost = load('issued'), load('lost')
    assert lost['run'] == old and lost['input'] == issued and len(issued) == 64
    original, prefix = load(old), load('prefix')
    initial = original['events']
    assert prefix['events'] == initial[:len(prefix['events'])] and len(prefix['events']) < len(initial)
    assert len(initial) == 4 and len(prefix['events']) == 2
    assert initial[-1]['eventType'] == 'EVENT_TYPE_WORKFLOW_TASK_COMPLETED'
    assert classify(old,prefix,owned,complete=False) == 'unknown'
    for phase in ('control','resume'):
        assert load(phase+'-token') == issued
        ends = load(phase+'-ends')
        snapshot = load(phase)
        fresh = load(phase+'-fresh/'+old)
        other = load(phase+'-fresh/'+new)
        print(source,stage['history']['impl'],phase,'ends',ends,'original',len(initial),'fresh',len(fresh['events']))
        # Pinned Go refreshes the last page with one persistence page of growth.
        assert ends == [2,3,4,6] and lost['history']['events'] == initial[2:3]
        events = fresh['events']
        assert len(events) == 9 and snapshot['events'] == events[:6]
        assert classify(old,snapshot,owned) == 'unknown'
        assert events[5]['eventType'] == 'EVENT_TYPE_WORKFLOW_TASK_SCHEDULED'
        assert events[:len(initial)] == initial and [int(e['eventId']) for e in events] == list(range(1,len(events)+1))
        assert [i for i,e in enumerate(events) if 'workflowExecutionCancelRequestedEventAttributes' in e] == [len(initial)]
        assert classify(old,fresh,owned) == 'external' and classify(old,other,owned) == 'unknown'
        assert classify(new,other,owned) == 'remaining'
    assert load('control') == load('resume')
    for run in (old,new):
        assert load('control-fresh/'+run) == load('resume-fresh/'+run)
    (folder/'report.json').write_text(json.dumps(dict(original=old,replacement=new,partial='unknown',
        snapshot='unknown',fresh='external',worker_credit=0),indent=2))
    print(source,'bounded growth matched, fresh external cancellation, replacement excluded, zero credit')
