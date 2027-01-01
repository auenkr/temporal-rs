phase = os.environ['OUTAGE']
proof = json.loads((root / 'restored.json').read_text())
require(proof['phase'] == phase and proof['refused'] >= 1, 'journal outage')
rows, denied = map(json.loads, (root / 'outcomes.txt').read_text().splitlines())
ids = data['runs.json']
ns = data['before.json']['worker']['namespace']
page_cut = os.environ.get('RECOVERY') == 'page'
expected_runs = {ids[t] for t in targets}
first = expected_runs
if page_cut:
    pages = json.loads((root / 'pages.json').read_text())
    require([p['page'] for p in pages] == list(range(6)), 'six pages')
    require(sorted(pair for p in pages for pair in p['members']) == sorted([[ns+'-'+t, ids[t]] for t in targets]), 'exact pages')
    first = {r for p in pages[:2] for _, r in p['members']}
    require(pages[2]['members'][0][1] == proof['target'], 'interrupted selection')
    token = ''
    for i, p in enumerate(pages):
        committed = i == 2 and phase.startswith('after')
        require(p['attempt'] == (1 if i < 2 or committed else 3) and p['replayed'] == committed, 'page provenance')
        require(p['job'] == ids['cancel-job'] and len(p['members']) == (1 if i == 5 else 2), 'page binding')
        require(p['token'] == token and bool(p['outgoing']) == (i < 5), 'cursor chain')
        token = p['outgoing']
    for attempt in (2, 3):
        point = data[f'retry-{attempt}.json']
        pending = point['PendingSelection']
        require(point['Attempt'] == attempt and point['Run'] == pending['run'] == ids['cancel-job'], 'pending job')
        require(pending['page'] == 2 and json.loads(pending['members']) == pages[2]['members'], 'original selection')
        require(base64.b64decode(point['PageToken']).hex() == base64.b64decode(pending['incoming']).hex() == pages[2]['token'] and
                base64.b64decode(pending['outgoing']).hex() == pages[2]['outgoing'], 'pending cursors')
    if foreign:
        expected_runs.remove(foreign)
        require(foreign == proof['target'], 'competitor target')
        workflow = pages[2]['members'][0][0]
        def race_id(suffix):
            return str(uuid.uuid5(uuid.UUID(int=0), f'{ns}-cancel-job{suffix}:cancel:{workflow}:{foreign}'))
        require(denied == [dict(job_run=ids['cancel-job'], target=foreign, expected=race_id(''), winner=race_id('-other'), reason='foreign winner')], 'foreign page winner')
require(len(rows) == len(expected_runs) and {r['target'] for r in rows} == expected_runs, 'intent set')
require(len(denied) == int(phase.endswith('competitor')), 'denial count')
log, = (root / arm).glob('*-worker-rust.log')
trace = [line.split('Dispatching journal cancellation ')[1][:36] for line in log.read_text().splitlines()
         if 'Dispatching journal cancellation ' in line]
expected = []
for row in rows:
    run = row['target']
    name, = [t for t in targets if ids[t] == run]
    def request(suffix):
        return str(uuid.uuid5(uuid.UUID(int=0), f'{ns}-cancel-job{suffix}:cancel:{ns}-{name}:{run}'))
    require(row['request'] == request('') and row['job_run'] == ids['cancel-job'] and row['attempt'] == (1 if run in first else 3), 'intent binding')
    if run == foreign:
        require(proof['target'] == run and not row['confirmed'] and row['winner'] is None, 'foreign credit')
        require(denied == [dict(job_run=ids['cancel-job'], target=run, expected=request(''), winner=request('-other'), reason='foreign winner')], 'foreign winner')
    else:
        require(row['confirmed'] and row['winner'] == request(''), 'confirmation')
        require(row['recovered'] == (phase == 'outcome' and proof['target'] == run), 'postflight reconciliation')
        expected.append(request(''))
require(sorted(trace) == sorted(expected), ('dispatch mismatch', trace, expected))
print(phase, 'restored', proof, 'worker dispatches', len(trace), 'failed', len(denied), 'effects 11 exclusions 2')
if os.environ.get('RECOVERY') == 'activity':
    pages = json.loads((root / 'pages.json').read_text())
    require([p['page'] for p in pages] == list(range(6)), 'page chain')
    require(all(p['job'] == ids['cancel-job'] and p['attempt'] == 1 and p['replayed'] == (p['page'] == 5) for p in pages), 'replayed last page only')
    require(sorted(pair for p in pages for pair in p['members']) == sorted([[ns+'-'+t, ids[t]] for t in targets]), 'exact pages')
    require(pages[-1]['members'][0][1] == proof['target'], 'interrupted last intent')
    for attempt in (2, 3):
        point = data[f'retry-{attempt}.json']
        require(point['Attempt'] == attempt and point['Run'] == ids['cancel-job'] and
                base64.b64decode(point['PageToken']).hex() == pages[-1]['token'], 'retry cursor')
    failures = [line for line in log.read_text().splitlines() if 'Failed to process batch operation task' in line and 'batch target journal temporarily unavailable' in line]
    require(len(failures) == 51 and all(proof['target'] in line for line in failures), ('target retry budget', len(failures)))
    print('51 target errors, scheduled retries 2 and 3, recovered page 5 on activity attempt 3')
