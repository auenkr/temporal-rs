phase = os.environ['OUTAGE']
proof = json.loads((root / 'restored.json').read_text())
require(proof['phase'] == phase and proof['refused'] >= 1, 'journal outage')
rows, denied = map(json.loads, (root / 'outcomes.txt').read_text().splitlines())
ids = data['runs.json']
ns = data['before.json']['worker']['namespace']
require(len(rows) == 11 and {r['target'] for r in rows} == {ids[t] for t in targets}, 'intent set')
require(len(denied) == int(phase == 'competitor'), 'denial count')
log, = (root / arm).glob('*-worker-rust.log')
trace = [line.split('Dispatching journal cancellation ')[1][:36] for line in log.read_text().splitlines()
         if 'Dispatching journal cancellation ' in line]
expected = []
for row in rows:
    run = row['target']
    name, = [t for t in targets if ids[t] == run]
    def request(suffix):
        return str(uuid.uuid5(uuid.UUID(int=0), f'{ns}-cancel-job{suffix}:cancel:{ns}-{name}:{run}'))
    require(row['request'] == request('') and row['job_run'] == ids['cancel-job'] and row['attempt'] == 1, 'intent binding')
    if run == foreign:
        require(proof['target'] == run and not row['confirmed'] and row['winner'] is None, 'foreign credit')
        require(denied == [dict(job_run=ids['cancel-job'], target=run, expected=request(''), winner=request('-other'), reason='foreign winner')], 'foreign winner')
    else:
        require(row['confirmed'] and row['winner'] == request(''), 'confirmation')
        require(row['recovered'] == (phase == 'outcome' and proof['target'] == run), 'postflight reconciliation')
        expected.append(request(''))
require(sorted(trace) == sorted(expected), ('dispatch mismatch', trace, expected))
print(phase, 'restored', proof, 'worker dispatches', len(trace), 'failed', len(denied), 'effects 11 exclusions 2')
