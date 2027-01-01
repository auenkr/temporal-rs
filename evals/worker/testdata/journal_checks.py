# Appended to the pinned checker by runtime_journal.py.
root = Path(sys.argv[1])
arm = 'gggr'
data = sdk['read'](root / arm)
hostname = (root / 'hostname.txt').read_text().strip()
handoff(data, arm, hostname)
mode = os.environ["JOURNAL_CASE"]
ns = data['before.json']['worker']['namespace']
ids = data['runs.json']
run = ids['cancel-job']
pages, intents, barrier, denied = [json.loads(line) for line in (root / 'journal.txt').read_text().splitlines()]
require([p['page'] for p in pages] == list(range(6)), 'page sequence')
require(pages[1]['replayed'] and pages[1]['attempt'] == 1, 'missing replay')
token = ''
selected = []
for p in pages:
    require(p['job_run'] == run and p['incoming'] == token and p['selector'] == data['before-adjusted.json']['query'], 'page binding')
    token = p['outgoing']
    require(bool(token) == (p['page'] < 5), 'cursor chain')
    require(len(p['members']) == (1 if p['page'] == 5 else 2), 'page size')
    selected.extend(p['members'])
for stage in ('partial', 'stopped'):
    require(base64.b64decode(data[stage+'.json']['PageToken']).hex() == pages[1]['incoming'], 'heartbeat cursor')
require(sorted(selected) == sorted([[ns+'-'+t, ids[t]] for t in targets]), 'exact membership')
require(set(data['requested.json']) == {w+'/'+r for w,r in selected[:3]}, 'first dispatches')
require(barrier == [{'job_run':run,'target':selected[3][1]}], 'fourth held')
foreign = selected[3][1] if mode == 'race' else None
check(data, arm, hostname)
by_run = {i['target']:i for i in intents}
loss = {'clean': None, 'race': 3, 'missing': 2}[mode]
require(len(by_run) == len(intents) == 11 - int(mode in ('race', 'missing')), 'intent count')
require(len(denied) == int(loss is not None), 'denied count')
requests = data.get('competitor.json', [])
require(len(requests) == (2 if mode == 'race' else 0), 'competing calls')
for index, (workflow, target) in enumerate(selected):
    def request(suffix):
        return str(uuid.uuid5(uuid.UUID(int=0), f'{ns}-cancel-job{suffix}:cancel:{workflow}:{target}'))
    if mode == 'race' and index in (2, 3):
        call = requests[index-2]
        require((call['workflow'], call['target'], call['request']) == (workflow, target, request('-other')), 'competitor binding')
        require(index == 2 or call['status'] == 'OK', 'competitor acceptance')
    if index == loss:
        reason = 'foreign winner' if foreign else 'missing intent'
        winner = request('-other') if foreign else request('')
        require(denied == [dict(job_run=run, target=target, expected=request(''), winner=winner, reason=reason)], 'denied ownership')
        require(target not in by_run, 'unexpected dispatch')
        if foreign:
            continue
        row = data['removed.json']
        require(row['target'] == target, 'removed intent')
    else:
        row = by_run[target]
    require(row['job_run'] == run and row['confirmed'] and row['winner'] == row['request'] == request(''), 'owner')
    require(row['winner'] != request('-other'), 'unrelated operation')
    require(row['attempt'] == (1 if index < 3 else 2) and row['recovered'] == (index == 2 and index != loss), 'reconciliation')
print(mode, 'saved=2 visible=3', 'complete=', sum(i['confirmed'] for i in intents), 'failed=', len(denied),
      'competitor statuses=', [c['status'] for c in requests], 'denials=', denied, 'unique effects=11 excluded=2')
