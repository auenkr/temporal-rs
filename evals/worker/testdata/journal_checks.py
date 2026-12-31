# Appended to the pinned checker by worker_journal.py.
root = Path(sys.argv[1])
arm = 'gggr'
data = sdk['read'](root / arm)
hostname = (root / 'hostname.txt').read_text().strip()
handoff(data, arm, hostname)
check(data, arm, hostname)
ns = data['before.json']['worker']['namespace']
ids = data['runs.json']
run = ids['cancel-job']
pages, intents, barrier = [json.loads(line) for line in (root / 'journal.txt').read_text().splitlines()]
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
by_run = {i['target']:i for i in intents}
require(len(by_run) == len(intents) == 11, 'intent count')
for index, (workflow, target) in enumerate(selected):
    row = by_run[target]
    def request(suffix):
        return str(uuid.uuid5(uuid.UUID(int=0), f'{ns}-cancel-job{suffix}:cancel:{workflow}:{target}'))
    require(row['job_run'] == run and row['confirmed'] and row['winner'] == row['request'] == request(''), 'owner')
    require(row['rejected'] == request('-other') != row['winner'], 'unrelated operation')
    require(row['attempt'] == (1 if index < 3 else 2) and row['recovered'] == (index == 2), 'reconciliation')
print('Rust → Rust saved=2 visible=3 recovered=1 new=8 complete=11/11 failures=0 unrelated_rejected=11 excluded=2')
