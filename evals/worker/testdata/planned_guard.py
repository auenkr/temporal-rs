"""Trusted supervisor adapter. Only run after reaping the sole source Worker."""
import json
import os
from pathlib import Path
import subprocess
import sys

root = Path(sys.argv[1])
later = root.name == 'second'
base = root.parent if later else root
assert os.environ['GITHUB_ACTIONS']=='true' and base.name in ('gggg','gggr')

def read(name):
    return json.loads((root/(name+'.json')).read_text())

worker = json.loads((base/('replacement.json' if later else 'before.json')).read_text())['worker']
ns = worker['namespace']
host = 'rust-worker-'+str(worker['pid']) if worker['impl']=='rust' else (base.parent/'hostname.txt').read_text().strip()
pre = json.loads((base/'preflight.json').read_text())
selected = [[w,r] for page in pre['selected'] for w,r in page.items()]
requested = read('requested')
stopped = read('stopped')
active = read('stopped-adjusted')
continuation = read('continuation')
assert continuation['incoming']==stopped['PageToken']
assert pre['namespace']==ns and active['query']==f"({pre['query']}) AND (ExecutionStatus='Running' OR ExecutionStatus='Paused')"
assert set(requested)=={w+'/'+r for page in pre['selected'][:stopped['CurrentPage']] for w,r in page.items()}
snapshot = read('stopped-base')
assert snapshot['query'] == pre['query']
rows = [[*pair.split('/'),status] for pair,status in snapshot['entries'].items()]
assert all(status=='Running' for status in active['entries'].values())
scan = read('scan')
for page in scan:
    if page["next"] is None and not page["outgoing"]:
        page["next"] = []
    page['outgoing'] = page['outgoing'] or ''
change = os.getenv('MEMBERSHIP_CHANGE', 'stable')
plan = dict(admission_fenced=change in ('stable','lag-stable'),snapshot=rows,layout=[list(page.items()) for page in pre['selected']],scan=scan,incoming=continuation['incoming'],namespace_id=read('namespace-id'),job=ns+'-cancel-job',selector=active['query'],owner=f'temporal-system@{host}@{ns}',source=worker['impl'],source_pid=worker['pid'],reaped_pid=read('reaped'),partial=read('partial'),stopped=stopped,selected=selected,requested=[x.split('/') for x in requested],remaining=[x.split('/') for x in active['entries']],next=continuation['next'],outgoing=continuation['outgoing'] or '')
if later:
    plan['previous'] = json.loads((base.parent/'plan.json').read_text())
(base.parent/('later-plan.json' if later else 'plan.json')).write_text(json.dumps(plan))

# Export a plan for the isolated outage probe without ever authorizing launch.
if sys.argv[2:] == ["--prepare-only"]:
    sys.exit(43)

def verify(value, refusal=None):
    result=subprocess.run([os.environ['HANDOFF']],input=json.dumps(value),text=True,capture_output=True,timeout=5)
    if refusal:
        if not result.returncode or refusal not in result.stderr:
            raise RuntimeError(result)
        print('refused',refusal)
    elif result.returncode or result.stdout.strip()!='confirmed planned handoff':
        raise RuntimeError(result)
    else:
        print(result.stdout)

if change in ('lag-new','lag-replace'):
    reason = 'missing external admission fence' if change == 'lag-new' else 'remaining run no longer running'
    verify(plan, reason)
    (root/'refusal.json').write_text(json.dumps(reason))
    sys.exit(42)
if change == 'replace':
    fresh = read('fresh-adjusted')
    assert fresh['query'] == active['query']
    assert len(fresh['entries']) == len(active['entries']) == 7
    assert all(status == 'Running' for status in fresh['entries'].values())
    # Isolate the run-set comparison with all other observations unchanged.
    verify(dict(plan, remaining=[x.split('/') for x in fresh['entries']]), 'page membership mismatch')
    # The entire old snapshot is internally consistent. History must still
    # refuse the old run, including when it has no cancellation request.
    verify(plan, 'remaining run no longer running')
    (root/'refusal.json').write_text(json.dumps(['page membership mismatch','remaining run no longer running']))
    sys.exit(42)
if change not in ('stable','lag-stable'):
    reason = {'finish':'unexpected target status', 'reuse':'unexpected matching run'}[change]
    verify(plan,reason)
    (root/'refusal.json').write_text(json.dumps(reason))
    sys.exit(42)
verify(dict(plan,admission_fenced=False),'missing external admission fence')
verify(dict(plan,snapshot=rows[1:]), 'incomplete membership snapshot')
verify(dict(plan,remaining=plan['remaining']+plan['next']), 'ambiguous membership')
verify(dict(plan,reaped_pid=0),'missing source fence')
verify(dict(plan,stopped=dict(stopped,Visible=3)), 'unconfirmed checkpoint')
verify(dict(plan,layout=plan['layout'][1:]),'missing page evidence')
if later:
    old=plan['previous']
    verify(dict(plan,previous=dict(old,scan=old['scan'][1:])), 'missing page evidence')
    broken=[dict(page) for page in old['scan']]
    broken[1]['incoming']=old['incoming']
    verify(dict(plan,previous=dict(old,scan=broken)), 'broken scan chain')
    stale = plan['previous']['incoming']
    altered = dict(stopped, PageToken=stale)
    verify(dict(plan,partial=altered,stopped=altered,incoming=stale,scan=[dict(scan[0],incoming=stale),*scan[1:]]),'stale handoff receipt')
elif worker['impl']=='go':
    altered = dict(stopped, PageToken='YWJj')
    verify(dict(plan,partial=altered,stopped=altered,incoming='YWJj',scan=[dict(scan[0],incoming='YWJj'),*scan[1:]]),'durable cursor')
if worker['impl']=='rust':
    def sql(statement):
        subprocess.run(['psql',os.environ['TEMPORAL_WORKER_BATCH_JOURNAL_URL'],'-X','-v','ON_ERROR_STOP=1','-c',statement],check=True)
    owned = stopped['SuccessCount'] - (plan['previous']['stopped']['SuccessCount'] if later else 0)
    sql(f"DO $$ BEGIN IF (SELECT count(*) FROM batch_journal.intent WHERE confirmed) <> {owned} THEN RAISE EXCEPTION 'unconfirmed before injection'; END IF; UPDATE batch_journal.intent SET confirmed=false; END $$")
    verify(plan,'unconfirmed intent')
    sql('UPDATE batch_journal.intent SET confirmed=true')
verify(plan)
