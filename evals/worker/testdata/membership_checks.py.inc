root = Path(sys.argv[1])
arm = os.environ['ARM']
change = os.environ['MEMBERSHIP_CHANGE']
directory = root / arm
data = sdk['read'](directory)
worker = data['before.json']['worker']
ns = worker['namespace']
impl = 'go' if arm=='gggg' else 'rust'
host = (root/'hostname.txt').read_text().strip() if impl=='go' else 'rust-worker-'+str(worker['pid'])
require(worker['impl']==impl and worker['path']==os.environ[impl.upper()+'_SERVER'] and worker['pid']==data['reaped.json']>0,'source process')
require('replacement.json' not in data and not (directory/'second'/'partial.json').exists(),'unexpected replacement')
p = data['stopped.json']
require(p['Owner']==f'temporal-system@{host}@{ns}' and (p['Attempt'],p['CurrentPage'],p['SuccessCount'],p['Visible'],p['ErrorCount'],p['TotalEstimate'])==(1,2,4,4,0,11),'checkpoint')
require(all(data['partial.json'][k]==v for k,v in p.items() if k!='At') and p['PageToken'],'checkpoint changed')
ids=data['runs.json']
require(set(ids)==set(targets+controls) and len(set(ids.values()))==13,'initial runs')
expected = {f'{ns}-{name}/{ids[name]}' for name in targets}
requested = set(data['requested.json'])
require(len(requested)==4 and requested<expected,'requested subset')
base={key:'Canceled' if key in requested else 'Running' for key in expected}
active=expected-requested
if change in ('lag-new','lag-replace'):
    added=data['added.json']
    closed=f'{ns}-target-1/{ids["target-1"]}'
    fresh=dict(base)
    fresh[added]='Running'
    require(added not in expected and data['blocked.json']>0,'missing lag evidence')
    require(data['committed.json']<p['At']<data['released.json']<=data['caught.json'],'observation ordering')
    require(data['fresh-base.json']['query']==data['stopped-base.json']['query']==data['preflight.json']['query'],'selector changed')
    if change=='lag-replace':
        require(closed in active and added.startswith(ns+'-target-1/') and data['refusal.json']=='remaining run no longer running','stale original')
        fresh[closed]='Completed'
    else:
        require(added.startswith(ns+'-target-12/') and data['refusal.json']=='missing external admission fence','unseen new run')
    require(data['fresh-base.json']['entries']==fresh and data['fresh-adjusted.json']['entries']=={k:v for k,v in fresh.items() if v=='Running'},'index did not catch up')
    print('blocked writers',data['blocked.json'],'commit to release ms',(data['released.json']-data['committed.json'])//1000000,'release to count 12 ms',(data['caught.json']-data['released.json'])//1000000)
elif change=='finish':
    closed=f'{ns}-target-1/{ids["target-1"]}'
    active.remove(closed)
    base[closed]='Completed'
    require(data['refusal.json']=='unexpected target status','finish refusal')
elif change=='replace':
    added=data['added.json']
    closed=f'{ns}-target-1/{ids["target-1"]}'
    require(closed in active and added.startswith(ns+'-target-1/') and added not in expected,'distinct replacement run')
    fresh=(active-{closed})|{added}
    require(len(fresh)==len(active)==7 and {x.split('/')[0] for x in fresh}=={x.split('/')[0] for x in active},'same open workflow IDs')
    require(data['fresh-adjusted.json']['entries']=={k:'Running' for k in fresh},'fresh open runs')
    require(data['fresh-base.json']['query']==data['stopped-base.json']['query'] and data['fresh-base.json']['entries']==dict(base,**{closed:'Completed',added:'Running'}),'independent closure and reuse')
    require(data['refusal.json']==['page membership mismatch','remaining run no longer running'],'fresh and stale refusals')
else:
    added=data['added.json']
    require(added.startswith(ns+'-target-11/') and added not in expected and f'{ns}-target-11/{ids["target-11"]}' in requested,'new matching run')
    base[added]='Running'
    require(data['refusal.json']=='unexpected matching run','reuse refusal')
require(data['stopped-base.json']['entries']==base,'full query membership')
require(data['stopped-adjusted.json']['entries']=={k:'Running' for k in active},'cursor suffix')
for stage in ('outage','after-refusal/outage'):
    ledger=sdk['read'](directory/stage)
    for name,run in ids.items():
        key=f'{ns}-{name}/{run}'
        events=ledger[run+'.json']['events']
        calls=[e['workflowExecutionCancelRequestedEventAttributes'] for e in events if 'workflowExecutionCancelRequestedEventAttributes' in e]
        require(len(calls)==int(key in requested) and all(c['identity']=='batch-canceler' and c['cause']=='scoped cancellation' for c in calls),'unexpected dispatch')
        terminal=[e['eventType'] for e in events if e['eventType'].startswith('EVENT_TYPE_WORKFLOW_EXECUTION_') and e['eventType'] not in ('EVENT_TYPE_WORKFLOW_EXECUTION_STARTED','EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED','EVENT_TYPE_WORKFLOW_EXECUTION_CANCEL_REQUESTED')]
        want=base.get(key,'Running')
        if change=='lag-replace' and key==closed:
            want='Completed'
        if change=='replace' and stage=='after-refusal/outage' and key==closed:
            want='Completed'
        require(terminal==([] if want=='Running' else ['EVENT_TYPE_WORKFLOW_EXECUTION_'+want.upper()]),'unexpected closure')
if change in ('reuse','replace','lag-new','lag-replace'):
    events=sdk['read'](directory/'after-refusal')[added.split('/')[1]+'.json']['events']
    require(not any(e['eventType'].startswith('EVENT_TYPE_WORKFLOW_EXECUTION_') and e['eventType']!='EVENT_TYPE_WORKFLOW_EXECUTION_STARTED' for e in events),'new run affected')
pages,intents,barrier,denied,trace=[json.loads(line) if line else None for line in (root/'journal.txt').read_text().splitlines()]
require(not barrier and not denied and not trace,'unexpected journal decisions')
if impl=='go':
    require(not pages and not intents,'Go continuation sealed despite refusal')
else:
    require(all(row['attempt']==1 and not row['replayed'] for row in pages),'replacement journal activity')
    require(len(intents)==4 and {r['target'] for r in intents if r['confirmed'] and r['winner']==r['request']}=={k.split('/')[1] for k in requested},'source intents')
print(impl,change,data['refusal.json'],'saved=4 visible=4 replacements=0 exclusions=2 base=',len(base),'suffix=',len(active))
