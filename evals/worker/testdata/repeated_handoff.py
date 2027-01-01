"""Schedule two fenced cutovers during one real cancellation activity."""
from planned_handoff import edit, launcher, query, checker, Path

edit(launcher, 'if err := wait("partial.json"); err != nil {', '''if err:=os.Mkdir(filepath.Join(dir,"second"),0700);err!=nil{return err}
    for _,prefix:=range []string{"","second/"} {
    if err := wait(prefix+"partial.json"); err != nil {''')
edit(launcher, 'filepath.Join(dir, "reaped.json")','filepath.Join(dir, prefix+"reaped.json")')
edit(launcher, 'wait("stopped.json")','wait(prefix+"stopped.json")')
edit(launcher, 'os.Getenv("GUARD"),dir','os.Getenv("GUARD"),filepath.Join(dir,prefix)')
edit(launcher, 'check("replacement")','check(prefix+"replacement")')
edit(launcher, 'err = <-done','}\nerr := <-done')
edit('cmd/sdk-canary/main.go','40*time.Second','110*time.Second')
edit(query,'if pending {','''if pending {
            dir:=dir
            if round==2 {dir=filepath.Join(dir,"second")}''')
edit(query,'pending := os.Getenv("CANARY_BATCH_SWAP")','round:=1\n pending := os.Getenv("CANARY_BATCH_SWAP")')
edit(query,'resp.Count != 2 || point.SuccessCount != 2','resp.Count != int64(2*round) || point.SuccessCount != 2*round || point.Attempt!=int32(round)')
edit(query,'waiting for first page boundary','waiting for next page boundary')
edit(query,'saved, observed := 2, 2','saved, observed := 2*round, 2*round')
edit(query,'observed = 2\n','observed = 2*round\n')
edit(query,'pending = false','round++; pending = round<=2')
edit(query,'p.Attempt != 1','(p.Attempt != 1 && p.Attempt != 2)')
edit(checker,'activity[\'attempt\'] == (2 if swap else 1)',"activity['attempt'] == (3 if swap else 1)")
edit(checker,'handoff(data, arm, hostname)\ncheck(data, arm, hostname)', '''last = data['after.json']
data['after.json'] = data['replacement.json']
handoff(data, arm, hostname)
data['after.json'] = last
middle = data['replacement.json']
second = sdk['read'](root / arm / 'second')
require(last == second['replacement.json'] == dict(middle,worker=last['worker']), 'stable peers')
require(second['reaped.json'] == middle['worker']['pid'] and last['worker']['pid']>0 and
        last['worker']['pid'] not in [p['pid'] for p in middle.values()] + [data['before.json']['worker']['pid']], 'second process fence')
require(dict(last['worker'],pid=data['before.json']['worker']['pid'])==data['before.json']['worker'], 'return binary and scope')
ns = last['worker']['namespace']
for point in (second['partial.json'],second['stopped.json']):
    require(point['Owner']==data['second'] and point['Run']==data['stopped.json']['Run'] and point['Attempt']==2 and
            point['PageToken']==data['continuation.json']['outgoing']!=data['stopped.json']['PageToken'] and
            (point['CurrentPage'],point['SuccessCount'],point['Visible'],point['TotalEstimate'],point['ErrorCount'])==(2,4,4,11,0),'later checkpoint')
require(set(second['requested.json'])==set(data['requested.json'])|{w+'/'+r for w,r in data['continuation.json']['next']},'second exact ledger')
ledger=sdk['read'](root / arm / 'second' / 'outage')
for name in targets+controls:
    run=data['runs.json'][name]
    require(sum('workflowExecutionCancelRequestedEventAttributes' in e for e in ledger[run+'.json']['events'])==int(f'{ns}-{name}/{run}' in second['requested.json']),'second outage history')
host = 'rust-worker-'+str(last['worker']['pid']) if arm=='gggr' else hostname
data['second']=f'temporal-system@{host}@{ns}'
check(data, arm, hostname)''')
edit(checker,"owned = requested if arm=='gggr' else expected-requested", """middle_owned=set(second['requested.json'])-requested
owned=expected-middle_owned if arm=='gggr' else middle_owned
if arm=='gggr':
    resumed,=[p for p in pages if p['page']==2]
    require(resumed['replayed'] and resumed['members']==second['continuation.json']['next'], 'return cursor')""")
edit(checker,'confirmed=2 remaining=9','confirmed=2,4 remaining=7 attempt=3')
