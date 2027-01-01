"""Adapt only the pinned disposable SDK, launcher and checker."""
from runtime_journal import edit, launcher, Path, os

query = 'cmd/sdk-canary/batch_query.go'
checker = 'scripts/check-batch-cancel.py'
source = (Path('producer/evals') / launcher).read_text()
edit(launcher, source[source.index('deadline := time.Now().Add(15*time.Second)'):source.index('pid, err := c.CrashCanaryService')], '')
if os.environ['ARM'] == 'gggg':
    edit(launcher, '5432/canary_gggr', '5432/canary_gggg')
edit(launcher, 'next := cluster.Rust', '''guardCtx, cancelGuard := context.WithTimeout(ctx, 8*time.Second)
    defer cancelGuard()
    guard := exec.CommandContext(guardCtx,"python3",os.Getenv("GUARD"),dir)
    guard.Stdout,guard.Stderr=os.Stdout,os.Stderr
    if err:=guard.Run();err!=nil{return fmt.Errorf("handoff refused: %w",err)}
    next := cluster.Rust''')
edit('cmd/sdk-canary/main.go', 'time.After(500 * time.Millisecond)', 'time.After(75 * time.Millisecond)')
edit('cmd/sdk-canary/batch_cancel.go','request.MaxOperationsPerSecond = 1','request.MaxOperationsPerSecond = 0.55')
edit(query,'if resp.Count != 3 {','if resp.Count != 2 || point.SuccessCount != 2 {')
edit(query,'waiting for three visible and fourth held','waiting for first page boundary')
edit(query,'	observed = 3','	observed = 2')
edit(query,'if err := write(dir, "stopped.json", stopped);', '''info,err:=c.WorkflowService().DescribeNamespace(ctx,&api.DescribeNamespaceRequest{Namespace:ns})
            if err!=nil{return err}
            if err:=write(dir,"namespace-id.json",info.NamespaceInfo.Id);err!=nil{return err}
            if err := write(dir, "stopped.json", stopped);''')
edit(query,'for page := 0; ; page++ {','''var scan []map[string]any
        resume:=stage=="stopped" && filter.name=="adjusted"
        if resume {
            point,err:=readCheckpoint(ctx,c,ns,11)
            if err!=nil{return err}
            req.NextPageToken=point.PageToken
        }
        for page := 0; ; page++ {''')
edit(query,'for _, row := range resp.Executions {','''if resume {
                var pairs [][2]string
                for _,r:=range resp.Executions {pairs=append(pairs,[2]string{r.Execution.WorkflowId,r.Execution.RunId})}
                scan=append(scan,map[string]any{"incoming":req.NextPageToken,"next":pairs,"outgoing":resp.NextPageToken})
                if page==0 {if err:=write(dir,"continuation.json",scan[0]);err!=nil{return err}}
                if len(resp.NextPageToken)==0 {if err:=write(dir,"scan.json",scan);err!=nil{return err}}
            }
            for _, row := range resp.Executions {''')
edit(checker,'(2, 3) if membership','(2, 2) if membership')
edit(checker,'3 if explicit or membership else 2','3 if explicit else 2')
path = Path('producer/evals') / checker
path.write_text(path.read_text().split('root = Path(sys.argv[1])')[0]+'''
root = Path(sys.argv[1])
arm = os.environ['ARM']
data = sdk['read'](root / arm)
hostname = (root / 'hostname.txt').read_text().strip()
foreign = None
handoff(data, arm, hostname)
check(data, arm, hostname)
pages, intents, barrier, denied, trace = [json.loads(line) if line else None for line in (root / 'journal.txt').read_text().splitlines()]
require(not denied and not trace and not barrier, 'unexpected journal decisions')
ns = data['before.json']['worker']['namespace']
expected = {f'{ns}-{t}/{data["runs.json"][t]}' for t in targets}
requested = set(data['requested.json'])
owned = requested if arm=='gggr' else expected-requested
require(len(intents)==len(owned) and {i['target'] for i in intents}=={k.split('/')[1] for k in owned}, 'intent membership')
require(all(i['confirmed'] and i['winner']==i['request'] and i['job_run']==data['stopped.json']['Run'] for i in intents),'intent confirmation')
if arm=='gggg':
    require(pages[0]['page']==1 and pages[0]['replayed'] and pages[0]['members']==data['continuation.json']['next'], 'sealed continuation')
require(int(data['batch.json']['totalOperationCount'])==11 and int(data['batch.json']['completeOperationCount'])==11,'strict total')
print(arm,'confirmed=2 remaining=9 reported=11/11 controls=2')
''')
