"""Extend the isolated paged fixture with Go -> Rust -> Go handoffs."""
from checkpoint_ambiguity import edit, launcher, main, os, Path

assert os.environ['PAGED_HISTORY'] == 'true'
edit(launcher, 'return check("reconciled")', '''if err:=check("reconciled");err!=nil{return err}
        if err:=c.SwapQuotaFrontend(ctx,cluster.Go);err!=nil{return err}
        impl["frontend"]=cluster.Go
        if err:=check("returned");err!=nil{return err}
        last:=exec.CommandContext(ctx,"../bin/sdk-canary",ns,dir)
        last.Env=[]string{"GITHUB_ACTIONS=true","READ_TERMINAL=true","RESUME_RUST=true"}
        last.Stdout,last.Stderr=os.Stdout,os.Stderr
        if err:=last.Run();err!=nil{return err}
        return check("finished")''')
edit(main, '"sync/atomic"', '"sync/atomic"\n    "crypto/sha256"')
edit(main, 'raw,err:=os.ReadFile(filepath.Join(dir,"runs.json"))', '''
        if os.Getenv("RESUME_RUST")=="true" {
            return resumeOriginal(ctx,c,ns,dir,fixture,"rust","go")
        }
        raw,err:=os.ReadFile(filepath.Join(dir,"runs.json"))''')
# Reuse the same checked event loop for both stages. A producer must stop
# at the first interrupted continuation, before the next RPC is forwarded.
pages = Path(__file__).with_name('checkpoint_pages.go.inc').read_text()
start = pages.index('req:=')
loop = pages.index('for page:=')
resume = pages.index('    resp,err:=')
producer = pages[:resume].replace('        blocked.Store(false)', '''
        blocked.Store(false)
        source:="rust"
        if os.Getenv("GO_READER")=="true" {source="go"}
        if err:=os.WriteFile(filepath.Join(dir,"."+source+"-cursor"),req.NextPageToken,0600);err!=nil{return err}
        if err:=write(out,"issued.json",fmt.Sprintf("%x",sha256.Sum256(req.NextPageToken)));err!=nil{return err}
        break''')
producer += pages[resume:pages.index('if len(req.NextPageToken)>0')]
producer += '''if !hit.Load() || len(ends)!=1 || ends[0]==0{return fmt.Errorf("missing interrupted first page")}
if os.Getenv("GO_READER")!="true" {
    if err:=resumeOriginal(ctx,c,ns,dir,fixture,"go","rust");err!=nil{return err}
}
'''
lost_page = os.environ.get('LOST_HISTORY_PAGE') == 'true'
if lost_page:
    assert os.environ['SWAP_HISTORY'] == 'true'
    edit(main, 'if blocked.Load() && id==fixture["original"] && len(r.NextPageToken)>0 {hit.Store(true);return status.Error(codes.Unavailable,"synthetic target history outage")}',
         Path(__file__).with_name('checkpoint_lost_page.go.inc').read_text())
    producer = producer.replace('if page==2 {', 'if page==4 {').replace(
        'len(ends)!=1', 'len(ends)!=3').replace('missing interrupted first page','missing three-page prefix').replace(
        '        blocked.Store(false)', '        if err:=write(out,"prefix-ends.json",ends);err!=nil{return err}\n        blocked.Store(false)')
edit(main, pages, producer)
helper = '''
func resumeOriginal(ctx context.Context,c client.Client,ns,dir string,fixture map[string]string,source,destination string)error{
    id,name:=fixture["original"],fixture["name"]
    out:=filepath.Join(dir,source+"-status")
''' + pages[start:loop] + '''
    path:=filepath.Join(dir,"."+source+"-cursor")
    token,err:=os.ReadFile(path);if err!=nil{return err}
    if len(token)==0{return fmt.Errorf("empty imported continuation")}
    if err:=os.Remove(path);err!=nil{return err}
    prefix,err:=os.ReadFile(filepath.Join(out,"partial.json"));if err!=nil{return err}
    if err:=protojson.Unmarshal(prefix,full);err!=nil{return err}
    ends=append(ends,len(full.Events))
    req.NextPageToken=token
    if err:=write(out,"consumed.json",map[string]string{"frontend":destination,"digest":fmt.Sprintf("%x",sha256.Sum256(token))});err!=nil{return err}
    for page:=2;page<=64;page++ {
''' + pages[resume:].replace(' || !hit.Load()', '') + '''
    return nil
}
'''
if lost_page:
    helper = helper.replace('ends=append(ends,len(full.Events))\n    req.NextPageToken=token', '''bounds,err:=os.ReadFile(filepath.Join(out,"prefix-ends.json"));if err!=nil{return err}
    if err:=json.Unmarshal(bounds,&ends);err!=nil{return err}
    if len(ends)!=3 || ends[2]!=len(full.Events){return fmt.Errorf("invalid saved prefix")}
    req.NextPageToken=token''').replace('for page:=2;', 'for page:=4;')
with (Path('producer/evals') / main).open('a') as target:
    target.write(helper)

# The pinned producer otherwise permits only the original Worker comparison.
if os.environ.get('HISTORY_ARM') == 'grgr':
    edit(launcher, 'arm != "gggg" && arm != "gggr"', 'arm != "grgr"')

if os.environ.get('SWAP_HISTORY') == 'true':
    edit(launcher, 'if err:=check("after");err!=nil{return err}', '''
        if err:=check("after");err!=nil{return err}
        replaceHistory:=func(source string)error{
            path:=filepath.Join(dir,"."+source+"-cursor")
            token,err:=os.ReadFile(path);if err!=nil{return err}
            if len(token)==0{return fmt.Errorf("missing interrupted cursor")}
            prior:=c.PIDs()["history"]
            next:=cluster.Rust
            if impl["history"]==cluster.Rust{next=cluster.Go}
            if err:=c.StopService("history");err!=nil{return err}
            if _,err:=os.Stat(fmt.Sprintf("/proc/%d",prior));!os.IsNotExist(err){return fmt.Errorf("history PID %d not reaped",prior)}
            fmt.Printf("%s token pending, prior History %d cleanly reaped before %s launch\\n",source,prior,next)
            if err:=c.StartStoppedHistory(ctx,next);err!=nil{return err}
            impl["history"]=next
            if c.PIDs()["history"]==prior{return fmt.Errorf("reused History PID")}
            return check(source+"-takeover")
        }''')
    for source, destination in [('go','Rust'), ('rust','Go')]:
        swap = f'if err:=c.SwapQuotaFrontend(ctx,cluster.{destination});err!=nil{{return err}}'
        edit(launcher, swap, 'if err:=replaceHistory("'+source+'");err!=nil{return err}\n'+swap)
