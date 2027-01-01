"""Run a growing History probe alongside each closed-run continuation."""
from checkpoint_cross import edit, launcher, main, Path, os

assert os.environ['LOST_HISTORY_PAGE'] == 'true'
edit(launcher, 'replaceHistory:=func(source string)error{', '''
        growth:=func(source,phase string)error{
            cmd:=exec.CommandContext(ctx,"../bin/sdk-canary",ns,dir)
            cmd.Env=[]string{"GITHUB_ACTIONS=true","GROW_SOURCE="+source,"GROW_PHASE="+phase}
            if phase!="setup" && phase!="grow" {cmd.Env=append(cmd.Env,"READ_TERMINAL=true")}
            cmd.Stdout,cmd.Stderr=os.Stdout,os.Stderr
            return cmd.Run()
        }
        replaceHistory:=func(source string)error{
            for _,phase:=range []string{"setup","prefix","grow","control"}{
                if err:=growth(source,phase);err!=nil{return fmt.Errorf("growth %s %s: %w",source,phase,err)}
            }''')
for stage, source in [('reader','go'),('returned','rust')]:
    check = 'if err:=check("'+stage+'");err!=nil{return err}'
    edit(launcher, check, check+'\nif err:=growth("'+source+'","resume");err!=nil{return err}')
edit(main, 'defer c.Close()\n\tif appLoss()', '''defer c.Close()
    if phase:=os.Getenv("GROW_PHASE");phase!="" {return growing(ctx,c,ns,dir,os.Getenv("GROW_SOURCE"),phase)}
    if appLoss()''')
with (Path('producer/evals') / main).open('a') as target:
    target.write(Path(__file__).with_name('checkpoint_growth.go.inc').read_text())
edit(main, 'if blocked.Load() && id==fixture["original"] && len(r.NextPageToken)>0 {', '''
    if os.Getenv("GROW_PHASE")=="prefix" && r.MaximumPageSize==1 && len(r.NextPageToken)>0 {
        if !hit.Load(){
            private:=new(api.GetWorkflowExecutionHistoryResponse)
            if err:=invoke(ctx,method,req,private,cc,options...);err!=nil{return err}
            raw,err:=protojson.Marshal(private.GetHistory());if err!=nil{return err}
            out:=filepath.Join(dir,"growing-"+os.Getenv("GROW_SOURCE"))
            if err:=write(out,"lost.json",map[string]any{"run":id,"input":fmt.Sprintf("%x",sha256.Sum256(r.NextPageToken)),"history":json.RawMessage(raw)});err!=nil{return err}
            hit.Store(true)
        }
        return status.Error(codes.Unavailable,"lost running History response")
    }
    if blocked.Load() && id==fixture["original"] && len(r.NextPageToken)>0 {''')
