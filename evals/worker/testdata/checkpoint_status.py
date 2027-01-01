"""Replace only Frontend after the oversized job has terminated."""
from checkpoint_boundary import edit, size

assert size == 1048577
edit('cmd/canary-cluster/main.go', '''if err := cmd.Run(); err != nil {return err}
        return check("after")''', '''if err := cmd.Run(); err != nil {return err}
        if err:=check("after");err!=nil{return err}
        if err:=c.SwapQuotaFrontend(ctx,cluster.Rust);err!=nil{return err}
        impl["frontend"]=cluster.Rust
        if err:=check("reader");err!=nil{return err}
        reader:=exec.CommandContext(ctx,"../bin/sdk-canary",ns,dir)
        reader.Env=[]string{"GITHUB_ACTIONS=true","READ_TERMINAL=true"}
        reader.Stdout,reader.Stderr=os.Stdout,os.Stderr
        if err:=reader.Run();err!=nil{return err}
        return check("reconciled")''')
edit('cmd/sdk-canary/main.go', '_, err = c.WorkflowService().RegisterNamespace', '''if os.Getenv("READ_TERMINAL")=="true" {
        raw,err:=os.ReadFile(filepath.Join(dir,"runs.json"))
        if err!=nil{return err}
        var ids map[string]string
        if err:=json.Unmarshal(raw,&ids);err!=nil{return err}
        out:=filepath.Join(dir,"rust-status")
        if err:=os.Mkdir(out,0700);err!=nil{return err}
        desc,err:=c.WorkflowService().DescribeBatchOperation(ctx,&api.DescribeBatchOperationRequest{Namespace:ns,JobId:ns+"-cancel-job"})
        if err!=nil{return err}
        data,err:=protojson.Marshal(desc)
        if err!=nil{return err}
        if err:=os.WriteFile(filepath.Join(out,"batch.json"),data,0600);err!=nil{return err}
        for name,id:=range ids {
            if _,err:=collect(ctx,c,out,ns+"-"+name,id);err!=nil{return err}
        }
        return nil
    }
    _, err = c.WorkflowService().RegisterNamespace''')
