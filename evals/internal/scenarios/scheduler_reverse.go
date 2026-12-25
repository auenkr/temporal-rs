package scenarios

import (
    "context"
    "encoding/hex"
    "fmt"
    "os"
    "os/exec"
    "strings"

    enumsspb "go.temporal.io/server/api/enums/v1"
    persistencepb "go.temporal.io/server/api/persistence/v1"
    "go.temporal.io/server/chasm"
    "google.golang.org/protobuf/proto"
)

func SchedulerReverse(original string) Scenario {
    return schedulerScenario(original,"scheduler_reverse")
}

// Queue rows may outlive completed tasks. Require the matching live logical
// task as well as the physical Go transfer, including its transition offset.
func pendingSchedulerTransfer(ctx context.Context, ns,id string) error {
    cmd:=exec.CommandContext(ctx,"psql","-XAt","-F","|","-v","ON_ERROR_STOP=1","-h",os.Getenv("SQL_HOST"),"-p",os.Getenv("SQL_PORT"),"-U",os.Getenv("SQL_USER"),"-d",os.Getenv("DBNAME"),"-v","ns="+ns,"-v","wid="+id)
    cmd.Env=append(os.Environ(),"PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
    cmd.Stdin=strings.NewReader(`SELECT encode(t.data,'hex'),encode(c.metadata,'hex'),encode(c.run_id,'hex') FROM transfer_tasks t JOIN chasm_node_maps c USING(shard_id) WHERE c.namespace_id=uuid_send(:'ns'::uuid) AND c.workflow_id=:'wid' AND c.chasm_path=convert_to('Invoker','UTF8') AND position(convert_to(:'wid','UTF8') IN t.data)>0;`)
    data,err:=cmd.CombinedOutput()
    if err!=nil{return fmt.Errorf("transfer inspection: %w %s",err,data)}
    for _,line:=range strings.Split(strings.TrimSpace(string(data)),"\n") {
        fields:=strings.Split(line,"|")
        if len(fields)!=3 {continue}
        var task persistencepb.TransferTaskInfo
        var node persistencepb.ChasmNodeMetadata
        for n,m:=range []proto.Message{&task,&node} {
            raw,err:=hex.DecodeString(fields[n]);if err!=nil{return err}
            if err:=proto.Unmarshal(raw,m);err!=nil{return err}
        }
        info:=task.GetChasmTaskInfo()
        if task.TaskType!=enumsspb.TASK_TYPE_CHASM || task.NamespaceId!=ns || task.WorkflowId!=id || strings.ReplaceAll(task.RunId,"-","")!=fields[2] || info.GetTypeId()!=chasm.GenerateTypeID("scheduler.execute") || info.ArchetypeId!=chasm.GenerateTypeID("scheduler.scheduler") || len(info.Path)!=1 || info.Path[0]!="Invoker" || info.TaskVersionedTransition==nil || !proto.Equal(info.ComponentInitialVersionedTransition,node.InitialVersionedTransition) {continue}
        for _,logical:=range node.GetComponentAttributes().GetSideEffectTasks(){
            if logical.TypeId==info.TypeId && logical.Destination=="" && proto.Equal(logical.VersionedTransition,info.TaskVersionedTransition) && logical.VersionedTransitionOffset==info.TaskVersionedTransitionOffset {
                fmt.Printf("verified pending Go scheduler transfer task=%d schedule=%s run=%s\n",task.TaskId,id,task.RunId)
                return nil
            }
        }
    }
    return fmt.Errorf("no matching pending scheduler.execute transfer for %s",id)
}
