package main

import (
 "context"
 "fmt"
 "os"
 "path/filepath"
 "testing"
 "time"

 "github.com/auenkr/temporal-rs/evals/internal/cluster"
 "github.com/google/uuid"
 "github.com/jackc/pgx/v5"
 "github.com/stretchr/testify/require"
 deployment "go.temporal.io/api/deployment/v1"
 enums "go.temporal.io/api/enums/v1"
 ws "go.temporal.io/api/workflowservice/v1"
 "go.temporal.io/sdk/client"
 "go.temporal.io/sdk/worker"
 "go.temporal.io/sdk/workflow"
 m "go.temporal.io/server/api/matchingservice/v1"
 p "go.temporal.io/server/api/persistence/v1"
 "google.golang.org/grpc"
 "google.golang.org/grpc/credentials/insecure"
 "google.golang.org/protobuf/proto"
 "google.golang.org/protobuf/types/known/durationpb"
)

const publicQueue="migration-seed-d"
const publicFleet="seed-fleet"
func publicDeployment(d *p.TaskQueueUserData)*p.WorkerDeploymentData{return d.GetPerType()[int32(enums.TASK_QUEUE_TYPE_WORKFLOW)].GetDeploymentData().GetDeploymentsData()[publicFleet]}
func publicRevision(d *p.TaskQueueUserData)int64{return publicDeployment(d).GetRoutingConfig().GetRevisionNumber()}
func publicBuild(d *p.TaskQueueUserData)string{return publicDeployment(d).GetRoutingConfig().GetCurrentDeploymentVersion().GetBuildId()}

// Eval-only preflight. Refuse the entire event for operator review. No synthetic
// merge, successful response or cursor advancement. Requires a single writer.
func publicRouteGuard(enabled bool, current,incoming *p.TaskQueueUserData)error{
 if enabled && current.GetClock()!=nil && proto.Equal(current.GetClock(),incoming.GetClock()) && publicRevision(incoming)>0 && publicRevision(current)>publicRevision(incoming){return fmt.Errorf("equal-clock routing downgrade %d -> %d",publicRevision(current),publicRevision(incoming))};return nil
}

func TestSeedPublicRoutes(t *testing.T){
 require.Equal(t,"true",os.Getenv("GITHUB_ACTIONS"));require.Equal(t,"127.0.0.1",os.Getenv("SQL_HOST"));require.Equal(t,"5432",os.Getenv("SQL_PORT"));require.Equal(t,"public",os.Getenv("SEED_SCOPE"))
 kind:=os.Getenv("GLOBAL_KIND");require.Contains(t,[]string{"go","rust"},kind)
 ctx,cancel:=context.WithTimeout(t.Context(),8*time.Minute);defer cancel()
 base:="temporal_seedapi_"+kind;vis:="temporal_visibility_seedapi_"+kind
 dir:=os.Getenv("RESULTS");ns:="evals-migration-"+uuid.NewString();var id string
 old:=cluster.Services;defer func(){cluster.Services=old}()
 t.Setenv("DYNAMIC_CONFIG","config/build-handoff.yaml")
 var c *cluster.Cluster;var cli client.Client;var conn *grpc.ClientConn;var matching m.MatchingServiceClient;var db *pgx.Conn
 var workers []worker.Worker
 stop:=func(){for _,w:=range workers{w.Stop()};workers=nil;if cli!=nil{cli.Close();cli=nil};if conn!=nil{conn.Close();conn=nil};if db!=nil{db.Close(ctx);db=nil};if c!=nil{c.Kill();c=nil}}
 defer stop()
 const url="postgres://temporal:temporal@127.0.0.1:5432/"
 start:=func(stage,suffix string,system bool){
 t.Setenv("DBNAME",base+suffix);t.Setenv("VISIBILITY_DBNAME",vis+suffix)
 cluster.Services=[]string{"matching","history","frontend"};if system{cluster.Services=append(cluster.Services,"worker")}
 env,err:=serverEnvironment();require.NoError(t,err)
 c,err=cluster.Start(ctx,cluster.Config{Impl:map[string]string{"matching":kind,"history":"go","frontend":"go","worker":"go"},Env:env,LogDir:filepath.Join(dir,stage),Binaries:map[string]string{"go":os.Getenv("GO_SERVER"),"rust":os.Getenv("RUST_SERVER")}});require.NoError(t,err)
 cli,err=client.DialContext(ctx,client.Options{HostPort:cluster.FrontendAddress,Namespace:ns});require.NoError(t,err)
 conn,err=grpc.NewClient("127.0.0.1:7235",grpc.WithTransportCredentials(insecure.NewCredentials()));require.NoError(t,err);matching=m.NewMatchingServiceClient(conn)
 db,err=pgx.Connect(ctx,url+base+suffix+"?sslmode=disable");require.NoError(t,err)
 if id=="" {_,err=cli.WorkflowService().RegisterNamespace(ctx,&ws.RegisterNamespaceRequest{Namespace:ns,WorkflowExecutionRetentionPeriod:durationpb.New(24*time.Hour)});require.NoError(t,err)}
 require.Eventually(t,func()bool{desc,e:=cli.WorkflowService().DescribeNamespace(ctx,&ws.DescribeNamespaceRequest{Namespace:ns});if e!=nil{return false};if id==""{id=desc.NamespaceInfo.Id};_,e=cli.CountWorkflow(ctx,&ws.CountWorkflowExecutionsRequest{Namespace:ns});return e==nil && desc.NamespaceInfo.Id==id},45*time.Second,250*time.Millisecond)
 }
 read:=func()*p.VersionedTaskQueueUserData{r,err:=matching.GetTaskQueueUserData(ctx,&m.GetTaskQueueUserDataRequest{NamespaceId:id,TaskQueue:publicQueue,TaskQueueType:enums.TASK_QUEUE_TYPE_WORKFLOW},grpc.WaitForReady(true));require.NoError(t,err);return r.GetUserData()}
 capture:=func(label string)*p.VersionedTaskQueueUserData{
 r:=read();key:=uuid.MustParse(id);var raw []byte;var v int64
 require.NoError(t,db.QueryRow(ctx,"SELECT version,data FROM task_queue_user_data WHERE namespace_id=$1 AND task_queue_name=$2",key[:],publicQueue).Scan(&v,&raw));require.Equal(t,r.Version,v);var stored p.TaskQueueUserData;require.NoError(t,proto.Unmarshal(raw,&stored));require.True(t,proto.Equal(r.Data,&stored));require.NoError(t,os.WriteFile(filepath.Join(dir,label+".pb"),raw,0600));t.Logf("%s %s route=%s revision=%d clock=%v storage=%d",kind,label,publicBuild(r.Data),publicRevision(r.Data),r.Data.Clock,v);return r
 }
 register:=func(build string){
 w:=worker.New(cli,publicQueue,worker.Options{Identity:"private-"+build,LocalActivityWorkerOnly:true,DeploymentOptions:worker.DeploymentOptions{UseVersioning:true,Version:worker.WorkerDeploymentVersion{DeploymentName:publicFleet,BuildID:build},DefaultVersioningBehavior:workflow.VersioningBehaviorPinned}})
 w.RegisterWorkflowWithOptions(func(workflow.Context)error{return nil},workflow.RegisterOptions{Name:"seed-registration"});require.NoError(t,w.Start());workers=append(workers,w)
 require.Eventually(t,func()bool{r,e:=cli.WorkflowService().DescribeWorkerDeploymentVersion(ctx,&ws.DescribeWorkerDeploymentVersionRequest{Namespace:ns,DeploymentVersion:&deployment.WorkerDeploymentVersion{DeploymentName:publicFleet,BuildId:build}});return e==nil && len(r.GetWorkerDeploymentVersionInfo().GetTaskQueueInfos())>0 && publicDeployment(read().Data).GetVersions()[build]!=nil},75*time.Second,400*time.Millisecond,"register %s",build)
 }
 promote:=func(build,label string)*p.TaskQueueUserData{
 before,err:=cli.WorkflowService().DescribeWorkerDeployment(ctx,&ws.DescribeWorkerDeploymentRequest{Namespace:ns,DeploymentName:publicFleet});require.NoError(t,err)
 _,err=cli.WorkflowService().SetWorkerDeploymentCurrentVersion(ctx,&ws.SetWorkerDeploymentCurrentVersionRequest{Namespace:ns,DeploymentName:publicFleet,BuildId:build,Identity:"private-controller",ConflictToken:before.ConflictToken});require.NoError(t,err)
 require.Eventually(t,func()bool{d:=read().Data;return publicBuild(d)==build && publicDeployment(d).GetVersions()[build].GetStatus()==enums.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT},60*time.Second,300*time.Millisecond)
 return capture(label).Data
 }
 start("blue","",true);register("blue");register("green");blue:=promote("blue","initial");require.Positive(t,publicRevision(blue));stop()
 // Copy the whole stopped database pair, never rewrite a Temporal row or ID.
 admin,err:=pgx.Connect(ctx,url+"postgres?sslmode=disable");require.NoError(t,err);defer admin.Close(ctx)
 for _,name:=range []string{base,vis}{_,err=admin.Exec(ctx,"CREATE DATABASE "+name+"_fork TEMPLATE "+name);require.NoError(t,err)}
 start("rollout","",true);register("blue");register("green");green:=promote("green","promoted");rollback:=promote("blue","rollback")
 require.Greater(t,publicRevision(green),publicRevision(blue));require.Greater(t,publicRevision(rollback),publicRevision(green));require.Greater(t,green.Clock.WallClock,blue.Clock.WallClock);require.GreaterOrEqual(t,rollback.Clock.WallClock,green.Clock.WallClock);stop()
 start("diverged","_fork",true);register("orange");late:=capture("late-blue").Data;require.Equal(t,"blue",publicBuild(late));require.Equal(t,publicRevision(blue),publicRevision(late));require.Greater(t,late.Clock.WallClock,green.Clock.WallClock);stop()
 start("replay","_fork",false)
 apply:=func(input *p.TaskQueueUserData,guard bool)error{if err:=publicRouteGuard(guard,read().Data,input);err!=nil{return err};_,e:=matching.ApplyTaskQueueUserDataReplicationEvent(ctx,&m.ApplyTaskQueueUserDataReplicationEventRequest{NamespaceId:id,TaskQueue:publicQueue,UserData:input});return e}
 require.True(t,proto.Equal(late,read().Data));require.NoError(t,apply(green,true));merged:=capture("merged");require.Equal(t,"green",publicBuild(merged.Data));require.Equal(t,publicRevision(green),publicRevision(merged.Data));require.True(t,proto.Equal(late.Clock,merged.Data.Clock))
 require.ErrorContains(t,apply(late,true),"equal-clock routing downgrade");require.True(t,proto.Equal(merged,capture("guarded")))
 restart:=func(){previous:=c.PIDs()["matching"];require.NoError(t,c.CrashService("matching"));require.NoError(t,c.StartMatchingReplacement(ctx,kind,previous))}
 restart();require.True(t,proto.Equal(merged,capture("guard-restart")));verifySeedRoute(t,ctx,cli.WorkflowService(),ns,"green")
 require.NoError(t,apply(late,false));stock:=capture("stock");require.True(t,proto.Equal(late,stock.Data),stock.Data.String());require.Equal(t,merged.Version+1,stock.Version)
 restart();require.True(t,proto.Equal(stock,capture("stock-restart")));verifySeedRoute(t,ctx,cli.WorkflowService(),ns,"blue")
}
