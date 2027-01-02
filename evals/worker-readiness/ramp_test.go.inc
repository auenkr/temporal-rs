package workerdeployment

import (
    "context"
    "errors"
    "fmt"
    "os"
    "path/filepath"
    "sync"
    "testing"

    "github.com/stretchr/testify/require"
    api "go.temporal.io/api/deployment/v1"
    "go.temporal.io/api/workflowservice/v1"
    "go.temporal.io/sdk/testsuite"
    dep "go.temporal.io/server/api/deployment/v1"
    match "go.temporal.io/server/api/matchingservice/v1"
    store "go.temporal.io/server/api/persistence/v1"
    "go.temporal.io/server/common/namespace"
    "google.golang.org/grpc"
    "google.golang.org/protobuf/proto"
    "google.golang.org/protobuf/types/known/timestamppb"
)

type rampReader struct {
    Client
    info *api.WorkerDeploymentVersionInfo
    fail bool
}

func (r rampReader) DescribeVersion(_ context.Context, ns *namespace.Namespace, version string, stats bool) (*api.WorkerDeploymentVersionInfo, []*workflowservice.DescribeWorkerDeploymentVersionResponse_VersionTaskQueue, int64, error) {
    if version != "demo.build" || stats || ns.ID().String() != "fixture-id" {
        panic("unexpected version lookup")
    }
    if r.fail { return nil, nil, 0, errors.New("read failed") }
    return r.info, nil, 0, nil
}

type rampMatching struct {
    match.MatchingServiceClient
    mu sync.Mutex
    calls []*match.SyncDeploymentUserDataRequest
    fail bool
}

func (m *rampMatching) SyncDeploymentUserData(_ context.Context, req *match.SyncDeploymentUserDataRequest, _ ...grpc.CallOption) (*match.SyncDeploymentUserDataResponse, error) {
    m.mu.Lock()
    defer m.mu.Unlock()
    m.calls = append(m.calls, req)
    if m.fail && req.TaskQueue == "beta" { return nil, errors.New("write failed") }
    return &match.SyncDeploymentUserDataResponse{Version: 10 * int64(req.TaskQueueTypes[0])}, nil
}

func TestLegacyRampVectors(t *testing.T) {
    for _, name := range []string{"set","clear","empty","read-error","write-error"} {
        t.Run(name, func(t *testing.T) {
            save := func(key string, msg proto.Message) {
                raw, err := proto.Marshal(msg)
                require.NoError(t, err)
                require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RAMP_VECTORS"), name+"-"+key), raw, 0600))
            }
            info := &api.WorkerDeploymentVersionInfo{}
            if name != "empty" {
                info.TaskQueueInfos = []*api.WorkerDeploymentVersionInfo_VersionTaskQueueInfo{
                    {Name:"alpha", Type:2}, {Name:"alpha", Type:1}, {Name:"beta", Type:1},
                }
            }
            m := &rampMatching{fail:name=="write-error"}
            a := &Activities{
                activityDeps:activityDeps{WorkerDeploymentClient:rampReader{info:info,fail:name=="read-error"}, MatchingClient:m},
                namespace:namespace.NewLocalNamespaceForTest(&store.NamespaceInfo{Id:"fixture-id",Name:"evals-deployment-ramp"},nil,""),
            }
            update := &dep.SyncVersionStateUpdateArgs{RoutingUpdateTime:&timestamppb.Timestamp{Seconds:123,Nanos:456}, CurrentSinceTime:&timestamppb.Timestamp{Seconds:80}}
            if name!="clear" {
                update.RampPercentage=37.5
                update.RampingSinceTime=&timestamppb.Timestamp{Seconds:100}
            }
            input := &dep.SyncUnversionedRampActivityArgs{CurrentVersion:"demo.build",UpdateArgs:update}
            save("input",input)
            save("info",info)
            env:=(&testsuite.WorkflowTestSuite{}).NewTestActivityEnvironment()
            env.RegisterActivity(a)
            result,err:=env.ExecuteActivity("SyncUnversionedRamp",input)
            if name=="read-error" || name=="write-error" {
                require.ErrorContains(t,err,map[string]string{"read-error":"read failed","write-error":"write failed"}[name])
            } else {
                require.NoError(t,err)
                var output dep.SyncDeploymentVersionUserDataResponse
                require.NoError(t,result.Get(&output))
                save("output",&output)
            }
            m.mu.Lock()
            defer m.mu.Unlock()
            if name=="read-error" { require.Empty(t,m.calls) } else { require.Len(t,m.calls,len(info.TaskQueueInfos)) }
            for _,req:=range m.calls {
                save(fmt.Sprintf("%s-%d",req.TaskQueue,req.TaskQueueTypes[0]),req)
            }
        })
    }
}
