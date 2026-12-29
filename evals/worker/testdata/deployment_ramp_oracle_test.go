package workerdeployment

import (
	"context"
	"errors"
	"fmt"
	"github.com/stretchr/testify/require"
	deployment "go.temporal.io/api/deployment/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/testsuite"
	deploy "go.temporal.io/server/api/deployment/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/namespace"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

type rampReader struct {
	Client
	mode string
}

func (r rampReader) DescribeVersion(_ context.Context, ns *namespace.Namespace, version string, stats bool) (*deployment.WorkerDeploymentVersionInfo, []*wf.DescribeWorkerDeploymentVersionResponse_VersionTaskQueue, int64, error) {
	if stats || version != "demo.build" || ns.Name().String() != "evals-deployment-ramp" {
		return nil, nil, 0, errors.New("unexpected lookup")
	}
	if r.mode == "lookup" {
		return nil, nil, 0, errors.New("lookup failed")
	}
	info := &deployment.WorkerDeploymentVersionInfo{}
	if r.mode != "empty" {
		info.TaskQueueInfos = []*deployment.WorkerDeploymentVersionInfo_VersionTaskQueueInfo{{Name: "beta", Type: 2}, {Name: "alpha", Type: 2}, {Name: "alpha", Type: 1}}
	}
	return info, nil, 0, nil
}

type rampMatching struct {
	matching.MatchingServiceClient
	mu    sync.Mutex
	calls []*matching.SyncDeploymentUserDataRequest
	mode  string
}

func (m *rampMatching) SyncDeploymentUserData(_ context.Context, r *matching.SyncDeploymentUserDataRequest, _ ...grpc.CallOption) (*matching.SyncDeploymentUserDataResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, r)
	if m.mode == "matching" && r.TaskQueue == "beta" {
		return nil, errors.New("matching failed")
	}
	v := int64(3)
	if r.TaskQueueTypes[0] == 1 {
		v = 9007199254740993
	}
	return &matching.SyncDeploymentUserDataResponse{Version: v}, nil
}
func TestRampDependency(t *testing.T) {
	for _, mode := range []string{"set", "clear", "empty", "lookup", "matching"} {
		t.Run(mode, func(t *testing.T) {
			dir := filepath.Join(os.Getenv("RESULTS"), mode)
			require.NoError(t, os.MkdirAll(dir, 0700))
			save := func(name string, msg proto.Message) {
				b, e := proto.Marshal(msg)
				require.NoError(t, e)
				require.NoError(t, os.WriteFile(filepath.Join(dir, name+".pb"), b, 0600))
			}
			m := &rampMatching{mode: mode}
			a := &Activities{activityDeps: activityDeps{WorkerDeploymentClient: rampReader{mode: mode}, MatchingClient: m}, namespace: namespace.NewLocalNamespaceForTest(&persistence.NamespaceInfo{Name: "evals-deployment-ramp", Id: "scope-id"}, &persistence.NamespaceConfig{}, "active")}
			ts := timestamppb.New(time.Unix(1700000000, 123456789))
			u := &deploy.SyncVersionStateUpdateArgs{RoutingUpdateTime: ts, CurrentSinceTime: ts}
			if mode != "clear" {
				u.RampingSinceTime = ts
				u.RampPercentage = 37.5
			}
			in := &deploy.SyncUnversionedRampActivityArgs{CurrentVersion: "demo.build", UpdateArgs: u}
			save("input", in)
			var suite testsuite.WorkflowTestSuite
			env := suite.NewTestActivityEnvironment()
			env.RegisterActivity(a.SyncUnversionedRamp)
			v, e := env.ExecuteActivity(a.SyncUnversionedRamp, in)
			if mode == "matching" || mode == "lookup" {
				require.ErrorContains(t, e, mode+" failed")
			} else {
				require.NoError(t, e)
				var out deploy.SyncDeploymentVersionUserDataResponse
				require.NoError(t, v.Get(&out))
				save("result", &out)
				if mode == "empty" {
					require.Empty(t, out.TaskQueueMaxVersions)
				} else {
					require.Equal(t, map[string]int64{"alpha": 9007199254740993, "beta": 3}, out.TaskQueueMaxVersions)
				}
			}
			m.mu.Lock()
			defer m.mu.Unlock()
			if mode == "lookup" || mode == "empty" {
				require.Empty(t, m.calls)
				return
			}
			require.Len(t, m.calls, 3)
			for _, req := range m.calls {
				require.Len(t, req.TaskQueueTypes, 1)
				save(fmt.Sprintf("%s-%d", req.TaskQueue, req.TaskQueueTypes[0]), req)
			}
		})
	}
}
