package deletenamespace

import (
    "context"
    "encoding/json"
    "os"
    "path/filepath"
    "testing"

    "github.com/stretchr/testify/mock"
    "github.com/stretchr/testify/require"
    historypb "go.temporal.io/api/history/v1"
    "go.temporal.io/api/serviceerror"
    "go.temporal.io/sdk/temporal"
    "go.temporal.io/sdk/testsuite"
    "go.temporal.io/sdk/worker"
    "go.temporal.io/sdk/workflow"
    persistencespb "go.temporal.io/server/api/persistence/v1"
    "go.temporal.io/server/common/log"
    "go.temporal.io/server/common/namespace"
    "go.temporal.io/server/common/persistence"
    "go.uber.org/mock/gomock"
    "google.golang.org/protobuf/proto"
)

var sequenceCases = []string{"ok", "collision", "mark", "name", "rename"}

// The runner appends the two validated steps verbatim from the pinned workflow.
func TestSequence(t *testing.T) {
    for _, scenario := range sequenceCases {
        t.Run(scenario, func(t *testing.T) {
            var suite testsuite.WorkflowTestSuite
            env := suite.NewTestWorkflowEnvironment()
            store := persistence.NewMockMetadataManager(gomock.NewController(t))
            a := &localActivities{metadataManager:store, logger:log.NewNoopLogger()}
            trace := [][]string{}
            record := func(args ...string) { trace = append(trace, args) }
            // Terminal errors isolate workflow short-circuiting from SDK retry timing.
            terminal := func(err error) error {
                if err == nil { return nil }
                return temporal.NewNonRetryableApplicationError(err.Error(), "fixture", nil)
            }
            store.EXPECT().GetMetadata(gomock.Any()).Return(&persistence.GetMetadataResponse{NotificationVersion:91}, nil)
            store.EXPECT().GetNamespace(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, req *persistence.GetNamespaceRequest) (*persistence.GetNamespaceResponse, error) {
                record("lookup", req.Name)
                if req.Name == "test" || (scenario == "collision" && req.Name == "test-deleted-abcde") {
                    return &persistence.GetNamespaceResponse{Namespace:&persistencespb.NamespaceDetail{Info:&persistencespb.NamespaceInfo{Name:req.Name, Id:"abcde123"}}}, nil
                }
                if scenario == "name" { return nil, serviceerror.NewUnavailable("name") }
                return nil, serviceerror.NewNamespaceNotFound(req.Name)
            }).AnyTimes()
            store.EXPECT().UpdateNamespace(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, req *persistence.UpdateNamespaceRequest) error {
                record("update", req.Namespace.Info.Name)
                if scenario == "mark" { return serviceerror.NewUnavailable("mark") }
                return nil
            })
            store.EXPECT().RenameNamespace(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, req *persistence.RenameNamespaceRequest) error {
                record("write", req.PreviousName, req.NewName)
                if scenario == "rename" { return serviceerror.NewUnavailable("rename") }
                return nil
            }).AnyTimes()
            env.OnActivity(a.MarkNamespaceDeletedActivity, mock.Anything, mock.Anything).Return(func(ctx context.Context, n namespace.Name) error {
                record("mark", string(n))
                return terminal(a.MarkNamespaceDeletedActivity(ctx,n))
            })
            env.OnActivity(a.GenerateDeletedNamespaceNameActivity, mock.Anything, mock.Anything, mock.Anything).Return(func(ctx context.Context, id namespace.ID, n namespace.Name) (namespace.Name,error) {
                record("name", string(id), string(n))
                result, err := a.GenerateDeletedNamespaceNameActivity(ctx,id,n)
                return result, terminal(err)
            })
            env.OnActivity(a.RenameNamespaceActivity, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(func(ctx context.Context, id namespace.ID, n, next namespace.Name) error {
                record("rename", string(id), string(n), string(next))
                return terminal(a.RenameNamespaceActivity(ctx,id,n,next))
            })
            env.ExecuteWorkflow(ValidatedSequence)
            require.True(t, env.IsWorkflowCompleted())
            if scenario == "ok" || scenario == "collision" {
                require.NoError(t, env.GetWorkflowError())
                var result DeleteNamespaceWorkflowResult
                require.NoError(t, env.GetWorkflowResult(&result))
                record("result", string(result.DeletedNamespaceID), string(result.DeletedNamespace))
            } else {
                require.Error(t, env.GetWorkflowError())
                record("failed")
            }
            data, err := json.Marshal(trace)
            require.NoError(t, err)
            t.Logf("%s %s", scenario, data)
            require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("SEQUENCE_DIR"), scenario+".json"),data,0600))
        })
    }
}

func TestSequenceReplay(t *testing.T) {
    for _, scenario := range sequenceCases {
        t.Run(scenario, func(t *testing.T) {
            data, err := os.ReadFile(filepath.Join(os.Getenv("SEQUENCE_DIR"),scenario+".pb"))
            require.NoError(t,err)
            var history historypb.History
            require.NoError(t,proto.Unmarshal(data,&history))
            replayer := worker.NewWorkflowReplayer()
            replayer.RegisterWorkflow(ValidatedSequence)
            require.NoError(t,replayer.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()),&history))
        })
    }
}

func ValidatedSequence(ctx workflow.Context) (DeleteNamespaceWorkflowResult, error) {
    var result DeleteNamespaceWorkflowResult
    var la *localActivities
    params := DeleteNamespaceWorkflowParams{Namespace:"test", NamespaceID:"abcde123"}
    var err error
