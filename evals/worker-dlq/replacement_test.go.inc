package dlq

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	common "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	admin "go.temporal.io/server/api/adminservice/v1"
	pb "go.temporal.io/server/api/common/v1"
	history "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/sdk"
	"google.golang.org/grpc"
)

type replacement struct {
	Mode, Op string
	Attempt  int
	Merge    MergeParams
	Delete   DeleteParams
	Tasks    []*pb.HistoryTask
	Token    []byte
	Page     *history.GetDLQTasksResponse
	Deleted  *history.DeleteDLQTasksResponse
	Retry    bool
}

func (r *replacement) rpc(op string, args ...string) string {
	argv := []string{os.Getenv("DLQ_DEST"), os.Getenv("DLQ_ENGINE"), "go", r.Mode, op, strconv.Itoa(r.Attempt), strconv.Itoa(os.Getpid())}
	cmd := exec.Command("python3", append(argv, args...)...)
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	if err != nil {
		panic(err)
	}
	return strings.TrimSpace(string(out))
}
func (r *replacement) GetDLQTasks(_ context.Context, req *history.GetDLQTasksRequest, _ ...grpc.CallOption) (*history.GetDLQTasksResponse, error) {
	k := req.DlqKey
	if len(req.NextPageToken) != 0 {
		panic("extra read")
	}
	ids := r.rpc("read", fmt.Sprint(k.TaskCategory), k.SourceCluster, k.TargetCluster, fmt.Sprint(req.PageSize))
	page := &history.GetDLQTasksResponse{}
	for _, s := range strings.Fields(ids) {
		id, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			panic(err)
		}
		page.DlqTasks = append(page.DlqTasks, &pb.HistoryDLQTask{Metadata: &pb.HistoryDLQTaskMetadata{MessageId: id}, Payload: &pb.HistoryTask{ShardId: 1 + int32(id%2), Blob: &common.DataBlob{EncodingType: 1, Data: []byte{byte(id), 255}}}})
	}
	return page, nil
}
func (r *replacement) DeleteDLQTasks(_ context.Context, req *history.DeleteDLQTasksRequest, _ ...grpc.CallOption) (*history.DeleteDLQTasksResponse, error) {
	k := req.DlqKey
	reply := r.rpc("delete", fmt.Sprint(k.TaskCategory), k.SourceCluster, k.TargetCluster, fmt.Sprint(req.InclusiveMaxTaskMetadata.MessageId))
	if reply == "lost" {
		return nil, serviceerror.NewUnavailable("lost delete reply")
	}
	n, err := strconv.ParseInt(reply, 10, 64)
	if err != nil {
		panic(err)
	}
	return &history.DeleteDLQTasksResponse{MessagesDeleted: n}, nil
}
func (r *replacement) dial(_ context.Context, cluster string) (TaskClient, error) {
	return AddTasksFn(func(_ context.Context, req *admin.AddTasksRequest) (*admin.AddTasksResponse, error) {
		args := []string{cluster, fmt.Sprint(req.ShardId)}
		for _, v := range req.Tasks {
			args = append(args, fmt.Sprintf("%d/%d/%x", v.CategoryId, v.Blob.EncodingType, v.Blob.Data))
		}
		if r.rpc("add", args...) == "lost" {
			return nil, serviceerror.NewUnavailable("lost add reply")
		}
		return &admin.AddTasksResponse{}, nil
	}), nil
}
func TestDLQChild(t *testing.T) {
	if os.Getenv("DLQ_CHILD") == "" {
		t.Skip()
	}
	var r replacement
	require.NoError(t, json.Unmarshal([]byte(os.Getenv("DLQ_CHILD")), &r))
	c := &workerComponent{historyClient: &r, taskClientDialer: TaskClientDialerFn(r.dial), currentClusterName: "to"}
	var err error
	switch r.Op {
	case "read":
		r.Page, err = c.readTasks(context.Background(), r.Merge, r.Token)
	case "add":
		err = c.reEnqueueTasks(context.Background(), r.Merge, r.Tasks)
	case "delete":
		r.Deleted, err = c.deleteTasks(context.Background(), r.Delete)
	default:
		t.Fatal(r.Op)
	}
	if err != nil {
		var unavailable *serviceerror.Unavailable
		require.ErrorAs(t, err, &unavailable)
		r.Retry = true
	}
	data, err := json.Marshal(r)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(os.Getenv("DLQ_REPLY"), data, 0600))
}

func TestDLQReplacement(t *testing.T) {
	if os.Getenv("DLQ_ENGINE") == "" {
		t.Skip()
	}
	var lines []string
	for _, mode := range []string{"merge", "purge"} {
		dir := t.TempDir()
		var failedAt time.Time
		invoke := func(ctx context.Context, r *replacement) error {
			r.Mode = mode
			r.Attempt = int(activity.GetInfo(ctx).Attempt)
			if r.Attempt > 1 {
				policy := mergeActivityRetryPolicy
				if r.Op == "delete" {
					policy = deleteActivityRetryPolicy
				}
				delay := time.Duration(float64(policy.InitialInterval) * math.Pow(policy.BackoffCoefficient, float64(r.Attempt-2)))
				// The SDK test clock can skip timers. Enforce the same minimum on a monotonic clock.
				time.Sleep(time.Until(failedAt.Add(delay)))
				elapsed := time.Since(failedAt)
				if elapsed < delay {
					panic("early retry")
				}
				fmt.Printf("%s %s attempt=%d delay=%s actual=%s\n", mode, r.Op, r.Attempt, delay, elapsed)
				lines = append(lines, fmt.Sprintf("%s %s %d %d", mode, r.Op, r.Attempt, delay.Milliseconds()))
			}
			data, err := json.Marshal(r)
			if err != nil {
				panic(err)
			}
			reply := filepath.Join(dir, fmt.Sprintf("%s-%d", r.Op, r.Attempt))
			cmd := exec.Command(os.Args[0], "-test.run=^TestDLQChild$")
			cmd.Env = append(os.Environ(), "DLQ_CHILD="+string(data), "DLQ_REPLY="+reply)
			if out, err := cmd.CombinedOutput(); err != nil {
				panic(string(out))
			}
			data, err = os.ReadFile(reply)
			if err != nil {
				panic(err)
			}
			if err = json.Unmarshal(data, r); err != nil {
				panic(err)
			}
			if r.Retry {
				failedAt = time.Now()
				return serviceerror.NewUnavailable("lost reply")
			}
			return nil
		}
		env := new(testsuite.WorkflowTestSuite).NewTestWorkflowEnvironment()
		env.SetDataConverter(sdk.PreferProtoDataConverter)
		(&workerComponent{currentClusterName: "to"}).RegisterWorkflow(env)
		env.RegisterActivityWithOptions(func(ctx context.Context, p MergeParams, token []byte) (*history.GetDLQTasksResponse, error) {
			r := &replacement{Op: "read", Merge: p, Token: token}
			err := invoke(ctx, r)
			return r.Page, err
		}, activity.RegisterOptions{Name: readTasksActivityName})
		env.RegisterActivityWithOptions(func(ctx context.Context, p MergeParams, tasks []*pb.HistoryTask) error {
			return invoke(ctx, &replacement{Op: "add", Merge: p, Tasks: tasks})
		}, activity.RegisterOptions{Name: reEnqueueTasksActivityName})
		env.RegisterActivityWithOptions(func(ctx context.Context, p DeleteParams) (*history.DeleteDLQTasksResponse, error) {
			r := &replacement{Op: "delete", Delete: p}
			err := invoke(ctx, r)
			return r.Deleted, err
		}, activity.RegisterOptions{Name: deleteTasksActivityName})
		key := Key{TaskCategoryID: 3, SourceCluster: "from", TargetCluster: "to"}
		p := WorkflowParams{WorkflowType: WorkflowTypeMerge, MergeParams: MergeParams{Key: key, MaxMessageID: 2, BatchSize: 3}}
		want := int64(3)
		if mode == "purge" {
			p = WorkflowParams{WorkflowType: WorkflowTypeDelete, DeleteParams: DeleteParams{Key: key, MaxMessageID: 2}}
			want = 0
		}
		env.ExecuteWorkflow(WorkflowName, p)
		require.NoError(t, env.GetWorkflowError())
		result, err := env.QueryWorkflow(QueryTypeProgress)
		require.NoError(t, err)
		var progress ProgressQueryResponse
		require.NoError(t, result.Get(&progress))
		require.Equal(t, want, progress.NumberOfMessagesProcessed)
		require.Equal(t, int64(2), progress.LastProcessedMessageID)
		require.Equal(t, key, progress.DlqKey)
		lines = append(lines, fmt.Sprintf("%s last=%d count=%d", mode, progress.LastProcessedMessageID, progress.NumberOfMessagesProcessed))
	}
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("QUEUE_RESULTS"), "go-"+os.Getenv("DLQ_ENGINE")+".txt"), []byte(strings.Join(lines, "\n")+"\n"), 0600))
}
