package dlq

import (
	"context"
	"encoding/base64"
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
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
	admin "go.temporal.io/server/api/adminservice/v1"
	pb "go.temporal.io/server/api/common/v1"
	history "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/sdk"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

type replacement struct {
	history    HistoryClient
	onDelivery func(context.Context)
	Mode, Op   string
	Attempt    int
	Merge      MergeParams
	Delete     DeleteParams
	Tasks      []*pb.HistoryTask
	Token      []byte
	Page       *history.GetDLQTasksResponse
	Deleted    *history.DeleteDLQTasksResponse
	Retry      bool
}

func (r *replacement) rpc(op string, args ...string) string {
	argv := []string{os.Getenv("DLQ_DEST"), os.Getenv("DLQ_ENGINE"), "go", r.Mode, op, strconv.Itoa(r.Attempt), strconv.Itoa(os.Getpid())}
	if owner := os.Getenv("DLQ_OWNER"); owner != "" {
		argv[2] = owner
	}
	cmd := exec.Command("python3", append(argv, args...)...)
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	if err != nil {
		panic(err)
	}
	return strings.TrimSpace(string(out))
}
func (r *replacement) GetDLQTasks(ctx context.Context, req *history.GetDLQTasksRequest, _ ...grpc.CallOption) (*history.GetDLQTasksResponse, error) {
	if r.onDelivery != nil {
		r.onDelivery(ctx)
	}
	if r.history != nil {
		page, err := r.history.GetDLQTasks(ctx, req)
		if err == nil {
			r.rpc("read", fmt.Sprint(len(page.DlqTasks)))
		}
		return page, err
	}
	k := req.DlqKey
	ids := r.rpc("read", fmt.Sprint(k.TaskCategory), k.SourceCluster, k.TargetCluster, fmt.Sprint(req.PageSize), fmt.Sprintf("%x", req.NextPageToken))
	page := &history.GetDLQTasksResponse{}
	if os.Getenv("DLQ_OWNER") != "" && len(req.NextPageToken) == 0 {
		page.NextPageToken = []byte{0, 255, 128}
	}
	for _, s := range strings.Fields(ids) {
		id, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			panic(err)
		}
		page.DlqTasks = append(page.DlqTasks, &pb.HistoryDLQTask{Metadata: &pb.HistoryDLQTaskMetadata{MessageId: id}, Payload: &pb.HistoryTask{ShardId: 1 + int32(id%2), Blob: &common.DataBlob{EncodingType: 1, Data: []byte{byte(id), 255}}}})
	}
	return page, nil
}
func (r *replacement) DeleteDLQTasks(ctx context.Context, req *history.DeleteDLQTasksRequest, _ ...grpc.CallOption) (*history.DeleteDLQTasksResponse, error) {
	if r.onDelivery != nil {
		r.onDelivery(ctx)
	}
	if r.history != nil {
		result, err := r.history.DeleteDLQTasks(ctx, req)
		if err == nil && r.rpc("delete", fmt.Sprint(result.MessagesDeleted)) == "lost" {
			return nil, serviceerror.NewUnavailable("lost delete reply")
		}
		return result, err
	}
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
func (r *replacement) dial(ctx context.Context, cluster string) (TaskClient, error) {
	if r.onDelivery != nil {
		r.onDelivery(ctx)
	}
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
		if selected := os.Getenv("DLQ_CASE"); selected != "" && selected != mode {
			continue
		}
		journal := loadJournal(t)
		dir := t.TempDir()
		var failedAt time.Time
		invoke := func(ctx context.Context, r *replacement) error {
			r.Mode = mode
			r.Attempt = int(activity.GetInfo(ctx).Attempt)
			if journal != nil {
				if handled, err := journal.replay(r); handled {
					return err
				}
			} else if r.Attempt > 1 {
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
			if journal != nil {
				journal.record(r)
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
		if journal != nil {
			p.MergeParams.MaxMessageID = 3
		}
		if mode == "purge" {
			p = WorkflowParams{WorkflowType: WorkflowTypeDelete, DeleteParams: DeleteParams{Key: key, MaxMessageID: 2}}
			want = 0
		}
		env.ExecuteWorkflow(WorkflowName, p)
		if journal == nil || !journal.paused {
			require.NoError(t, env.GetWorkflowError())
		} else {
			var app *temporal.ApplicationError
			require.ErrorAs(t, env.GetWorkflowError(), &app)
			require.Equal(t, "fixture-pause", app.Type())
		}
		result, err := env.QueryWorkflow(QueryTypeProgress)
		require.NoError(t, err)
		var progress ProgressQueryResponse
		require.NoError(t, result.Get(&progress))
		if journal != nil {
			require.Equal(t, key, progress.DlqKey)
			require.Equal(t, len(journal.history), journal.index)
			data, err := json.Marshal(append(journal.output, progress.LastProcessedMessageID, progress.NumberOfMessagesProcessed, !journal.paused))
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(os.Getenv("DLQ_CHECKPOINT"), data, 0600))
			return
		}
		require.Equal(t, want, progress.NumberOfMessagesProcessed)
		require.Equal(t, int64(2), progress.LastProcessedMessageID)
		require.Equal(t, key, progress.DlqKey)
		lines = append(lines, fmt.Sprintf("%s last=%d count=%d", mode, progress.LastProcessedMessageID, progress.NumberOfMessagesProcessed))
	}
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("QUEUE_RESULTS"), "go-"+os.Getenv("DLQ_ENGINE")+".txt"), []byte(strings.Join(lines, "\n")+"\n"), 0600))
}

// An SDK test environment has no server journal. Replay past outcomes before
// admitting one new attempt. A test-only terminal error stops the next call.
type driverJournal struct {
	history [][]any
	index   int
	output  []any
	paused  bool
}

func loadJournal(t *testing.T) *driverJournal {
	if os.Getenv("DLQ_OWNER") == "" {
		return nil
	}
	j := &driverJournal{output: []any{"replay", 0, 0, ""}}
	require.NoError(t, json.Unmarshal([]byte(os.Getenv("DLQ_HISTORY")), &j.history))
	return j
}
func (j *driverJournal) replay(r *replacement) (bool, error) {
	if j.index == len(j.history) {
		if j.output[0] == "replay" {
			return false, nil
		}
		j.paused = true
		return true, temporal.NewNonRetryableApplicationError("handoff", "fixture-pause", nil)
	}
	row := j.history[j.index]
	j.index++
	if row[0] != r.Op || int(row[1].(float64)) != r.Attempt {
		panic("divergent operation or retry attempt")
	}
	if row[3] == "lost" {
		return true, serviceerror.NewUnavailable("lost reply")
	}
	if r.Op != "add" {
		data, err := base64.StdEncoding.DecodeString(row[3].(string))
		if err != nil {
			panic(err)
		}
		var payloads common.Payloads
		if err = proto.Unmarshal(data, &payloads); err != nil {
			panic(err)
		}
		if r.Op == "read" {
			r.Page = &history.GetDLQTasksResponse{}
			err = sdk.PreferProtoDataConverter.FromPayloads(&payloads, r.Page)
		} else {
			r.Deleted = &history.DeleteDLQTasksResponse{}
			err = sdk.PreferProtoDataConverter.FromPayloads(&payloads, r.Deleted)
		}
		if err != nil {
			panic(err)
		}
	}
	return true, nil
}
func (j *driverJournal) record(r *replacement) {
	delay := int64(0)
	payload := ""
	if r.Retry {
		p := mergeActivityRetryPolicy
		if r.Op == "delete" {
			p = deleteActivityRetryPolicy
		}
		if r.Attempt >= int(p.MaximumAttempts) {
			panic("exhausted retries")
		}
		delay = time.Duration(float64(p.InitialInterval) * math.Pow(p.BackoffCoefficient, float64(r.Attempt-1))).Milliseconds()
		payload = "lost"
	} else if r.Op != "add" {
		var result any = r.Page
		if r.Op == "delete" {
			result = r.Deleted
		}
		payloads, err := sdk.PreferProtoDataConverter.ToPayloads(result)
		if err != nil {
			panic(err)
		}
		data, err := proto.Marshal(payloads)
		if err != nil {
			panic(err)
		}
		payload = base64.StdEncoding.EncodeToString(data)
	}
	j.output = []any{r.Op, r.Attempt, delay, payload}
}
