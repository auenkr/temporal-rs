package dlq

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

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
)

type recordingQueue struct {
	lost                  bool
	committed             []string
	acknowledged          int
	permanent             bool
	lines                 []string
	reads, deletes, dials int
	shards                []string
}

func (q *recordingQueue) log(format string, args ...any) {
	q.lines = append(q.lines, fmt.Sprintf(format, args...))
}

func (q *recordingQueue) GetDLQTasks(_ context.Context, r *history.GetDLQTasksRequest, _ ...grpc.CallOption) (*history.GetDLQTasksResponse, error) {
	if q.lost && q.reads == 2 && q.deletes != 2 {
		return nil, serviceerror.NewInvalidArgument("advanced before delete acknowledgement")
	}
	k := r.DlqKey
	q.log("read %d %s %s size=%d token=%x", k.TaskCategory, k.SourceCluster, k.TargetCluster, r.PageSize, r.NextPageToken)
	q.reads++
	if q.reads == 1 {
		return nil, serviceerror.NewUnavailable("later")
	}
	if q.reads > 3 {
		return nil, serviceerror.NewInvalidArgument("extra page")
	}
	page := &history.GetDLQTasksResponse{NextPageToken: []byte{0, 255, 128}}
	ids := []int64{0, 1, 2}
	if q.reads == 3 {
		ids = []int64{3, 4}
	}
	for _, id := range ids {
		page.DlqTasks = append(page.DlqTasks, &pb.HistoryDLQTask{Metadata: &pb.HistoryDLQTaskMetadata{MessageId: id}, Payload: &pb.HistoryTask{ShardId: 1 + int32(id%2), Blob: &common.DataBlob{EncodingType: 1, Data: []byte{byte(id), 255}}}})
	}
	return page, nil
}
func (q *recordingQueue) DeleteDLQTasks(_ context.Context, r *history.DeleteDLQTasksRequest, _ ...grpc.CallOption) (*history.DeleteDLQTasksResponse, error) {
	if q.lost {
		through, acks, writes := int64(2), 3, 4
		if q.deletes >= 2 {
			through, acks, writes = 3, 4, 5
		}
		if r.InclusiveMaxTaskMetadata.MessageId != through || q.acknowledged != acks || len(q.committed) != writes {
			return nil, serviceerror.NewInvalidArgument("premature deletion")
		}
	}
	k := r.DlqKey
	q.log("delete %d %s %s through=%d", k.TaskCategory, k.SourceCluster, k.TargetCluster, r.InclusiveMaxTaskMetadata.MessageId)
	q.deletes++
	if q.deletes == 1 {
		if q.lost {
			q.log("deleted 3 reply lost")
		}
		return nil, serviceerror.NewUnavailable("retry delete")
	}
	if q.lost && q.deletes == 2 {
		q.log("delete replay 0")
		return &history.DeleteDLQTasksResponse{}, nil
	}
	return &history.DeleteDLQTasksResponse{MessagesDeleted: 1}, nil
}
func (q *recordingQueue) dial(_ context.Context, cluster string) (TaskClient, error) {
	if cluster != "from" {
		return nil, serviceerror.NewInvalidArgument("wrong Admin destination")
	}
	q.dials++
	q.log("dial %s", cluster)
	q.shards = nil
	return AddTasksFn(func(_ context.Context, r *admin.AddTasksRequest) (*admin.AddTasksResponse, error) {
		row := fmt.Sprintf("shard %d", r.ShardId)
		for _, task := range r.Tasks {
			row += fmt.Sprintf(" %d/%d/%x", task.CategoryId, task.Blob.EncodingType, task.Blob.Data)
		}
		if q.lost {
			q.committed = append(q.committed, row)
			if q.dials == 1 && len(q.shards) == 1 {
				q.log("committed 2/2 replies 1/2")
				return nil, serviceerror.NewUnavailable("lost reply")
			}
			q.acknowledged++
		}
		q.shards = append(q.shards, row)
		// Go iterates a map. Fail the second call regardless of shard ID.
		if q.dials == 1 && len(q.shards) == 2 {
			if q.permanent {
				return nil, serviceerror.NewNotFound("unknown shard")
			}
			q.log("partial 1/2 retry")
			return nil, serviceerror.NewUnavailable("partial")
		}
		if (q.dials == 2 && len(q.shards) == 2) || q.dials == 3 {
			sort.Strings(q.shards)
			q.lines = append(q.lines, q.shards...)
		}
		return &admin.AddTasksResponse{}, nil
	}), nil
}

func TestIsolatedDLQActivities(t *testing.T) {
	q := &recordingQueue{}
	c := &workerComponent{historyClient: q, taskClientDialer: TaskClientDialerFn(q.dial), currentClusterName: "to"}
	env := new(testsuite.WorkflowTestSuite).NewTestWorkflowEnvironment()
	env.SetDataConverter(sdk.PreferProtoDataConverter)
	c.RegisterWorkflow(env)
	c.RegisterActivities(env)
	params := MergeParams{Key: Key{TaskCategoryID: 2, SourceCluster: "from", TargetCluster: "to"}, MaxMessageID: 3, BatchSize: 3}
	env.ExecuteWorkflow(WorkflowName, WorkflowParams{WorkflowType: WorkflowTypeMerge, MergeParams: params})
	require.NoError(t, env.GetWorkflowError())
	result, err := env.QueryWorkflow(QueryTypeProgress)
	require.NoError(t, err)
	var progress ProgressQueryResponse
	require.NoError(t, result.Get(&progress))
	require.Equal(t, int64(4), progress.NumberOfMessagesProcessed)
	require.Equal(t, 3, q.dials)
	require.Equal(t, 3, q.deletes)
	q.log("complete last=%d count=%d", progress.LastProcessedMessageID, progress.NumberOfMessagesProcessed)
	for _, json := range []string{`"AP+A"`, `null`, `[0,255,128]`} {
		var token []byte
		require.NoError(t, sdk.PreferProtoDataConverter.FromPayload(&common.Payload{Metadata: map[string][]byte{"encoding": []byte("json/plain")}, Data: []byte(json)}, &token))
		q.log("cursor %x", token)
	}
	failed := &recordingQueue{permanent: true}
	c = &workerComponent{historyClient: failed, taskClientDialer: TaskClientDialerFn(failed.dial), currentClusterName: "to"}
	env = new(testsuite.WorkflowTestSuite).NewTestWorkflowEnvironment()
	env.SetDataConverter(sdk.PreferProtoDataConverter)
	c.RegisterWorkflow(env)
	c.RegisterActivities(env)
	env.ExecuteWorkflow(WorkflowName, WorkflowParams{WorkflowType: WorkflowTypeMerge, MergeParams: params})
	var app *temporal.ApplicationError
	require.ErrorAs(t, env.GetWorkflowError(), &app)
	require.True(t, app.NonRetryable())
	require.Equal(t, errorTypeInvalidRequest, app.Type())
	require.Equal(t, 1, failed.dials)
	require.Zero(t, failed.deletes)
	result, err = env.QueryWorkflow(QueryTypeProgress)
	require.NoError(t, err)
	progress = ProgressQueryResponse{}
	require.NoError(t, result.Get(&progress))
	require.Zero(t, progress.NumberOfMessagesProcessed)
	q.lines = append(q.lines, failed.lines...)
	q.log("failed %s deletes=%d count=%d", app.Type(), failed.deletes, progress.NumberOfMessagesProcessed)
	lost := &recordingQueue{lost: true}
	fresh := func() *workerComponent {
		return &workerComponent{historyClient: lost, taskClientDialer: TaskClientDialerFn(lost.dial), currentClusterName: "to"}
	}
	env = new(testsuite.WorkflowTestSuite).NewTestWorkflowEnvironment()
	env.SetDataConverter(sdk.PreferProtoDataConverter)
	fresh().RegisterWorkflow(env)
	env.RegisterActivityWithOptions(func(ctx context.Context, p MergeParams, token []byte) (*history.GetDLQTasksResponse, error) {
		return fresh().readTasks(ctx, p, token)
	}, activity.RegisterOptions{Name: readTasksActivityName})
	env.RegisterActivityWithOptions(func(ctx context.Context, p MergeParams, tasks []*pb.HistoryTask) error {
		return fresh().reEnqueueTasks(ctx, p, tasks)
	}, activity.RegisterOptions{Name: reEnqueueTasksActivityName})
	env.RegisterActivityWithOptions(func(ctx context.Context, p DeleteParams) (*history.DeleteDLQTasksResponse, error) {
		return fresh().deleteTasks(ctx, p)
	}, activity.RegisterOptions{Name: deleteTasksActivityName})
	params.TaskCategoryID = 3
	env.ExecuteWorkflow(WorkflowName, WorkflowParams{WorkflowType: WorkflowTypeMerge, MergeParams: params})
	require.NoError(t, env.GetWorkflowError())
	result, err = env.QueryWorkflow(QueryTypeProgress)
	require.NoError(t, err)
	progress = ProgressQueryResponse{}
	require.NoError(t, result.Get(&progress))
	require.Equal(t, int64(4), progress.NumberOfMessagesProcessed)
	require.Equal(t, 3, lost.dials)
	require.Equal(t, 3, lost.deletes)
	lost.log("complete last=%d count=%d", progress.LastProcessedMessageID, progress.NumberOfMessagesProcessed)
	sort.Strings(lost.committed)
	require.Equal(t, []string{"shard 1 3/1/00ff 3/1/02ff", "shard 1 3/1/00ff 3/1/02ff", "shard 2 3/1/01ff", "shard 2 3/1/01ff", "shard 2 3/1/03ff"}, lost.committed)
	q.lines = append(q.lines, lost.lines...)
	q.lines = append(q.lines, lost.committed...)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("QUEUE_RESULTS"), "go.txt"), []byte(strings.Join(q.lines, "\n")+"\n"), 0600))
}
