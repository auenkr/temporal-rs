package dlq

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	pb "go.temporal.io/server/api/common/v1"
	"go.temporal.io/server/common/sdk"
	"google.golang.org/protobuf/proto"
)

// This executable owns only workflow tasks. The supervisor does not poll an
// activity until this process exits, so a second workflow task cannot arrive.
func TestDLQServerWorkflow(t *testing.T) {
	addr := os.Getenv("DLQ_ADDR")
	ns := os.Getenv("DLQ_NS")
	queue := os.Getenv("DLQ_QUEUE")
	if addr == "" {
		t.Skip()
	}
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	require.True(t, strings.HasPrefix(addr, "127.0.0.1:") && strings.HasPrefix(ns, "temporaltest-") && strings.HasPrefix(queue, "evals-dlq-"))
	worker.SetStickyWorkflowCacheSize(0)
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	defer cancel()
	c, err := client.DialContext(ctx, client.Options{HostPort: addr, Namespace: ns, Identity: "dlq-go", DataConverter: sdk.PreferProtoDataConverter})
	require.NoError(t, err)
	defer c.Close()
	w := worker.New(c, queue, worker.Options{LocalActivityWorkerOnly: true, DisableEagerActivities: true, WorkflowPanicPolicy: worker.FailWorkflow})
	(&workerComponent{currentClusterName: "to"}).RegisterWorkflow(w)
	require.NoError(t, w.Start())
	defer w.Stop()
	id := os.Getenv("DLQ_ID")
	run := os.Getenv("DLQ_RUN")
	require.Eventually(t, func() bool {
		d, err := c.DescribeWorkflowExecution(ctx, id, run)
		return err == nil && (len(d.PendingActivities) > 0 || d.WorkflowExecutionInfo.Status != enums.WORKFLOW_EXECUTION_STATUS_RUNNING)
	}, 20*time.Second, 25*time.Millisecond)
	q, err := c.QueryWorkflow(ctx, id, run, QueryTypeProgress)
	require.NoError(t, err)
	var p ProgressQueryResponse
	require.NoError(t, q.Get(&p))
	data, err := json.Marshal(p)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(os.Getenv("DLQ_REPLY"), data, 0600))
}

func TestDLQServerActivity(t *testing.T) {
	if os.Getenv("DLQ_TASK") == "" {
		t.Skip()
	}
	data, err := os.ReadFile(os.Getenv("DLQ_TASK"))
	require.NoError(t, err)
	var task ws.PollActivityTaskQueueResponse
	require.NoError(t, proto.Unmarshal(data, &task))
	r := &replacement{Mode: os.Getenv("DLQ_MODE"), Attempt: int(task.Attempt)}
	c := &workerComponent{historyClient: r, taskClientDialer: TaskClientDialerFn(r.dial), currentClusterName: "to"}
	dc := sdk.PreferProtoDataConverter
	var result any
	switch task.ActivityType.Name {
	case readTasksActivityName:
		var p MergeParams
		var cursor []byte
		require.NoError(t, dc.FromPayloads(task.Input, &p, &cursor))
		result, err = c.readTasks(t.Context(), p, cursor)
	case reEnqueueTasksActivityName:
		var p MergeParams
		var tasks []*pb.HistoryTask
		require.NoError(t, dc.FromPayloads(task.Input, &p, &tasks))
		err = c.reEnqueueTasks(t.Context(), p, tasks)
	case deleteTasksActivityName:
		var p DeleteParams
		require.NoError(t, dc.FromPayloads(task.Input, &p))
		result, err = c.deleteTasks(t.Context(), p)
	default:
		t.Fatal(task.ActivityType)
	}
	var out []byte
	if err != nil {
		var lost *serviceerror.Unavailable
		require.ErrorAs(t, err, &lost)
		out = []byte("lost")
	} else if result != nil {
		var p *common.Payloads
		p, err = dc.ToPayloads(result)
		require.NoError(t, err)
		out, err = proto.Marshal(p)
		require.NoError(t, err)
	}
	require.NoError(t, os.WriteFile(os.Getenv("DLQ_REPLY"), out, 0600))
}
