package dlq

import (
	"context"
	"encoding/json"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	hs "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/common/sdk"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// This executable owns only workflow tasks. The supervisor starts the
// activity worker only after this process exits, so a second workflow task cannot arrive.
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
	if os.Getenv("DLQ_ACTIVITY") == "" {
		t.Skip()
	}
	addr, ns := os.Getenv("DLQ_ADDR"), os.Getenv("DLQ_NS")
	id, run := os.Getenv("DLQ_ID"), os.Getenv("DLQ_RUN")
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	require.True(t, strings.HasPrefix(addr, "127.0.0.1:") && strings.HasPrefix(ns, "temporaltest-") && strings.HasPrefix(id, "evals-dlq-"))
	require.Equal(t, id, os.Getenv("DLQ_QUEUE"))
	ctx, cancel := context.WithTimeout(t.Context(), 35*time.Second)
	defer cancel()
	c, err := client.DialContext(ctx, client.Options{HostPort: addr, Namespace: ns, Identity: "dlq-activity-g", DataConverter: sdk.PreferProtoDataConverter})
	require.NoError(t, err)
	defer c.Close()
	d, err := c.DescribeWorkflowExecution(ctx, id, run)
	require.NoError(t, err)
	require.Equal(t, run, d.WorkflowExecutionInfo.Execution.RunId)
	require.Equal(t, WorkflowName, d.WorkflowExecutionInfo.Type.Name)
	require.Equal(t, id, d.WorkflowExecutionInfo.TaskQueue)
	require.Len(t, d.PendingActivities, 1)
	a := d.PendingActivities[0]
	require.Equal(t, os.Getenv("DLQ_ACTIVITY_ID"), a.ActivityId)
	require.Equal(t, os.Getenv("DLQ_ACTIVITY"), a.ActivityType.Name)
	require.Equal(t, os.Getenv("DLQ_ATTEMPT"), strconv.Itoa(int(a.Attempt)))

	// Hold the single execution slot until Stop prevents another poll. The
	// SDK drains both the destination calls and its normal result submission.
	started := make(chan struct{})
	endpoint, err := netip.ParseAddrPort(os.Getenv("DLQ_HISTORY_ADDR"))
	require.NoError(t, err)
	require.Equal(t, "127.0.0.1", endpoint.Addr().String())
	conn, err := grpc.NewClient("passthrough:///"+endpoint.String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	r := &replacement{Mode: os.Getenv("DLQ_MODE"), history: hs.NewHistoryServiceClient(conn)}
	r.onDelivery = func(delivery context.Context) {
		info := activity.GetInfo(delivery)
		if info.WorkflowExecution.ID != id || info.WorkflowExecution.RunID != run || info.ActivityID != a.ActivityId || info.ActivityType.Name != a.ActivityType.Name || info.Attempt != a.Attempt {
			panic("unexpected DLQ activity delivery")
		}
		r.Attempt = int(info.Attempt)
		close(started)
		<-activity.GetWorkerStopChannel(delivery)
	}
	w := worker.New(c, primitives.DLQActivityTQ, worker.Options{DisableWorkflowWorker: true, MaxConcurrentActivityExecutionSize: 1, MaxConcurrentActivityTaskPollers: 1, WorkerStopTimeout: 10 * time.Second})
	(&workerComponent{historyClient: r, taskClientDialer: TaskClientDialerFn(r.dial), currentClusterName: "to"}).RegisterActivities(w)
	require.NoError(t, w.Start())
	defer w.Stop()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}
