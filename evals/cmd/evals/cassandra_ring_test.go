package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// stopAll returns once all servers have exited and nobody listens on their
// ports anymore.
func (r *cassandraCombined) stopAll() {
	r.t.Helper()
	for len(r.c.peers) > 0 {
		cmd := r.c.peers[len(r.c.peers)-1]
		r.stop(cmd)
		require.True(r.t, cmd.ProcessState.Exited(), "%v", cmd.ProcessState)
		r.t.Logf("process %d is gone: %v", cmd.Process.Pid, cmd.ProcessState)
	}
	for _, port := range []int{7233, 7234, 7235, frontendMember, historyMember, matchingMember} {
		conn, err := net.DialTimeout("tcp", fmt.Sprint("127.0.0.1:", port), time.Second)
		if err == nil {
			conn.Close()
		}
		require.ErrorIs(r.t, err, syscall.ECONNREFUSED, "port %d", port)
	}
}

// liveOutage takes the quorum away from a running server and gives it back. A
// start that fails meanwhile is repeated until it succeeds, and the workflow
// must have started once.
func (r *cassandraCombined) liveOutage(id string) time.Duration {
	r.t.Helper()
	require.Len(r.t, r.c.peers, 1)
	server := r.c.peers[0]
	require.NoError(r.t, r.ring("outage"))
	request := &wf.StartWorkflowExecutionRequest{Namespace: "restart", WorkflowId: id, RequestId: uuid.NewString(),
		WorkflowType: &commonpb.WorkflowType{Name: "restart"}, TaskQueue: &taskqueuepb.TaskQueue{Name: "restart"}}
	start := func() (string, error) {
		attempt, cancel := context.WithTimeout(r.ctx, 5*time.Second)
		defer cancel()
		started, err := r.c.workflow.StartWorkflowExecution(attempt, request)
		// The request ID is the same, so it is the same start.
		require.NotEqual(r.t, codes.AlreadyExists, status.Code(err), "%v", err)
		return started.GetRunId(), err
	}
	for range 3 {
		_, err := start()
		require.Error(r.t, err, "a workflow started without a quorum")
		r.t.Logf("without a quorum: %v", err)
	}
	require.NoError(r.t, r.ring("restore"))
	restored := time.Now()
	var run string
	require.NoError(r.t, awaitRestoreFor(r.ctx, 2*time.Minute, id+" started", func(context.Context) (err error) {
		run, err = start()
		return err
	}))
	again, err := start()
	require.NoError(r.t, err)
	require.Equal(r.t, run, again, "the repeated request started another run")
	after := r.served(restored, id)
	require.NoError(r.t, server.Process.Signal(syscall.Signal(0)), "the server did not survive")
	info, err := r.c.workflow.DescribeWorkflowExecution(r.ctx, &wf.DescribeWorkflowExecutionRequest{Namespace: "restart", Execution: &commonpb.WorkflowExecution{WorkflowId: id}})
	require.NoError(r.t, err)
	require.Equal(r.t, run, info.GetWorkflowExecutionInfo().GetExecution().GetRunId())
	require.Equal(r.t, run, info.GetWorkflowExecutionInfo().GetFirstRunId())
	return after
}

// All services run in one process on three Cassandra nodes. That process is
// replaced while the quorum is lost and after it is back, and its replacement
// lives through another loss. Open workflows must end as with Go alone.
func TestCassandraCombinedRing(t *testing.T) {
	old, replacement := os.Getenv("OLD"), os.Getenv("REPLACEMENT")
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("RPC_QUORUM") != "true" || old == "" {
		t.Skip("requires disposable Actions services")
	}
	// The context of the test ends before its servers are stopped.
	ctx, cancel := context.WithTimeout(context.Background(), 28*time.Minute)
	t.Cleanup(cancel)
	r := startCombined(t, ctx)
	r.deploy(old + "-combined")
	sdk, started, release := r.startupWorker()
	r.repeatedTasks("repeated-first")

	row := fmt.Sprintf("| %s | %s |", old, replacement)
	exchanged := func(name string) {
		t.Helper()
		after := r.deploy(name)
		t.Logf("%s completed a workflow after %v", name, after)
		row += fmt.Sprintf(" %.1f s |", after.Seconds())
	}
	events := startupScenario(t, ctx, r.c, sdk, "ring", nil, started, release, func(stage string) {
		if stage == "second" {
			r.stopAll()
			require.NoError(t, r.ring("outage"))
			require.NoError(t, r.ring("restore"))
			exchanged(replacement + "-combined")
			r.repeatedTasks("repeated-second")
			return
		}
		after := r.liveOutage("outage-live")
		row += fmt.Sprintf(" %.1f s |", after.Seconds())
		r.repeatedTasks("repeated-live")
		r.stopAll()
		exchanged(old + "-combined")
	})
	r.repeatedTasks("repeated-return")

	r.stopAll()
	r.deploy("go-combined")
	reference := startupScenario(t, ctx, r.c, sdk, "reference", nil, started, release, func(string) {
		r.stopAll()
		r.deploy("go-combined")
	})
	require.Equal(t, reference, events, "the owners left different histories")
	require.Contains(t, strings.Join(events["second"], " "), "WorkflowExecutionCompleted")
	summarize(t, "| Old | Replacement | Replacement completes a workflow after | After a loss of the quorum while it runs | Old version again |", row)
}
