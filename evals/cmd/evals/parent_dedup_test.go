package main

import (
	"context"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// The normal server binaries run without any parent overlay or shared poller.
// Keep the same Frontend, Matching and database while replacing History.
func TestParentRequestReplay(t *testing.T) {
	pair := os.Getenv("PARENT_REPLAY")
	if pair == "" {
		t.Skip("Actions replay control")
	}
	require.Contains(t, []string{"go_go", "rust_rust", "go_rust", "rust_go"}, pair)
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	require.Equal(t, "127.0.0.1", os.Getenv("SQL_HOST"))
	require.Equal(t, "5432", os.Getenv("SQL_PORT"))
	require.Equal(t, "temporal_replay_"+pair, os.Getenv("DBNAME"))
	require.Equal(t, "temporal_visibility_replay_"+pair, os.Getenv("VISIBILITY_DBNAME"))
	first, second, _ := strings.Cut(pair, "_")
	dir := os.Getenv("RESULTS")
	cfg := filepath.Join(dir, "default.yaml")
	require.NoError(t, os.WriteFile(cfg, []byte("{}\n"), 0600))
	t.Setenv("DYNAMIC_CONFIG", cfg)
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	env, e := serverEnvironment()
	require.NoError(t, e)
	previous := cluster.Services
	cluster.Services = []string{"matching", "history", "frontend"}
	defer func() { cluster.Services = previous }()
	bins := map[string]string{cluster.Go: os.Getenv("GO_PRISTINE"), cluster.Rust: os.Getenv("RUST_SERVER")}
	c, e := cluster.Start(ctx, cluster.Config{Impl: map[string]string{"matching": cluster.Go, "frontend": cluster.Go, "history": first}, Env: env, LogDir: dir, Binaries: bins})
	require.NoError(t, e)
	defer c.Kill()
	ns := "evals-parent-" + uuid.NewString()
	cli, e := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: ns})
	require.NoError(t, e)
	defer cli.Close()
	api := cli.WorkflowService()
	_, e = api.RegisterNamespace(ctx, &ws.RegisterNamespaceRequest{Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	require.NoError(t, e)
	require.Eventually(t, func() bool {
		d, e := api.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: ns})
		return e == nil && !d.IsGlobalNamespace && d.NamespaceInfo.Id != ""
	}, 30*time.Second, 250*time.Millisecond)
	type sample struct {
		request *ws.SignalWithStartWorkflowExecutionRequest
		run     string
		before  *history.History
		started bool
	}
	var cases []sample
	read := func(id string) *history.History {
		h, e := fullLocalHistory(ctx, api, ns, &common.WorkflowExecution{WorkflowId: id})
		require.NoError(t, e)
		return h
	}
	for _, closed := range []bool{false, true} {
		id := "processor-" + uuid.NewString()
		req := &ws.SignalWithStartWorkflowExecutionRequest{Namespace: ns, WorkflowId: id, RequestId: uuid.NewString(), WorkflowType: &common.WorkflowType{Name: "temporal-sys-parent-close-policy-workflow"}, TaskQueue: &tq.TaskQueue{Name: "temporal-sys-processor-parent-close-policy"}, WorkflowIdReusePolicy: enums.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE, SignalName: "ParentClosePolicyProcessorChannelName", WorkflowTaskTimeout: durationpb.New(time.Minute), Identity: "history-service"}
		// Drop the successful reply. Resolve the run and both IDs independently from history.
		_, e = api.SignalWithStartWorkflowExecution(ctx, req)
		require.NoError(t, e)
		follow := proto.Clone(req).(*ws.SignalWithStartWorkflowExecutionRequest)
		follow.RequestId = uuid.NewString()
		_, e = api.SignalWithStartWorkflowExecution(ctx, follow)
		require.NoError(t, e)
		if closed {
			require.NoError(t, cli.TerminateWorkflow(ctx, id, "", "finish replay control"))
		}
		h := read(id)
		run := h.Events[0].GetWorkflowExecutionStartedEventAttributes().GetOriginalExecutionRunId()
		require.NoError(t, uuid.Validate(run))
		var ids []string
		for _, event := range h.Events {
			if x := event.GetWorkflowExecutionSignaledEventAttributes(); x != nil {
				ids = append(ids, x.RequestId)
			}
		}
		require.Equal(t, []string{req.RequestId, follow.RequestId}, ids)
		cases = append(cases, sample{req, run, h, true}, sample{follow, run, h, false})
	}
	replay := func(stage string) {
		for i, s := range cases {
			response, e := api.SignalWithStartWorkflowExecution(ctx, s.request)
			require.NoError(t, e)
			require.Equal(t, s.run, response.RunId)
			require.Equal(t, s.run, response.FirstExecutionRunId)
			require.Equal(t, s.started, response.Started)
			require.Equal(t, s.request.RequestId, response.GetSignalLink().GetWorkflowEvent().GetRequestIdRef().GetRequestId())
			require.True(t, proto.Equal(s.before, read(s.request.WorkflowId)))
			t.Logf("REPLAY %s closed=%t created=%t signals=2 unchanged", stage, i >= 2, s.started)
		}
	}
	replay("before")
	successors := []parentSuccessor{prepareSuccessor(t, ctx, cli, cases[0].request, "continue"), prepareSuccessor(t, ctx, cli, cases[0].request, "reuse")}
	before := c.PIDs()
	_, e = verifyBinary(before["history"], bins[first])
	require.NoError(t, e)
	require.NoError(t, c.SwapHistory(ctx, second))
	after := c.PIDs()
	require.NotEqual(t, before["history"], after["history"])
	require.Equal(t, before["frontend"], after["frontend"])
	require.Equal(t, before["matching"], after["matching"])
	_, e = verifyBinary(after["history"], bins[second])
	require.NoError(t, e)
	t.Logf("History replacement %s -> %s pids %v -> %v", first, second, before, after)
	replay("after")
	for _, s := range successors {
		s.counterexample(t, ctx, cli)
	}
	// A new current run is a hard boundary. Do not replay a prior ID into it.
	old := cases[2]
	other := proto.Clone(old.request).(*ws.SignalWithStartWorkflowExecutionRequest)
	other.RequestId = uuid.NewString()
	successor, e := api.SignalWithStartWorkflowExecution(ctx, other)
	require.NoError(t, e)
	require.NotEqual(t, old.run, successor.RunId)
	require.False(t, sameParentSlot(old.run, successor.RunId))
	t.Log("REPLAY newer current run withheld")
}

func sameParentSlot(expected, current string) bool {
	return expected == current && current != uuid.Nil.String() && uuid.Validate(current) == nil
}

// The preceding Actions step exports this revision only after all four
// unmodified History combinations pass with identical traces.
func replayVerified(revision string) bool {
	_, e := hex.DecodeString(revision)
	return e == nil && len(revision) == 40 && revision == os.Getenv("GITHUB_SHA") && os.Getenv("GITHUB_ACTIONS") == "true"
}
func (g *recoveryGate) retry(ctx context.Context, d routeDecision, fresh, revision string) bool {
	if !replayVerified(revision) || uuid.Validate(fresh) != nil || fresh == d.proof {
		return false
	}
	return updateOne(ctx, g.db, `UPDATE eval_parent_handoff SET phase='retrying',proof=$4,revision=$5 WHERE epoch=$1 AND handoff=$2 AND next_pid=$3 AND claims=1 AND issued=1 AND replays=0 AND phase='uncertain' AND proof='' AND receipt_run='' AND revision='' AND denied>0`, d.epoch, d.handoff, d.pid, fresh, revision)
}
func (g *recoveryGate) retryMissing(t *testing.T, ctx context.Context, cli client.Client, probe func() string, ns, id string) {
	g.waitState(t, "phase='issued' AND issued=1 AND replays=0 AND denied>0")
	g.checkpoint(t, "issued-before-send")
	old := g.decision
	g.replaceController(t)
	g.waitState(t, "phase='uncertain' AND denied>0 AND issued=1 AND replays=0")
	verifyAckNamespace(t, ctx, cli, ns, id)
	fresh := probe()
	require.NotEqual(t, old.proof, fresh)
	revision := os.Getenv("PARENT_REPLAY_PROOF")
	require.True(t, replayVerified(revision))
	require.False(t, g.resume(ctx, g.decision, fresh))
	require.False(t, g.retry(ctx, old, fresh, revision))
	require.False(t, g.retry(ctx, g.decision, fresh, ""))
	require.False(t, g.retry(ctx, g.decision, g.decision.proof, revision))
	// The slot started empty and has exactly one synthetic producer. Even a
	// closed current execution is ambiguous here and must go to reconciliation.
	require.True(t, vacantParentSlot(ctx, cli.WorkflowService(), ns, id, routeID))
	require.True(t, g.retry(ctx, g.decision, fresh, revision))
	require.False(t, g.retry(ctx, g.decision, fresh, revision))
	g.decision.proof = fresh
	t.Log("TRACE issued permit recovered once with durable request ID after absent processor and fresh canary")
}

// An independent duplicate probe after the Worker has stopped. Keep the
// precise payload from the recorded delivery and check the current execution.
func (g *recoveryGate) checkDuplicate(t *testing.T, ctx context.Context, cli client.Client, ns string, proc *common.WorkflowExecution, events []*history.HistoryEvent) {
	d, e := cli.DescribeWorkflowExecution(ctx, routeID, "")
	require.NoError(t, e)
	require.True(t, sameParentSlot(proc.RunId, d.WorkflowExecutionInfo.Execution.RunId))
	require.Equal(t, enums.WORKFLOW_EXECUTION_STATUS_COMPLETED, d.WorkflowExecutionInfo.Status)
	start := events[0].GetWorkflowExecutionStartedEventAttributes()
	x := events[1].GetWorkflowExecutionSignaledEventAttributes()
	require.Equal(t, g.decision.handoff, x.RequestId)
	api := cli.WorkflowService()
	out, e := api.SignalWithStartWorkflowExecution(ctx, &ws.SignalWithStartWorkflowExecutionRequest{Namespace: ns, WorkflowId: routeID, RequestId: x.RequestId, WorkflowType: start.WorkflowType, TaskQueue: start.TaskQueue, Input: start.Input, WorkflowTaskTimeout: start.WorkflowTaskTimeout, WorkflowIdReusePolicy: enums.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE, SignalName: x.SignalName, SignalInput: x.Input, Identity: "history-service"})
	require.NoError(t, e)
	require.True(t, out.Started)
	require.Equal(t, proc.RunId, out.RunId)
	current, e := fullLocalHistory(ctx, api, ns, &common.WorkflowExecution{WorkflowId: routeID})
	require.NoError(t, e)
	require.True(t, proto.Equal(&history.History{Events: events}, current))
	t.Log("TRACE completed processor duplicate returned original run with unchanged history")
}
