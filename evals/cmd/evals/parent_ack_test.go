package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	pcp "go.temporal.io/server/service/worker/parentclosepolicy"
	"google.golang.org/protobuf/proto"
)

func updateOne(ctx context.Context, db *sql.DB, query string, args ...any) bool {
	tag, e := db.ExecContext(ctx, query, args...)
	if e != nil {
		return false
	}
	n, e := tag.RowsAffected()
	return e == nil && n == 1
}
func (g *recoveryGate) checkpoint(t *testing.T, label string) {
	var row string
	require.NoError(t, g.db.QueryRow(`SELECT row_to_json(h)::text FROM eval_parent_handoff h`).Scan(&row))
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), label+".json"), []byte(row), 0600))
}
func (g *recoveryGate) waitState(t *testing.T, condition string) {
	t.Helper()
	require.Eventually(t, func() bool {
		var ok bool
		return g.db.QueryRow(`SELECT `+condition+` FROM eval_parent_handoff WHERE epoch=$1 AND handoff=$2`, g.decision.epoch, g.decision.handoff).Scan(&ok) == nil && ok
	}, 50*time.Second, 50*time.Millisecond, condition)
}
func (g *recoveryGate) replaceController(t *testing.T) {
	require.NoError(t, g.cmd.Process.Kill())
	require.Error(t, g.cmd.Wait())
	t.Logf("controller reaped pid=%d", g.cmd.Process.Pid)
	g.cmd = nil
	g.launch(t, g.decision.epoch+1)
}
func verifyAckNamespace(t *testing.T, ctx context.Context, cli client.Client, ns, id string) {
	d, e := cli.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: ns})
	require.NoError(t, e)
	require.False(t, d.IsGlobalNamespace)
	require.Equal(t, id, d.NamespaceInfo.Id)
}

// Neither NotFound nor a new controller by itself grants permission. The
// previous epoch must have durably recorded that no permit could have left.
func (g *recoveryGate) resume(ctx context.Context, d routeDecision, proof string) bool {
	return updateOne(ctx, g.db, `UPDATE eval_parent_handoff SET phase='resuming',proof=$4 WHERE epoch=$1 AND handoff=$2 AND next_pid=$3 AND claims=1 AND issued=0 AND phase='uncertain' AND proof='' AND receipt_run='' AND $4<>''`, d.epoch, d.handoff, d.pid, proof)
}
func (g *recoveryGate) beforeSend(t *testing.T, ctx context.Context, cli client.Client, probe func() string, ns, id string) {
	g.waitState(t, "phase='claimed' AND claims=1 AND issued=0")
	g.checkpoint(t, "claimed-before-send")
	old := g.decision
	g.replaceController(t)
	g.blocked(t, ctx, cli, "claim recovered without send permission")
	fresh := probe()
	require.NotEqual(t, old.proof, fresh)
	verifyAckNamespace(t, ctx, cli, ns, id)
	require.False(t, g.resume(ctx, old, fresh))
	require.True(t, g.resume(ctx, g.decision, fresh))
	g.decision.proof = fresh
	require.False(t, g.resume(ctx, g.decision, fresh))
	t.Log("TRACE resumed one unissued claim after fresh canary")
}

// Only an exact signal in the intact processor history is a receipt.
func (g *parentGate) receipt(run string, events []*history.HistoryEvent) int64 {
	if len(events) < 2 || uuid.Validate(run) != nil {
		return 0
	}
	start := events[0].GetWorkflowExecutionStartedEventAttributes()
	if start.GetWorkflowType().GetName() != "temporal-sys-parent-close-policy-workflow" || start.GetTaskQueue().GetName() != "temporal-sys-processor-parent-close-policy" || start.GetOriginalExecutionRunId() != run {
		return 0
	}
	var found int64
	for i, e := range events {
		if e.GetEventId() != int64(i+1) {
			return 0
		}
		x := e.GetWorkflowExecutionSignaledEventAttributes()
		if x == nil {
			continue
		}
		var batch pcp.Request
		if found != 0 || g.requestID == "" || x.RequestId != g.requestID || x.SignalName != "ParentClosePolicyProcessorChannelName" || len(x.GetInput().GetPayloads()) != 1 || converter.GetDefaultDataConverter().FromPayloads(x.Input, &batch) != nil || !g.matches(batch) {
			return 0
		}
		found = e.EventId
	}
	return found
}
func (g *recoveryGate) receiptEvent(t *testing.T) int64 {
	var event int64
	require.NoError(t, g.db.QueryRow(`SELECT receipt_event FROM eval_parent_handoff`).Scan(&event))
	return event
}
func (g *recoveryGate) afterCommit(t *testing.T, ctx context.Context, cli client.Client, proc *common.WorkflowExecution, ns, id string) {
	g.waitState(t, "phase='issued' AND issued=1 AND claims=1 AND replays=1")
	g.checkpoint(t, "issued-without-ack")
	g.replaceController(t)
	// A new denied gate request proves History retried this transfer.
	g.waitState(t, "phase='uncertain' AND denied>0 AND issued=1 AND receipt_run='' AND acknowledgements=0")
	require.False(t, g.resume(ctx, g.decision, uuid.NewString()))
	verifyAckNamespace(t, ctx, cli, ns, id)
	var expected parentGate
	var raw []byte
	require.NoError(t, g.db.QueryRow(`SELECT parent_id,run_id,expected FROM eval_parent_handoff WHERE handoff=$1 AND epoch=5 AND replays=1`, g.decision.handoff).Scan(&expected.parent, &expected.run, &raw))
	expected.requestID = g.decision.handoff
	require.NoError(t, json.Unmarshal(raw, &expected.expected))
	require.Equal(t, routeID, proc.WorkflowId)
	for _, child := range expected.expected {
		require.Equal(t, ns, child.Namespace)
		require.Equal(t, id, child.NamespaceID)
	}
	it := cli.GetWorkflowHistory(ctx, routeID, proc.RunId, false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	h := &history.History{}
	for it.HasNext() {
		e, err := it.Next()
		require.NoError(t, err)
		h.Events = append(h.Events, e)
	}
	data, e := proto.Marshal(h)
	require.NoError(t, e)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), "receipt.pb"), data, 0600))
	require.GreaterOrEqual(t, len(h.Events), 2)
	require.Zero(t, expected.receipt(proc.RunId, nil))
	require.Zero(t, expected.receipt(uuid.NewString(), h.Events))
	wrong := expected
	wrong.requestID = uuid.NewString()
	require.Zero(t, wrong.receipt(proc.RunId, h.Events))
	wrong = expected
	wrong.run = uuid.NewString()
	require.Zero(t, wrong.receipt(proc.RunId, h.Events))
	duplicate := proto.Clone(h.Events[1]).(*history.HistoryEvent)
	duplicate.EventId = int64(len(h.Events) + 1)
	require.Zero(t, expected.receipt(proc.RunId, append(h.Events, duplicate)))
	g.checkpoint(t, "uncertain-no-reissue")
	t.Log("TRACE issued claim held on missing wrong-run mismatched-parent and duplicate evidence")
	event := expected.receipt(proc.RunId, h.Events)
	require.EqualValues(t, 2, event)
	current, err := cli.DescribeWorkflowExecution(ctx, routeID, "")
	require.NoError(t, err)
	require.True(t, sameParentSlot(proc.RunId, current.GetWorkflowExecutionInfo().GetExecution().GetRunId()))
	require.False(t, g.retry(ctx, g.decision, uuid.NewString(), os.Getenv("PARENT_REPLAY_PROOF")))
	g.change(t, `UPDATE eval_parent_handoff SET phase='receipted',receipt_run=$1,receipt_event=$2 WHERE epoch=$3 AND handoff=$4 AND phase='uncertain' AND claims=1 AND issued=1 AND receipt_run=''`, proc.RunId, event, g.decision.epoch, g.decision.handoff)
	g.waitState(t, "phase='receipted' AND acknowledgements>0 AND issued=1 AND claims=1")
	t.Log("TRACE exact committed signal acknowledged without resending")
}
