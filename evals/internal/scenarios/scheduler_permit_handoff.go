package scenarios

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"google.golang.org/protobuf/proto"
)

// SchedulerPermitHandoff hands schedules from Rust back to Go, but only once
// every start has a known outcome. Owners never overlap. The Go baseline runs
// the same phases without any of these checks.
func SchedulerPermitHandoff(original string) Scenario {
	return schedulerScenario(original, "scheduler_permit_handoff")
}

var permitHandoffCases = []struct {
	kind, want string
}{
	{"plain", startRecorded},
	// Another workflow has the ID before the first call.
	{"occupied", startDropped},
	// Sent by Rust, and the response was lost.
	{"lost", startRecorded},
	// Made sendable and sent by Go, and the response was lost.
	{"goready", startRecorded},
	// Made sendable by Rust, which is then replaced before it can send it.
	{"restart", startRecorded},
	// The process stopped after it used the permit and before the call.
	{"issued", startRecorded},
	// Stopped in the same way. Go then deletes the schedule, and creates it
	// again with a waiting start that has the same request ID.
	{"issued-reuse", startRecorded},
}

// gate lets the start be asked about like those of scheduler_handoff_ready.
func (t *missingTarget) gate() *closedTarget {
	start := t.start
	if t.recorded != nil {
		start = t.recorded
	}
	return &closedTarget{env: t.env, kind: t.kind, ns: t.ns, id: t.id, start: start}
}

// permit reads the permit of the current schedule run.
func (t *missingTarget) permit(ctx context.Context) (string, error) {
	return executionRows(ctx, t.ns, t.id, t.start.RequestId, `SELECT p.state,coalesce(p.target_run,'-')
		FROM eval_scheduler_permit p JOIN current_chasm_executions c ON c.business_id=p.schedule_id
		AND c.namespace_id=uuid_send(p.namespace_id::uuid) AND c.run_id=uuid_send(p.schedule_run::uuid)
		WHERE p.namespace_id=:'ns' AND p.schedule_id=:'wid' AND p.request_id=:'rid';`)
}

// send is an operator who sends a pending start in place of the scheduler. This
// build of Rust History does not check the request, so an altered one creates a
// run as well.
func (t *missingTarget) send(ctx context.Context, altered bool) error {
	root, _, last, err := t.rows(ctx)
	if err != nil {
		return err
	}
	source, err := t.gate().source(ctx)
	if err != nil {
		return err
	}
	scheduleRun, _, _ := strings.Cut(source, " ")
	archetype, err := executionRows(ctx, t.ns, t.id, "", `SELECT archetype_id FROM current_chasm_executions WHERE namespace_id=uuid_send(:'ns'::uuid) AND business_id=:'wid';`)
	if err != nil {
		return err
	}
	reference := &persistencespb.ChasmComponentRef{NamespaceId: t.ns, BusinessId: t.id, RunId: scheduleRun}
	if _, err := fmt.Sscan(archetype, &reference.ArchetypeId); err != nil {
		return err
	}
	raw, err := proto.Marshal(reference)
	if err != nil {
		return err
	}
	callback, err := chasm.GenerateNexusCallback(raw, t.start.RequestId, true)
	if err != nil {
		return err
	}
	action := root.Schedule.Action.GetStartWorkflow()
	at := chasm.SearchAttributeTemporalScheduledStartTime.Value(t.start.NominalTime.AsTime())
	by := chasm.SearchAttributeTemporalScheduledByID.Value(t.id)
	attributes := map[string]*commonpb.Payload{at.Field: at.Value.MustEncode(), by.Field: by.Value.MustEncode()}
	req := &workflowservice.StartWorkflowExecutionRequest{
		Namespace:                root.Namespace,
		WorkflowId:               t.start.WorkflowId,
		RequestId:                t.start.RequestId,
		Identity:                 "temporal-scheduler-" + root.Namespace + "-" + t.id,
		WorkflowIdReusePolicy:    enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
		WorkflowType:             action.WorkflowType,
		TaskQueue:                action.TaskQueue,
		Input:                    action.Input,
		WorkflowExecutionTimeout: action.WorkflowExecutionTimeout,
		WorkflowRunTimeout:       action.WorkflowRunTimeout,
		WorkflowTaskTimeout:      action.WorkflowTaskTimeout,
		RetryPolicy:              action.RetryPolicy,
		Header:                   action.Header,
		Memo:                     action.Memo,
		UserMetadata:             action.UserMetadata,
		Priority:                 action.Priority,
		SearchAttributes:         &commonpb.SearchAttributes{IndexedFields: attributes},
		CompletionCallbacks:      []*commonpb.Callback{callback},
		LastCompletionResult:     &commonpb.Payloads{Payloads: []*commonpb.Payload{last.Success}},
	}
	if altered {
		if req.Input, err = converter.GetDefaultDataConverter().ToPayloads("altered"); err != nil {
			return err
		}
	}
	reply, err := t.env.Client.WorkflowService().StartWorkflowExecution(ctx, req)
	if err != nil {
		return fmt.Errorf("%s: send the start: %w", t.kind, err)
	}
	t.first, t.exists = reply.RunId, true
	fmt.Printf("scheduler permit handoff operator target=%s altered=%t run=%s\n", t.kind, altered, t.first)
	return nil
}

// refuseHandOver checks the reply for this schedule, and that handOver refuses.
func (t *missingTarget) refuseHandOver(ctx context.Context, c schedulerpb.SchedulerServiceClient, want string) error {
	gate := t.gate()
	if err := gate.wantBlocked(ctx, c, want); err != nil {
		return err
	}
	// A record that is being written has no answer for a moment.
	if err := eventually(ctx, 20*time.Second, func() error {
		if err := handOver(ctx, t.env, c, []*closedTarget{gate}); !errors.Is(err, errHandoffBlocked) {
			return fmt.Errorf("%s: handoff with an open start: %v", t.kind, err)
		}
		return nil
	}); err != nil {
		return err
	}
	if t.env.Cluster.PIDs()["history"] == 0 {
		return fmt.Errorf("%s: blocked handoff stopped History", t.kind)
	}
	return nil
}

func checkPermitHandoff(ctx context.Context, env *Env, original string, run func(string, func(schedulerpb.SchedulerServiceClient) error) error, migrate func(string) *schedulerpb.CreateFromMigrationStateRequest) error {
	desc, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	var all []*missingTarget
	targets := map[string]*missingTarget{}
	for _, c := range permitHandoffCases {
		t := &missingTarget{env: env, kind: c.kind, rust: c.want, golang: c.want}
		all = append(all, t)
		targets[c.kind] = t
	}
	cl, rust := env.Cluster, original == cluster.Rust
	defer func() {
		cl.SchedulerPermit, cl.ReconcileSchedulerHandoff = false, false
		cl.BlockSchedulerDispatch, cl.DropSchedulerReply = false, false
	}()
	if rust {
		if _, err := executionRows(ctx, desc.GetNamespaceInfo().GetId(), "", "", permitTable+reconciliationTable); err != nil {
			return err
		}
		cl.SchedulerPermit, cl.ReconcileSchedulerHandoff = true, true
	}
	phase := ownerPhases(ctx, env, "permit handoff", run)

	// blocked checks the reply for one schedule, and that handOver refuses.
	blocked := func(c schedulerpb.SchedulerServiceClient, kind string, unrecorded, unresolved, permits int) error {
		if !rust {
			if ready, err := targets[kind].gate().askReady(ctx, c); err != nil || ready != "" {
				return fmt.Errorf("%s: Go answered the handoff check: %q %v", kind, ready, err)
			}
			return nil
		}
		want := fmt.Sprintf("unrecorded=%d unresolved=%d mismatched=0 permits=%d", unrecorded, unresolved, permits)
		if err := targets[kind].refuseHandOver(ctx, c, want); err != nil {
			return err
		}
		fmt.Printf("scheduler permit handoff blocked target=%s %s\n", kind, want)
		return nil
	}
	// unresolved waits until Rust has recorded why it cannot prove the target.
	unresolved := func(kind, reason string) error {
		if !rust {
			return nil
		}
		return targets[kind].gate().awaitRecord(ctx, "unresolved "+reason+" - - - f f")
	}
	verify := func(owner string, kinds ...string) error {
		for _, kind := range kinds {
			t := targets[kind]
			if err := t.settle(ctx, owner, t.want(owner)); err != nil {
				return err
			}
			if t.recorded != nil && t.first == "" {
				t.first = t.recorded.RunId
			}
			fmt.Printf("scheduler permit handoff target=%s owner=%s state=%s created=%q recorded=%q\n", kind, owner, t.state, t.first, t.recorded.GetRunId())
		}
		return nil
	}

	if err := phase("seed", cluster.Go, nil, func(c schedulerpb.SchedulerServiceClient) error {
		for _, t := range all {
			if err := t.seed(ctx, c, migrate); err != nil {
				return fmt.Errorf("%s: %w", t.kind, err)
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if err := phase("first", original, &cl.BlockSchedulerDispatch, func(c schedulerpb.SchedulerServiceClient) error {
		// Nothing was sent yet, but Go would not know that a start waits.
		if err := blocked(c, "plain", 1, 0, 0); err != nil {
			return err
		}
		if err := targets["issued-reuse"].readyBlocked(ctx); err != nil {
			return err
		}
		if err := unresolved("issued-reuse", "missing"); err != nil {
			return err
		}
		return blocked(c, "issued-reuse", 1, 1, 1)
	}); err != nil {
		return err
	}
	// Go takes over without asking, and has settled the first schedule itself.
	old := targets["issued-reuse"]
	oldRun := ""
	if err := phase("reuse", cluster.Go, nil, func(c schedulerpb.SchedulerServiceClient) error {
		if err := verify(cluster.Go, "issued-reuse"); err != nil {
			return err
		}
		source, err := old.gate().source(ctx)
		if err != nil {
			return err
		}
		oldRun, _, _ = strings.Cut(source, " ")
		if _, err := c.DeleteSchedule(ctx, &schedulerpb.DeleteScheduleRequest{NamespaceId: old.ns, FrontendRequest: &workflowservice.DeleteScheduleRequest{
			Namespace: env.Namespace, ScheduleId: old.id, Identity: "permit-handoff",
		}}); err != nil {
			return fmt.Errorf("delete schedule: %w", err)
		}
		t := &missingTarget{env: env, kind: old.kind, rust: old.rust, golang: old.golang, id: old.id, reused: old.start.RequestId, earlier: 2}
		if err := t.seed(ctx, c, migrate); err != nil {
			return fmt.Errorf("create the schedule again: %w", err)
		}
		source, err = t.gate().source(ctx)
		if err != nil {
			return err
		}
		if next, _, _ := strings.Cut(source, " "); uuid.Validate(oldRun) != nil || next == oldRun || t.start.WorkflowId == old.start.WorkflowId {
			return fmt.Errorf("schedule %s was not replaced: %s", oldRun, source)
		}
		targets[t.kind] = t
		return nil
	}); err != nil {
		return err
	}
	if err := phase("go", cluster.Go, &cl.DropSchedulerReply, func(schedulerpb.SchedulerServiceClient) error {
		if err := targets["goready"].ready(ctx); err != nil {
			return err
		}
		return targets["goready"].dropped(ctx)
	}); err != nil {
		return err
	}
	if err := phase("lose", original, &cl.DropSchedulerReply, func(c schedulerpb.SchedulerServiceClient) error {
		if err := targets["lost"].ready(ctx); err != nil {
			return err
		}
		if err := targets["lost"].dropped(ctx); err != nil {
			return err
		}
		if err := targets["goready"].dropped(ctx); err != nil {
			return err
		}
		// The deleted schedule still has an open permit and an open record.
		if err := blocked(c, "goready", 1, 0, 1); err != nil {
			return err
		}
		return blocked(c, "lost", 1, 0, 1)
	}); err != nil {
		return err
	}
	if err := phase("use", original, &cl.BlockSchedulerDispatch, func(c schedulerpb.SchedulerServiceClient) error {
		for _, kind := range []string{"restart", "issued"} {
			if err := targets[kind].readyBlocked(ctx); err != nil {
				return err
			}
		}
		if err := unresolved("issued", "missing"); err != nil {
			return err
		}
		if err := blocked(c, "restart", 1, 1, 3); err != nil {
			return err
		}
		return blocked(c, "issued", 1, 1, 3)
	}); err != nil {
		return err
	}
	// Two more owners follow as fast as they can. The range shows that each of
	// them has owned the shard.
	owned := func() (int64, error) {
		source, err := targets["restart"].gate().source(ctx)
		if err != nil {
			return 0, err
		}
		var id string
		var shardRange, version int64
		_, err = fmt.Sscan(source, &id, &shardRange, &version)
		return shardRange, err
	}
	cl.BlockSchedulerDispatch = true
	for n := range 2 {
		before, err := owned()
		if err != nil {
			return err
		}
		if err := run(original, func(schedulerpb.SchedulerServiceClient) error {
			return eventually(ctx, 30*time.Second, func() error {
				now, err := owned()
				if err != nil || now <= before {
					return fmt.Errorf("waiting for a range after %d: %d %v", before, now, err)
				}
				return targets["restart"].check(ctx, startPending)
			})
		}); err != nil {
			return fmt.Errorf("rapid restart %d: %w", n, err)
		}
	}
	cl.BlockSchedulerDispatch = false

	settled := []string{"plain", "occupied", "lost", "goready", "issued-reuse"}
	if err := phase("unresolved", original, nil, func(c schedulerpb.SchedulerServiceClient) error {
		if err := targets["occupied"].occupy(ctx); err != nil {
			return err
		}
		for _, kind := range []string{"plain", "occupied", "issued-reuse"} {
			if err := targets[kind].ready(ctx); err != nil {
				return err
			}
		}
		if err := verify(original, settled...); err != nil {
			return err
		}
		if !rust {
			return verify(original, "restart", "issued")
		}
		for _, kind := range []string{"restart", "issued"} {
			if err := unresolved(kind, "missing"); err != nil {
				return err
			}
			if err := targets[kind].check(ctx, startPending); err != nil {
				return err
			}
			if err := blocked(c, kind, 1, 2, 2); err != nil {
				return err
			}
		}
		if !cl.SchedulerPermitRefused(targets["restart"].start.RequestId, "gap") {
			return fmt.Errorf("restart: permit was not refused")
		}
		for _, kind := range settled {
			if err := blocked(c, kind, 0, 2, 2); err != nil {
				return err
			}
		}
		// A run with the right IDs but another input resolves nothing.
		t := targets["restart"]
		if err := t.send(ctx, true); err != nil {
			return err
		}
		if err := unresolved(t.kind, "unmatched"); err != nil {
			return err
		}
		if err := t.check(ctx, startPending); err != nil {
			return err
		}
		if err := blocked(c, t.kind, 1, 2, 2); err != nil {
			return err
		}
		if err := t.forceDelete(ctx); err != nil {
			return err
		}
		if err := unresolved(t.kind, "missing"); err != nil {
			return err
		}
		for _, kind := range []string{"restart", "issued"} {
			if err := targets[kind].send(ctx, false); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	everything := append(settled, "restart", "issued")
	if err := phase("resolve", original, nil, func(c schedulerpb.SchedulerServiceClient) error {
		if err := verify(original, everything...); err != nil {
			return err
		}
		if !rust {
			return blocked(c, "restart", 0, 0, 0)
		}
		var gates []*closedTarget
		for _, kind := range everything {
			t := targets[kind]
			want := "settled " + t.recorded.GetRunId()
			switch kind {
			case "occupied":
				want = "settled -"
			case "goready":
				want = ""
			}
			if got, err := t.permit(ctx); err != nil || got != want {
				return fmt.Errorf("%s: want permit %q, got %q %v", kind, want, got, err)
			}
			gates = append(gates, t.gate())
		}
		// Nobody has settled the deleted schedule, and nobody has to.
		left, err := executionRows(ctx, old.ns, old.id, oldRun, `SELECT p.state,r.state FROM eval_scheduler_permit p
			JOIN eval_scheduler_reconciliation r USING(namespace_id,schedule_id,schedule_run,request_id)
			WHERE p.namespace_id=:'ns' AND p.schedule_id=:'wid' AND p.schedule_run=:'rid';`)
		if err != nil || left != "issued unresolved" {
			return fmt.Errorf("deleted schedule has %q %v", left, err)
		}
		return handOver(ctx, env, c, gates)
	}); err != nil {
		return err
	}
	return phase("return", cluster.Go, nil, func(schedulerpb.SchedulerServiceClient) error {
		if err := verify(cluster.Go, everything...); err != nil {
			return err
		}
		// Give Go time to send a start again.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(15 * time.Second):
		}
		return verify(cluster.Go, everything...)
	})
}
