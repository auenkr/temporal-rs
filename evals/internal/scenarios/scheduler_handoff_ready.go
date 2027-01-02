package scenarios

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	historypb "go.temporal.io/api/history/v1"
	namespacepb "go.temporal.io/api/namespace/v1"
	"go.temporal.io/api/workflowservice/v1"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const handoffHeader = "eval-scheduler-handoff"

var errHandoffBlocked = errors.New("handoff blocked")

// SchedulerHandoffReady hands ambiguous starts from Go to Rust and back, but
// only after every one of them has been resolved. The Go baseline runs the
// same starts without any of these checks.
func SchedulerHandoffReady(original string) Scenario {
	return schedulerScenario(original, "scheduler_handoff_ready")
}

// One row per start that Rust had to reconcile. The evidence columns are the
// only ones written from outside of History.
const reconciliationTable = `CREATE TABLE eval_scheduler_reconciliation (
	namespace_id text NOT NULL, schedule_id text NOT NULL, schedule_run text NOT NULL, request_id text NOT NULL,
	source_shard integer NOT NULL, source_range bigint NOT NULL, source_version bigint NOT NULL,
	generation text NOT NULL, request_digest bytea NOT NULL, target_id text NOT NULL,
	reason text NOT NULL, state text NOT NULL CHECK (state IN ('unresolved','resolved')),
	evidence_run text, evidence bytea, rejected_run text, rejection text, target_run text,
	PRIMARY KEY (namespace_id, schedule_id, schedule_run, request_id),
	CHECK ((state='resolved') = (target_run IS NOT NULL)), CHECK (evidence IS NULL OR evidence_run IS NOT NULL));`

func exportTarget(ctx context.Context, env *Env, run *commonpb.WorkflowExecution) (*historypb.History, error) {
	history := &historypb.History{}
	req := &workflowservice.GetWorkflowExecutionHistoryRequest{Namespace: env.Namespace, Execution: run}
	for {
		page, err := env.Client.WorkflowService().GetWorkflowExecutionHistory(ctx, req)
		if err != nil {
			return nil, err
		}
		history.Events = append(history.Events, page.GetHistory().GetEvents()...)
		if req.NextPageToken = page.NextPageToken; len(req.NextPageToken) == 0 {
			return history, nil
		}
	}
}

// setRetention applies to runs closed from now on. History reads namespaces
// every two seconds.
func setRetention(ctx context.Context, env *Env, retention *durationpb.Duration) error {
	if _, err := env.Client.WorkflowService().UpdateNamespace(ctx, &workflowservice.UpdateNamespaceRequest{
		Namespace: env.Namespace, Config: &namespacepb.NamespaceConfig{WorkflowExecutionRetentionTtl: retention},
	}); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(6 * time.Second):
		return nil
	}
}

// askReady returns what the owner vouches for, or an empty string if it does
// not know the question.
func (t *closedTarget) askReady(ctx context.Context, c schedulerpb.SchedulerServiceClient) (string, error) {
	var header metadata.MD
	_, err := c.DescribeSchedule(metadata.AppendToOutgoingContext(ctx, handoffHeader, "1"), &schedulerpb.DescribeScheduleRequest{
		NamespaceId: t.ns, FrontendRequest: &workflowservice.DescribeScheduleRequest{Namespace: t.env.Namespace, ScheduleId: t.id},
	}, grpc.Header(&header))
	if status.Code(err) == codes.FailedPrecondition {
		return "", fmt.Errorf("%w: %s", errHandoffBlocked, status.Convert(err).Message())
	}
	if err != nil {
		return "", err
	}
	return strings.Join(header.Get(handoffHeader), ","), nil
}

func (t *closedTarget) wantBlocked(ctx context.Context, c schedulerpb.SchedulerServiceClient, want string) error {
	return eventually(ctx, 20*time.Second, func() error {
		ready, err := t.askReady(ctx, c)
		if !errors.Is(err, errHandoffBlocked) || !strings.HasSuffix(err.Error(), ": "+want) {
			return fmt.Errorf("%s: want handoff blocked by %s, got %q %v", t.kind, want, ready, err)
		}
		return nil
	})
}

// source reads the run, range and record version that a reply is bound to.
func (t *closedTarget) source(ctx context.Context) (string, error) {
	return executionRows(ctx, t.ns, t.id, "", `SELECT encode(c.run_id,'hex')::uuid,s.range_id,e.db_record_version
		FROM current_chasm_executions c JOIN shards s USING(shard_id)
		JOIN executions e ON e.shard_id=c.shard_id AND e.namespace_id=c.namespace_id AND e.workflow_id=c.business_id AND e.run_id=c.run_id
		WHERE c.namespace_id=uuid_send(:'ns'::uuid) AND c.business_id=:'wid';`)
}

// handOver stops Rust History only if it vouches for every schedule. Nothing
// may have changed once it has stopped, or the next owner must not start.
func handOver(ctx context.Context, env *Env, c schedulerpb.SchedulerServiceClient, targets []*closedTarget) error {
	ready := make([]string, len(targets))
	for i, t := range targets {
		var err error
		if ready[i], err = t.askReady(ctx, c); err != nil {
			return fmt.Errorf("%s: %w", t.kind, err)
		}
		if ready[i] == "" {
			return fmt.Errorf("%s: owner cannot answer", t.kind)
		}
	}
	if err := env.Cluster.StopService("history"); err != nil {
		return err
	}
	for i, t := range targets {
		now, err := t.source(ctx)
		if err != nil {
			return err
		}
		if now != ready[i] {
			return fmt.Errorf("%s: source changed from %q to %q during the handoff", t.kind, ready[i], now)
		}
		fmt.Printf("scheduler handoff ready target=%s source=%q run=%s\n", t.kind, now, t.start.RunId)
	}
	return nil
}

func (t *closedTarget) record(ctx context.Context) (string, error) {
	return executionRows(ctx, t.ns, t.id, t.start.RequestId, `SELECT state,reason,coalesce(target_run,'-'),coalesce(rejection,'-'),coalesce(rejected_run,'-'),evidence_run IS NOT NULL,evidence IS NOT NULL
		FROM eval_scheduler_reconciliation WHERE namespace_id=:'ns' AND schedule_id=:'wid' AND request_id=:'rid';`)
}

func (t *closedTarget) awaitRecord(ctx context.Context, want string) error {
	wait := max(0, time.Until(t.start.BackoffTime.AsTime())) + 60*time.Second
	return eventually(ctx, wait, func() error {
		got, err := t.record(ctx)
		if err != nil || got != want {
			return fmt.Errorf("%s: want record %q, got %q %v", t.kind, want, got, err)
		}
		return nil
	})
}

// submit names a run for an unresolved start. It cannot resolve it.
func (t *closedTarget) submit(ctx context.Context, run string, export *historypb.History) error {
	data := "NULL"
	if export != nil {
		raw, err := proto.Marshal(export)
		if err != nil {
			return err
		}
		data = "decode('" + hex.EncodeToString(raw) + "','hex')"
	}
	if _, err := uuid.Parse(run); err != nil {
		return err
	}
	out, err := executionRows(ctx, t.ns, t.id, t.start.RequestId, `WITH u AS (UPDATE eval_scheduler_reconciliation SET evidence_run='`+run+`',evidence=`+data+`
		WHERE namespace_id=:'ns' AND schedule_id=:'wid' AND request_id=:'rid' AND state='unresolved' RETURNING 1) SELECT count(*) FROM u;`)
	if err != nil || out != "1" {
		return fmt.Errorf("%s: submit evidence: %q %v", t.kind, out, err)
	}
	return nil
}

func checkHandoffReady(ctx context.Context, env *Env, original string, run func(string, func(schedulerpb.SchedulerServiceClient) error) error, request func(string) *schedulerpb.CreateFromMigrationStateRequest) error {
	ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	var targets, lost []*closedTarget
	for _, kind := range []string{"retention", "deletion", "reuse", "success", "retries"} {
		t := &closedTarget{env: env, kind: kind, keep: true}
		targets = append(targets, t)
		if kind != "success" && kind != "retries" {
			lost = append(lost, t)
		}
	}
	env.Cluster.LoseStartResponse = true
	err = run(cluster.Go, func(c schedulerpb.SchedulerServiceClient) error {
		for _, t := range targets {
			if t.kind == "retention" {
				if err := setRetention(ctx, env, durationpb.New(20*time.Second)); err != nil {
					return err
				}
			}
			if err := t.seed(ctx, c, request(t.kind)); err != nil {
				return fmt.Errorf("%s: %w", t.kind, err)
			}
			if t.kind == "retention" {
				if err := setRetention(ctx, env, ns.GetConfig().GetWorkflowExecutionRetentionTtl()); err != nil {
					return err
				}
			}
		}
		for _, t := range targets {
			if err := eventually(ctx, 90*time.Second, func() error { return t.check(ctx, startPending) }); err != nil {
				return fmt.Errorf("%s: %w", t.kind, err)
			}
		}
		return nil
	})
	env.Cluster.LoseStartResponse = false
	if err != nil {
		return fmt.Errorf("seed: %w", err)
	}
	beforeRetry := func() error {
		for _, t := range targets {
			if !time.Now().Before(t.start.BackoffTime.AsTime()) {
				return fmt.Errorf("%s: retry was due before the handover", t.kind)
			}
			if err := t.duplicate(ctx); err != nil {
				return fmt.Errorf("%s: %w", t.kind, err)
			}
		}
		return nil
	}
	if original == cluster.Go {
		return checkUncheckedHandoff(ctx, run, targets, beforeRetry)
	}

	if _, err := executionRows(ctx, targets[0].ns, "", "", reconciliationTable); err != nil {
		return err
	}
	env.Cluster.ReconcileSchedulerHandoff = true
	defer func() {
		env.Cluster.ReconcileSchedulerHandoff = false
		env.Cluster.DropSchedulerReply = false
	}()
	// blocked asks for every schedule, and proves that handOver refuses. A
	// reply covers one schedule and all unresolved records, so a schedule with
	// a recorded start is ready while another one still waits for its run.
	blocked := func(c schedulerpb.SchedulerServiceClient, unresolved int) error {
		for _, t := range targets {
			unrecorded := 0
			if t.state == startPending {
				unrecorded = 1
			}
			if unrecorded+unresolved == 0 {
				if ready, err := t.askReady(ctx, c); err != nil || ready == "" {
					return fmt.Errorf("%s: recorded start is not ready: %q %v", t.kind, ready, err)
				}
				continue
			}
			if err := t.wantBlocked(ctx, c, fmt.Sprintf("unrecorded=%d unresolved=%d mismatched=0", unrecorded, unresolved)); err != nil {
				return err
			}
		}
		if err := handOver(ctx, env, c, targets); !errors.Is(err, errHandoffBlocked) {
			return fmt.Errorf("handoff with unresolved starts: %v", err)
		}
		if env.Cluster.PIDs()["history"] == 0 {
			return fmt.Errorf("blocked handoff stopped History")
		}
		return nil
	}
	reasons := map[string]string{"retention": "missing", "deletion": "missing", "reuse": "unmatched"}
	report := func(phase string) {
		for _, t := range targets {
			fmt.Printf("scheduler handoff phase=%s target=%s state=%s created=%s recorded=%s\n", phase, t.kind, t.state, t.first, t.start.RunId)
		}
	}

	if err := run(cluster.Rust, func(c schedulerpb.SchedulerServiceClient) error {
		if err := beforeRetry(); err != nil {
			return err
		}
		if err := blocked(c, 0); err != nil {
			return fmt.Errorf("before the retry: %w", err)
		}
		for _, t := range targets {
			reason, lost := reasons[t.kind]
			want, state := "resolved proven "+t.first+" - - f f", startRecorded
			if lost {
				want, state = "unresolved "+reason+" - - - f f", startPending
			}
			if err := t.awaitRecord(ctx, want); err != nil {
				return err
			}
			if err := eventually(ctx, 20*time.Second, func() error { return t.check(ctx, state) }); err != nil {
				return fmt.Errorf("%s: %w", t.kind, err)
			}
			if err := t.duplicate(ctx); err != nil {
				return fmt.Errorf("%s: %w", t.kind, err)
			}
		}
		report("unresolved")
		return blocked(c, len(lost))
	}); err != nil {
		return fmt.Errorf("unresolved: %w", err)
	}

	// Evidence is submitted between two owners, and read by the next one.
	wrong := map[string]string{"retention": "disagrees", "deletion": "unmatched", "reuse": "running"}
	rejected := map[string]string{}
	if err := env.Cluster.StopService("history"); err != nil {
		return err
	}
	for _, t := range lost {
		named, export := t.first, t.export
		switch t.kind {
		case "retention":
			export = proto.Clone(t.export).(*historypb.History)
			last := export.Events[len(export.Events)-1]
			last.EventTime = timestamppb.New(last.EventTime.AsTime().Add(time.Second))
		case "deletion":
			named = uuid.NewString()
		case "reuse":
			named, export = t.reused, nil
		}
		rejected[t.kind] = named
		if err := t.submit(ctx, named, export); err != nil {
			return err
		}
	}
	if err := run(cluster.Rust, func(c schedulerpb.SchedulerServiceClient) error {
		for _, t := range lost {
			if err := t.awaitRecord(ctx, strings.Join([]string{"unresolved", reasons[t.kind], "-", wrong[t.kind], rejected[t.kind], "f f"}, " ")); err != nil {
				return err
			}
			if err := t.check(ctx, startPending); err != nil {
				return fmt.Errorf("%s: %w", t.kind, err)
			}
		}
		report("rejected")
		return blocked(c, len(lost))
	}); err != nil {
		return fmt.Errorf("rejected: %w", err)
	}

	if err := env.Cluster.StopService("history"); err != nil {
		return err
	}
	resolved := map[string]string{}
	for _, t := range lost {
		// The reused workflow ID still has the original run.
		export, kept := t.export, "t"
		if t.kind == "reuse" {
			export, kept = nil, "f"
		}
		if err := t.submit(ctx, t.first, export); err != nil {
			return err
		}
		resolved[t.kind] = strings.Join([]string{"resolved", reasons[t.kind], t.first, wrong[t.kind], rejected[t.kind], "t", kept}, " ")
	}
	// Lose the process between the resolution and the recorded run.
	env.Cluster.DropSchedulerReply = true
	err = run(cluster.Rust, func(c schedulerpb.SchedulerServiceClient) error {
		for _, t := range lost {
			if err := t.awaitRecord(ctx, resolved[t.kind]); err != nil {
				return err
			}
			if err := t.duplicate(ctx); err != nil {
				return fmt.Errorf("%s: %w", t.kind, err)
			}
		}
		report("resolved")
		for _, t := range lost {
			if err := t.wantBlocked(ctx, c, "unrecorded=1 unresolved=0 mismatched=0"); err != nil {
				return err
			}
		}
		return blocked(c, 0)
	})
	env.Cluster.DropSchedulerReply = false
	if err != nil {
		return fmt.Errorf("resolved: %w", err)
	}

	if err := run(cluster.Rust, func(c schedulerpb.SchedulerServiceClient) error {
		for _, t := range lost {
			if err := eventually(ctx, time.Minute, func() error { return t.check(ctx, startRecorded) }); err != nil {
				return fmt.Errorf("%s: %w", t.kind, err)
			}
			if err := t.awaitRecord(ctx, resolved[t.kind]); err != nil {
				return err
			}
		}
		for _, t := range targets {
			if err := t.duplicate(ctx); err != nil {
				return fmt.Errorf("%s: %w", t.kind, err)
			}
		}
		report("recorded")
		return handOver(ctx, env, c, targets)
	}); err != nil {
		return fmt.Errorf("recorded: %w", err)
	}

	if err := run(cluster.Go, func(c schedulerpb.SchedulerServiceClient) error {
		for round := range 2 {
			if round == 1 {
				// Every retry is overdue. Give Go time to repeat one.
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(15 * time.Second):
				}
			}
			for _, t := range targets {
				if err := t.duplicate(ctx); err != nil {
					return fmt.Errorf("%s: %w", t.kind, err)
				}
				if t.start.RunId != t.first {
					return fmt.Errorf("%s: recorded %s, created %s", t.kind, t.start.RunId, t.first)
				}
				if err := t.describe(ctx, c); err != nil {
					return fmt.Errorf("%s: %w", t.kind, err)
				}
			}
		}
		report("returned")
		return nil
	}); err != nil {
		return fmt.Errorf("return to Go: %w", err)
	}
	return nil
}

// checkUncheckedHandoff is the pinned Go control. Go takes over the same
// starts, ignores the question, and repeats each of them.
func checkUncheckedHandoff(ctx context.Context, run func(string, func(schedulerpb.SchedulerServiceClient) error) error, targets []*closedTarget, beforeRetry func() error) error {
	// Repeated runs share a task queue and retries have jitter. Settle them in
	// the order in which Go creates them.
	slices.SortFunc(targets, func(a, b *closedTarget) int {
		return a.start.BackoffTime.AsTime().Compare(b.start.BackoffTime.AsTime())
	})
	for phase := range 2 {
		if err := run(cluster.Go, func(c schedulerpb.SchedulerServiceClient) error {
			if phase == 0 {
				if err := beforeRetry(); err != nil {
					return err
				}
			}
			for _, t := range targets {
				ready, err := t.askReady(ctx, c)
				if err != nil || ready != "" {
					return fmt.Errorf("%s: Go answered the handoff check: %q %v", t.kind, ready, err)
				}
			}
			for _, t := range targets {
				if phase == 0 {
					if err := t.settle(ctx, cluster.Go); err != nil {
						return fmt.Errorf("%s: %w", t.kind, err)
					}
				}
				if err := t.duplicate(ctx); err != nil {
					return fmt.Errorf("%s: %w", t.kind, err)
				}
				if err := t.describe(ctx, c); err != nil {
					return fmt.Errorf("%s: %w", t.kind, err)
				}
				fmt.Printf("scheduler handoff control phase=%d target=%s state=%s created=%s recorded=%s\n", phase, t.kind, t.state, t.first, t.start.RunId)
			}
			return nil
		}); err != nil {
			return fmt.Errorf("unchecked %d: %w", phase, err)
		}
	}
	return nil
}
