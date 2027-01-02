package scenarios

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"go.temporal.io/api/workflowservice/v1"
	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
)

// SchedulerPermitRecovery loses the schedule commit that belongs to a permit,
// and replaces the owner afterwards. Go has no permits and commits once, so its
// baseline runs the same starts and owners without the failed commits.
func SchedulerPermitRecovery(original string) Scenario {
	return schedulerScenario(original, "scheduler_permit_recovery")
}

// The second word of each kind selects the commit that Rust loses:
//
//	ready    the one that makes the start sendable
//	readied  the same, but it is stored and only its answer is lost
//	record   the one that records the created run
//	drop     the one that drops a start whose ID is taken
//
// The occupied case keeps the conflicting workflow open across replacement.
var permitRecoveryCases = []struct {
	kind, rust, golang string
}{
	{"commit-readied", startRecorded, startRecorded},
	{"commit-record", startRecorded, startRecorded},
	{"commit-drop", startRecorded, startDropped},
	{"commit-drop-occupied", startDropped, startDropped},
	{"commit-ready", startRecorded, startRecorded},
	{"commit-record-go", startRecorded, startRecorded},
	// The other workflow closes after the failed drop, so Go can send it.
	{"commit-drop-go", startRecorded, startDropped},
	{"commit-ready-gone", startDropped, startDropped},
	{"commit-ready-go", startRecorded, startRecorded},
	{"commit-drop-lost", startRecorded, startRecorded},
	{"commit-ready-lost", startRecorded, startRecorded},
}

func (t *missingTarget) point() string {
	return strings.Split(t.kind, "-")[1]
}

// loseCommit makes the start sendable and waits until Rust has written the
// permit, but not the schedule.
func (t *missingTarget) loseCommit(ctx context.Context) error {
	if t.point() == "drop" || t.kind == "commit-ready-gone" {
		if err := t.occupy(ctx); err != nil {
			return err
		}
	}
	if err := t.ready(ctx); err != nil {
		return err
	}
	return eventually(ctx, 60*time.Second, func() error {
		if !t.env.Cluster.SchedulerCommitFailed(t.point(), t.id) {
			return fmt.Errorf("%s: waiting for a failed commit", t.kind)
		}
		want := "settled -"
		switch t.point() {
		case "readied":
			return nil
		case "ready":
			want = "fresh -"
			if err := t.unready(ctx); err != nil {
				return err
			}
		case "record":
			run, err := t.current(ctx)
			if err != nil {
				return err
			}
			t.first, t.exists, want = run, true, "settled "+run
		}
		if got, err := t.permit(ctx); err != nil || got != want {
			return fmt.Errorf("%s: want permit %q, got %q %v", t.kind, want, got, err)
		}
		if t.point() == "ready" {
			return nil
		}
		return t.check(ctx, startPending)
	})
}

// unready checks that the schedule still waits for its leader.
func (t *missingTarget) unready(ctx context.Context) error {
	leader, start, actions, err := t.load(ctx)
	if err != nil || leader.GetCompleted() != nil || start.GetAttempt() != -1 || start.RunId != "" || actions != 1 {
		return fmt.Errorf("%s: want a waiting start, got %v %v %d %v", t.kind, leader, start, actions, err)
	}
	targets := 1
	if t.foreign != "" {
		targets++
	}
	return schedulerTargetCount(ctx, t.ns, t.id, targets)
}

// release closes the other workflow, so that its ID can be used again.
func (t *missingTarget) release(ctx context.Context) error {
	return t.finish(ctx, "foreign-"+t.id, t.start.WorkflowId, t.foreign)
}

// reusable lets check expect a run of the start next to the closed one.
func (t *missingTarget) reusable() {
	t.foreign = ""
	t.earlier++
}

func checkPermitRecovery(ctx context.Context, env *Env, original string, run func(string, func(schedulerpb.SchedulerServiceClient) error) error, migrate func(string) *schedulerpb.CreateFromMigrationStateRequest) error {
	desc, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	cl, rust := env.Cluster, original == cluster.Rust
	targets := map[string]*missingTarget{}
	var kinds []string
	for _, c := range permitRecoveryCases {
		want := c.golang
		if rust {
			want = c.rust
		}
		// The outcome depends on the first owner, not on the one that checks it.
		targets[c.kind] = &missingTarget{env: env, kind: c.kind, rust: want, golang: want}
		kinds = append(kinds, c.kind)
	}
	restarted, taken, lost := kinds[:5], kinds[5:9], kinds[9:]
	defer func() {
		cl.SchedulerPermit, cl.ReconcileSchedulerHandoff = false, false
		cl.FailSchedulerCommit, cl.DropSchedulerReply = false, false
	}()
	if rust {
		if _, err := executionRows(ctx, desc.GetNamespaceInfo().GetId(), "", "", permitTable+reconciliationTable); err != nil {
			return err
		}
		cl.SchedulerPermit, cl.ReconcileSchedulerHandoff = true, true
	}
	phase := ownerPhases(ctx, env, "permit recovery", run)
	verify := func(owner string, kinds ...string) error {
		for _, kind := range kinds {
			t := targets[kind]
			if err := t.settle(ctx, owner, t.want(owner)); err != nil {
				return err
			}
			if t.recorded != nil && t.first == "" {
				t.first = t.recorded.RunId
			}
			fmt.Printf("scheduler permit recovery target=%s owner=%s state=%s created=%q recorded=%q\n", kind, owner, t.state, t.first, t.recorded.GetRunId())
		}
		return nil
	}
	refused := func(c schedulerpb.SchedulerServiceClient, kind string, unrecorded, permits int) error {
		want := fmt.Sprintf("unrecorded=%d unresolved=0 mismatched=0 permits=%d", unrecorded, permits)
		if err := targets[kind].refuseHandOver(ctx, c, want); err != nil {
			return err
		}
		fmt.Printf("scheduler permit recovery blocked target=%s %s\n", kind, want)
		return nil
	}
	open := func(c schedulerpb.SchedulerServiceClient, kinds ...string) error {
		for _, kind := range kinds {
			if err := eventually(ctx, 20*time.Second, func() error {
				ready, err := targets[kind].gate().askReady(ctx, c)
				if err != nil || ready == "" {
					return fmt.Errorf("%s: handoff is not ready: %q %v", kind, ready, err)
				}
				return nil
			}); err != nil {
				return err
			}
		}
		return nil
	}
	permits := func(want map[string]string) error {
		for kind, state := range want {
			if state == "run" {
				state = "settled " + targets[kind].recorded.GetRunId()
			}
			if got, err := targets[kind].permit(ctx); err != nil || got != state {
				return fmt.Errorf("%s: want permit %q, got %q %v", kind, state, got, err)
			}
		}
		return nil
	}
	// lose runs Rust with failing commits. Go handles the same starts normally.
	lose := func(kinds []string) error {
		for _, kind := range kinds {
			t := targets[kind]
			if rust {
				if err := t.loseCommit(ctx); err != nil {
					return err
				}
				if t.point() == "drop" && kind != "commit-drop-occupied" {
					if err := t.release(ctx); err != nil {
						return err
					}
					t.reusable()
				}
				continue
			}
			if t.want(original) == startDropped {
				if err := t.occupy(ctx); err != nil {
					return err
				}
			}
			if err := t.ready(ctx); err != nil {
				return err
			}
		}
		if rust {
			return nil
		}
		return verify(original, kinds...)
	}

	if err := phase("seed", cluster.Go, nil, func(c schedulerpb.SchedulerServiceClient) error {
		for _, kind := range kinds {
			if err := targets[kind].seed(ctx, c, migrate); err != nil {
				return fmt.Errorf("%s: %w", kind, err)
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if err := phase("fail", original, &cl.FailSchedulerCommit, func(c schedulerpb.SchedulerServiceClient) error {
		if err := lose(restarted); err != nil || !rust {
			return err
		}
		// A lost answer does not need another owner.
		if err := verify(original, "commit-readied"); err != nil {
			return err
		}
		for _, kind := range restarted[1:] {
			if err := refused(c, kind, 1, 1); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if err := phase("restart", original, nil, func(c schedulerpb.SchedulerServiceClient) error {
		if err := verify(original, restarted...); err != nil || !rust {
			return err
		}
		if err := permits(map[string]string{"commit-readied": "run", "commit-record": "run", "commit-ready": "run", "commit-drop": "run", "commit-drop-occupied": "settled -"}); err != nil {
			return err
		}
		return open(c, restarted...)
	}); err != nil {
		return err
	}
	if err := phase("fail again", original, &cl.FailSchedulerCommit, func(c schedulerpb.SchedulerServiceClient) error {
		if err := lose(taken); err != nil || !rust {
			return err
		}
		for _, kind := range taken {
			if err := refused(c, kind, 1, 2); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	// Go takes over without asking.
	if err := phase("taken", cluster.Go, nil, func(schedulerpb.SchedulerServiceClient) error {
		return verify(cluster.Go, taken...)
	}); err != nil {
		return err
	}
	if err := phase("recover", original, &cl.FailSchedulerCommit, func(c schedulerpb.SchedulerServiceClient) error {
		if !rust {
			return verify(original, taken...)
		}
		// Each answer closes the unused permits of its own schedule only.
		if err := permits(map[string]string{"commit-ready-go": "fresh -", "commit-ready-gone": "fresh -"}); err != nil {
			return err
		}
		if err := refused(c, "commit-ready-go", 0, 1); err != nil {
			return err
		}
		if err := open(c, append([]string{"commit-ready-gone"}, taken...)...); err != nil {
			return err
		}
		if err := permits(map[string]string{"commit-ready-go": "run", "commit-ready-gone": "retired -", "commit-record-go": "run", "commit-drop-go": "settled -"}); err != nil {
			return err
		}
		if err := lose(lost); err != nil {
			return err
		}
		for _, kind := range lost {
			if err := refused(c, kind, 1, 1); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	dropped := func() error {
		for _, kind := range lost {
			if err := targets[kind].dropped(ctx); err != nil {
				return err
			}
		}
		return nil
	}
	if err := phase("lost", cluster.Go, &cl.DropSchedulerReply, func(schedulerpb.SchedulerServiceClient) error {
		if !rust {
			for _, kind := range lost {
				if err := targets[kind].ready(ctx); err != nil {
					return err
				}
			}
		}
		return dropped()
	}); err != nil {
		return err
	}
	if err := phase("uncertain", original, &cl.DropSchedulerReply, func(c schedulerpb.SchedulerServiceClient) error {
		if err := dropped(); err != nil || !rust {
			return err
		}
		for _, kind := range lost {
			if !cl.SchedulerPermitRefused(targets[kind].start.RequestId, "gap") {
				return fmt.Errorf("%s: permit was not refused", kind)
			}
			if err := refused(c, kind, 1, 1); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if err := phase("resolve", original, nil, func(c schedulerpb.SchedulerServiceClient) error {
		if err := verify(original, kinds...); err != nil || !rust {
			return err
		}
		if err := permits(map[string]string{"commit-ready-lost": "run", "commit-drop-lost": "run"}); err != nil {
			return err
		}
		var gates []*closedTarget
		for _, kind := range kinds {
			gates = append(gates, targets[kind].gate())
		}
		return handOver(ctx, env, c, gates)
	}); err != nil {
		return err
	}
	return phase("return", cluster.Go, nil, func(schedulerpb.SchedulerServiceClient) error {
		if err := verify(cluster.Go, kinds...); err != nil {
			return err
		}
		// Give Go time to send a start again.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(15 * time.Second):
		}
		return verify(cluster.Go, kinds...)
	})
}
