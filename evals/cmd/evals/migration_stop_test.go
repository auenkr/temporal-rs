//go:build migrationpoll

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	hs "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/service/worker/migration"
	"google.golang.org/protobuf/proto"
)

const shardedWait = "ShardedWaitCatchup"

func registerShardedWait(w worker.Worker, cli client.Client, status hs.HistoryServiceClient) {
	w.RegisterActivityWithOptions(func(ctx context.Context, p migration.CatchUpParams) error {
		return migration.EvalShardedWait(ctx, cli.WorkflowService(), status, p)
	}, activity.RegisterOptions{Name: shardedWait})
}

func checkLagStop(t *testing.T, ctx context.Context, p targetProbe, ns string, l *lagReader, status hs.HistoryServiceClient, c *cluster.Cluster, stopGo func(), port string) {
	t.Helper()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	calls := func() []string { l.mu.Lock(); defer l.mu.Unlock(); return slices.Clone(l.calls) }
	var killGo func()
	var verifyShutdown func()
	if p.kind == cluster.Rust {
		verifyShutdown = checkMigrationLeases(t, ctx, p, ns, c.PIDs()["worker"])
	}
	modes := []string{"sharded-ready", "default-cancel", "sharded-cancel", "stop", "crash"}
	// The Rust fixture namespace has a persistent workflow driver. After the
	// same-language control, let each replacement become the next victim.
	if p.kind == cluster.Rust {
		modes = append(modes, "rust-go", "go-rust")
	}
	for _, mode := range modes {
		next := p.kind
		if mode == "rust-go" {
			next = cluster.Go
		} else if mode == "go-rust" {
			next = cluster.Rust
		}
		cross := next != p.kind
		crash := mode == "crash" || cross
		l.mu.Lock()
		l.namespace, l.calls, l.firstPoll, l.mode = ns, nil, time.Time{}, "hold"
		if mode == "sharded-ready" {
			l.mode = mode
		}
		l.mu.Unlock()
		opts := client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: routeProbe, WorkflowExecutionTimeout: 2 * time.Hour}
		var input any = routeInput{p.queue, shardedWait, mode, ns}
		workflowType, queue, method := routeProbe, p.queue, shardedWait
		if mode == "default-cancel" {
			workflowType, queue, method = "catchup", primitives.DefaultWorkerTaskQueue, "WaitCatchup"
			opts.TaskQueue = queue
			input = migration.CatchUpParams{Namespace: ns, TargetCluster: "lag-source", CatchupCluster: mode}
		}
		run, err := p.cli.ExecuteWorkflow(ctx, opts, workflowType, input)
		must(err)
		wait, cancel := context.WithTimeout(ctx, 45*time.Second)
		defer cancel()
		// Confirm the live first attempt actually delivered a heartbeat before intervening.
		for {
			d, err := p.cli.DescribeWorkflowExecution(wait, run.GetID(), run.GetRunID())
			must(err)
			a := d.GetPendingActivities()
			if len(a) == 1 && a[0].GetActivityType().GetName() == method && a[0].GetLastHeartbeatTime() != nil && len(calls()) >= 3 {
				if a[0].GetAttempt() != 1 || a[0].GetLastWorkerIdentity() != p.owner {
					t.Fatalf("wrong pending owner %v", a)
				}
				if a[0].GetHeartbeatDetails() != nil {
					t.Fatalf("unexpected heartbeat details %v", a[0])
				}
				t.Logf("heartbeat owner=%s mode=%s details=%v", p.owner, mode, a[0].GetHeartbeatDetails())
				break
			}
			if d.GetWorkflowExecutionInfo().GetStatus() != enums.WORKFLOW_EXECUTION_STATUS_RUNNING {
				t.Fatalf("early close %s %v %v", mode, d, calls())
			}
			time.Sleep(100 * time.Millisecond)
		}
		owner := p.owner
		var before []string
		switch mode {
		case "default-cancel", "sharded-cancel":
			must(p.cli.CancelWorkflow(wait, run.GetID(), run.GetRunID()))
		case "stop", "crash", "rust-go", "go-rust":
			oldPID := c.PIDs()["worker"]
			if crash {
				before = calls()
				if p.kind == cluster.Go {
					killGo()
				} else {
					must(c.CrashService("worker"))
				}
				waitCrashRetry(t, wait, p, run)
			} else if p.kind == cluster.Go {
				stopGo()
			} else {
				must(c.StopService("worker"))
				verifyShutdown()
			}
			if mode == "stop" {
				// The Go SDK can return before the canceled attempt leaves its sleep.
				time.Sleep(1500 * time.Millisecond)
				before = calls()
				time.Sleep(2100 * time.Millisecond)
			}
			if !slices.Equal(before, calls()) {
				t.Fatalf("reads continued after stop %v %v", before, calls())
			}
			l.mu.Lock()
			l.mode = "resumed"
			if crash {
				l.mode = "recovered"
			}
			l.mu.Unlock()
			if next == cluster.Go && (mode == "stop" || cross) {
				owner, killGo = crashPoller(t, ctx, ns, port)
			} else if next == cluster.Go {
				owner += "-replacement"
				w := worker.New(p.cli, p.queue, worker.Options{Identity: owner, DisableWorkflowWorker: true})
				registerShardedWait(w, p.cli, status)
				must(w.Start())
				t.Cleanup(w.Stop)
			} else {
				must(c.StartService(wait, "worker"))
				pid := c.PIDs()["worker"]
				if pid == oldPID {
					t.Fatal("worker PID unchanged")
				}
				_, err := verifiedExecutable(pid, cluster.Rust)
				must(err)
				owner = fmt.Sprintf("temporal-system@rust-global-%d@%s", pid, ns)
			}
		}
		err = run.Get(wait, nil)
		t.Logf("stop outcome %s %s calls=%v err=%v", owner, mode, calls(), err)
		h := &history.History{}
		it := p.cli.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		for it.HasNext() {
			e, readErr := it.Next()
			must(readErr)
			h.Events = append(h.Events, e)
		}
		raw, marshalErr := proto.Marshal(h)
		must(marshalErr)
		must(os.WriteFile(filepath.Join(p.dir, p.kind+"-stop-"+mode+".pb"), raw, 0600))
		canceled := mode == "default-cancel" || mode == "sharded-cancel"
		if mode == "sharded-cancel" {
			if err == nil || temporal.IsCanceledError(err) {
				t.Fatalf("expected interrupted History RPC failure %v", err)
			}
		} else if canceled {
			if !temporal.IsCanceledError(err) {
				t.Fatalf("expected cancellation %v", err)
			}
		} else {
			must(err)
		}
		var scheduled, started, request int64
		var completed, stopped, closed, workflowCancel, finish int
		for _, e := range h.Events {
			if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
				if a.ActivityType.Name == migrationEmit && mode == "default-cancel" {
					var lifecycle struct{ Phase, Status string }
					must(json.Unmarshal(a.Input.Payloads[0].Data, &lifecycle))
					if lifecycle.Phase == "namespace_catchup_finished" && lifecycle.Status == "canceled" {
						finish++
					}
					continue
				}
				var got migration.CatchUpParams
				if scheduled != 0 || a.TaskQueue.Name != queue || a.ActivityType.Name != method || len(a.Input.Payloads) != 1 || json.Unmarshal(a.Input.Payloads[0].Data, &got) != nil || got.Namespace != ns || got.TargetCluster != "lag-source" || got.CatchupCluster != mode {
					t.Fatalf("wrong wait %v", a)
				}
				scheduled = e.EventId
			}
			if a := e.GetActivityTaskStartedEventAttributes(); a != nil && a.ScheduledEventId == scheduled {
				attempt := int32(1)
				if crash {
					attempt = 2
					if a.LastFailure.GetTimeoutFailureInfo().GetTimeoutType() != enums.TIMEOUT_TYPE_HEARTBEAT {
						t.Fatalf("wrong crash cause %v", a)
					}
				}
				if mode == "stop" {
					attempt = 2
					t.Logf("replacement prior failure %s %v", p.kind, a.LastFailure)
					if f := a.LastFailure; f.GetMessage() != "context canceled" || f.GetApplicationFailureInfo().GetType() != "Canceled" || f.GetApplicationFailureInfo().GetNonRetryable() {
						t.Fatalf("wrong retry cause %v", a.LastFailure)
					}
				}
				if started != 0 || a.Attempt != attempt || a.Identity != owner {
					t.Fatalf("wrong start %v", a)
				}
				started = e.EventId
			}
			if e.GetWorkflowExecutionCancelRequestedEventAttributes() != nil {
				workflowCancel++
			}
			if a := e.GetActivityTaskCancelRequestedEventAttributes(); a != nil {
				if request != 0 || a.ScheduledEventId != scheduled {
					t.Fatalf("unexpected activity cancel %v", a)
				}
				request = e.EventId
			}
			if e.GetActivityTaskCanceledEventAttributes() != nil {
				t.Fatal("unexpected activity cancellation acknowledgement")
			}
			if a := e.GetActivityTaskFailedEventAttributes(); a != nil {
				f := a.Failure
				app := f.GetApplicationFailureInfo()
				if mode != "sharded-cancel" || started == 0 || a.ScheduledEventId != scheduled || a.StartedEventId != started || request == 0 || a.Identity != owner || app.GetType() != "Canceled" || app.GetNonRetryable() || f.GetMessage() != "context canceled" {
					t.Fatalf("bad cancel %v", a)
				}
				stopped++
			}
			if a := e.GetActivityTaskCompletedEventAttributes(); a != nil && a.ScheduledEventId == scheduled {
				if started == 0 || a.StartedEventId != started || a.Identity != owner {
					t.Fatalf("bad completion %v", a)
				}
				completed++
			}
			if e.GetActivityTaskTimedOutEventAttributes() != nil || e.GetWorkflowTaskFailedEventAttributes() != nil {
				t.Fatalf("unexpected failure %v", e)
			}
			if mode == "sharded-cancel" && e.GetWorkflowExecutionFailedEventAttributes() != nil || mode == "default-cancel" && e.GetWorkflowExecutionCanceledEventAttributes() != nil || !canceled && e.GetWorkflowExecutionCompletedEventAttributes() != nil {
				closed++
			}
		}
		t.Logf("stop events %s %s scheduled=%d started=%d requested=%d canceled=%d completed=%d finish=%d closed=%d", p.kind, mode, scheduled, started, request, stopped, completed, finish, closed)
		if scheduled == 0 || closed != 1 {
			t.Fatal("missing wait or workflow close")
		}
		if canceled {
			if workflowCancel != 1 || request == 0 || completed != 0 || mode == "sharded-cancel" && stopped != 1 || mode == "default-cancel" && (finish != 1 || started != 0 || stopped != 0) {
				t.Fatal("wrong cancellation events")
			}
			// Default workflow requests cancellation without waiting for its acknowledgement.
			if mode == "default-cancel" {
				time.Sleep(11 * time.Second)
			}
			frozen := calls()
			time.Sleep(2100 * time.Millisecond)
			if !slices.Equal(frozen, calls()) {
				t.Fatalf("reads after cancellation %v", calls())
			}
		} else if completed != 1 || request != 0 || stopped != 0 || workflowCancel != 0 {
			t.Fatal("wrong completion events")
		}
		got := calls()
		if len(got) < 3 || got[0] != "lag-source" {
			t.Fatalf("no target snapshot %v", got)
		}
		if mode == "stop" {
			if !slices.Equal(got, append(before, "lag-source", mode)) {
				t.Fatalf("unexpected replacement reads %v", got)
			}
			got = before
		}
		if crash {
			if owner == p.owner || !slices.Equal(got, append(before, "lag-source", mode, mode)) {
				t.Fatalf("wrong crash owner or stale snapshot %s %v", owner, got)
			}
			got = before
		}
		if mode != "sharded-ready" && len(got) != 3 {
			t.Fatalf("unexpected reads around interruption %v", got)
		}
		if mode == "sharded-ready" && len(got) != 8 {
			t.Fatalf("expected seven polls %v", got)
		}
		for _, key := range got[1:] {
			if key != mode {
				t.Fatalf("unexpected read %v", got)
			}
		}
		if cross {
			t.Logf("verified cross direction=%s victim=%s replacement=%s run=%s reads=%v", mode, p.owner, owner, run.GetRunID(), calls())
		} else if crash {
			t.Logf("verified crash victim=%s replacement=%s run=%s reads=%v", p.owner, owner, run.GetRunID(), calls())
		} else {
			t.Logf("verified stop owner=%s mode=%s run=%s reads=%v", owner, mode, run.GetRunID(), calls())
		}
		p.kind, p.owner = next, owner
	}
}
