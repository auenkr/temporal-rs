package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/proto"
)

func receiptWait(ctx workflow.Context) error {
	ctx.Done().Receive(ctx, nil)
	return ctx.Err()
}

func TestHistoryReceipt(t *testing.T) {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("DBNAME") != "query_ledger" || os.Getenv("SQL_HOST") != "127.0.0.1" {
		t.Fatal("requires disposable Actions PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	serverEnv, err := serverEnvironment()
	must(err)
	impl := map[string]string{}
	for _, service := range cluster.Services {
		impl[service] = cluster.Go
	}
	binaries := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	servers, err := cluster.Start(ctx, cluster.Config{Binaries: binaries, Impl: impl, Env: serverEnv, LogDir: t.TempDir()})
	must(err)
	defer servers.Kill()
	verify := func(side string) {
		pid := servers.PIDs()["history"]
		actual, err := os.Readlink(fmt.Sprintf("/proc/%d/exe", pid))
		must(err)
		want, err := filepath.EvalSymlinks(binaries[side])
		must(err)
		if actual != want {
			t.Fatalf("History %s expected %s", actual, want)
		}
		t.Logf("History pid=%d executable=%s", pid, actual)
	}
	verify(cluster.Go)
	for _, next := range []string{cluster.Rust, cluster.Go} {
		ns := "receipt-to-" + next
		env, err := scenarios.SetupNamespace(ctx, servers, ns)
		must(err)
		defer env.Close()
		c := env.Client
		p := worker.New(c, ns, worker.Options{})
		p.RegisterWorkflow(receiptWait)
		p.RegisterWorkflow(receiptSource)
		must(p.Start())
		defer p.Stop()
		start := func(id string, fn any, args ...any) client.WorkflowRun {
			r, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: ns}, fn, args...)
			must(err)
			return r
		}
		win := start("winner", receiptWait)
		other := start("other", receiptWait)
		exact := func(r client.WorkflowRun) *commonpb.WorkflowExecution {
			return &commonpb.WorkflowExecution{WorkflowId: r.GetID(), RunId: r.GetRunID()}
		}
		direct := func(r client.WorkflowRun) {
			_, err := c.WorkflowService().RequestCancelWorkflowExecution(ctx, &workflowservice.RequestCancelWorkflowExecutionRequest{
				Namespace: ns, WorkflowExecution: exact(r), Identity: "competitor", RequestId: "other-" + r.GetRunID(),
			})
			must(err)
		}
		closed := func(r client.WorkflowRun) {
			if err := r.Get(ctx, nil); !temporal.IsCanceledError(err) {
				t.Fatalf("expected canceled %s: %v", r.GetID(), err)
			}
		}
		direct(other)
		closed(other)
		source := start("source", receiptSource, win.GetRunID(), other.GetRunID())
		closed(win)
		history := func(r client.WorkflowRun) []*historypb.HistoryEvent {
			it := c.GetWorkflowHistory(ctx, r.GetID(), r.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			var events []*historypb.HistoryEvent
			for it.HasNext() {
				e, err := it.Next()
				must(err)
				events = append(events, e)
			}
			return events
		}
		checkSource := func(rounds int) int64 {
			var first int64
			var initiated, acknowledged int
			for _, e := range history(source) {
				if a := e.GetRequestCancelExternalWorkflowExecutionInitiatedEventAttributes(); a != nil {
					target := []client.WorkflowRun{win, other}[initiated%2]
					if !proto.Equal(a.WorkflowExecution, exact(target)) {
						t.Fatalf("wrong external target %v", a)
					}
					if initiated == 0 {
						first = e.EventId
					}
					initiated++
				}
				if e.GetExternalWorkflowExecutionCancelRequestedEventAttributes() != nil {
					acknowledged++
				}
			}
			if initiated != rounds*2 || acknowledged != initiated {
				t.Fatalf("rounds=%d initiated=%d acknowledged=%d", rounds, initiated, acknowledged)
			}
			return first
		}
		// The source waits for a signal only after both transfer acknowledgments.
		deadline := time.Now().Add(time.Minute)
		for {
			events := history(source)
			if events[len(events)-1].GetWorkflowTaskCompletedEventAttributes() != nil {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("source did not reach barrier: %v", events)
			}
			time.Sleep(500 * time.Millisecond)
		}
		first := checkSource(1)
		winner := func(r client.WorkflowRun) *historypb.HistoryEvent {
			var found *historypb.HistoryEvent
			var closes int
			for _, e := range history(r) {
				if a := e.GetWorkflowExecutionCancelRequestedEventAttributes(); a != nil {
					if found != nil {
						t.Fatal("duplicate cancellation")
					}
					found = e
					if r == win {
						if !proto.Equal(a.ExternalWorkflowExecution, exact(source)) || a.ExternalInitiatedEventId != first || first <= 0 {
							t.Fatalf("wrong source %v", a)
						}
					} else if a.ExternalWorkflowExecution != nil || a.ExternalInitiatedEventId != 0 || a.Identity != "competitor" {
						t.Fatalf("competitor misattributed %v", a)
					}
				}
				if e.GetWorkflowExecutionCanceledEventAttributes() != nil {
					closes++
				}
			}
			if found == nil || closes != 1 {
				t.Fatalf("missing request or wrong close count %d", closes)
			}
			return found
		}
		before, independent := winner(win), winner(other)
		old := servers.PIDs()["history"]
		must(servers.SwapHistory(ctx, next))
		verify(next)
		if servers.PIDs()["history"] == old {
			t.Fatal("History process unchanged")
		}
		direct(win)
		must(c.SignalWorkflow(ctx, source.GetID(), source.GetRunID(), "retry", true))
		must(source.Get(ctx, nil))
		if checkSource(2) != first || !proto.Equal(before, winner(win)) || !proto.Equal(independent, winner(other)) {
			t.Fatal("winning event changed after restart or retry")
		}
		t.Logf("to=%s source=%s initiated=%d target=%s acknowledged=4 credits=1 competing=0 preserved=true", next, source.GetRunID(), first, win.GetRunID())
	}
}

func receiptSource(ctx workflow.Context, win, other string) error {
	for round := range 2 {
		if round == 1 {
			var retry bool
			workflow.GetSignalChannel(ctx, "retry").Receive(ctx, &retry)
		}
		if err := workflow.RequestCancelExternalWorkflow(ctx, "winner", win).Get(ctx, nil); err != nil {
			return err
		}
		if err := workflow.RequestCancelExternalWorkflow(ctx, "other", other).Get(ctx, nil); err != nil {
			return err
		}
	}
	return nil
}
