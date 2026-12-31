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
	dir := t.TempDir()
	redeliver := os.Getenv("REDELIVER") == "true"
	if redeliver {
		serverEnv = append(serverEnv, "RECEIPT_DIR="+dir)
	}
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
	sides := []string{cluster.Rust, cluster.Go}
	if redeliver {
		sides = append(sides, cluster.Rust, cluster.Go)
	}
	for index, next := range sides {
		ns := "receipt-to-" + next
		if index >= 2 {
			ns += "-compete"
		}
		env, err := scenarios.SetupNamespace(ctx, servers, ns)
		must(err)
		defer env.Close()
		c := env.Client
		p := worker.New(c, ns, worker.Options{})
		p.RegisterWorkflow(receiptWait)
		p.RegisterWorkflow(receiptSource)
		p.RegisterWorkflow(receiptSingle)
		must(p.Start())
		defer p.Stop()
		start := func(id string, fn any, args ...any) client.WorkflowRun {
			r, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: ns}, fn, args...)
			must(err)
			return r
		}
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
		win := start("winner", receiptWait)
		if redeliver {
			compete := index >= 2
			if compete {
				direct(win)
				closed(win)
			}
			old := servers.PIDs()["history"]
			hold := filepath.Join(dir, "hold")
			must(os.WriteFile(hold, nil, 0600))
			source := start("source", receiptSingle, win.GetRunID())
			marker := func(pid int) string {
				return filepath.Join(dir, fmt.Sprintf("%s-%d", source.GetRunID(), pid))
			}
			deadline := time.Now().Add(time.Minute)
			for {
				if _, err := os.Stat(marker(old)); err == nil {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("no successful transfer before acknowledgment")
				}
				time.Sleep(50 * time.Millisecond)
			}
			before, err := os.ReadFile(marker(old))
			must(err)
			var task, initiated int64
			var request, target string
			_, err = fmt.Sscan(string(before), &task, &initiated, &request, &target)
			must(err)
			if task <= 0 || initiated <= 0 || request == "" || target != win.GetRunID() {
				t.Fatalf("invalid transfer %s", before)
			}
			check := func(acks int) *historypb.HistoryEvent {
				it := c.GetWorkflowHistory(ctx, source.GetID(), source.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
				var commands, replies int
				for it.HasNext() {
					e, err := it.Next()
					must(err)
					if a := e.GetRequestCancelExternalWorkflowExecutionInitiatedEventAttributes(); a != nil {
						commands++
						if e.EventId != initiated || !proto.Equal(a.WorkflowExecution, exact(win)) {
							t.Fatalf("wrong initiation %v", e)
						}
					}
					if a := e.GetExternalWorkflowExecutionCancelRequestedEventAttributes(); a != nil {
						replies++
						if a.InitiatedEventId != initiated {
							t.Fatal("wrong acknowledgment")
						}
					}
				}
				if commands != 1 || replies != acks {
					t.Fatalf("commands=%d replies=%d want=%d", commands, replies, acks)
				}
				it = c.GetWorkflowHistory(ctx, win.GetID(), win.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
				var found *historypb.HistoryEvent
				for it.HasNext() {
					e, err := it.Next()
					must(err)
					if a := e.GetWorkflowExecutionCancelRequestedEventAttributes(); a != nil {
						if found != nil {
							t.Fatal("duplicate target request")
						}
						found = e
						if compete {
							if a.Identity != "competitor" || a.ExternalWorkflowExecution != nil || a.ExternalInitiatedEventId != 0 {
								t.Fatalf("competing caller overwritten %v", a)
							}
						} else if !proto.Equal(a.ExternalWorkflowExecution, exact(source)) || a.ExternalInitiatedEventId != initiated {
							t.Fatalf("incorrect winner %v", a)
						}
					}
				}
				if found == nil {
					t.Fatal("target not committed")
				}
				return found
			}
			original := check(0)
			must(servers.CrashService("history"))
			must(os.Remove(hold))
			must(servers.StartStoppedHistory(ctx, next))
			verify(next)
			pid := servers.PIDs()["history"]
			must(source.Get(ctx, nil))
			closed(win)
			after, err := os.ReadFile(marker(pid))
			must(err)
			if pid == old || string(before) != string(after) || !proto.Equal(original, check(1)) {
				t.Fatalf("transfer or winner changed %s -> %s", before, after)
			}
			t.Logf("redelivered to=%s compete=%t pid=%d->%d source=%s task/initiation/request/target=%s commands=1 ack=0->1 credit=%t", next, compete, old, pid, source.GetRunID(), before, !compete)
			continue
		}
		other := start("other", receiptWait)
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

func receiptSingle(ctx workflow.Context, run string) error {
	return workflow.RequestCancelExternalWorkflow(ctx, "winner", run).Get(ctx, nil)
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
