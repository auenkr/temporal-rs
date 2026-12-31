package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	"github.com/google/uuid"
	batchpb "go.temporal.io/api/batch/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func recoveryWait(ctx workflow.Context) error {
	ctx.Done().Receive(ctx, nil)
	return ctx.Err()
}

func recoveryCancel(ctx workflow.Context, id, run string) error {
	return workflow.RequestCancelExternalWorkflow(ctx, id, run).Get(ctx, nil)
}

func TestWorkerRecovery(t *testing.T) {
	first := os.Getenv("FIRST")
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("DBNAME") != "recovery_"+os.Getenv("BATCH_INPUT")+"_"+first || (first != cluster.Go && first != cluster.Rust) {
		t.Fatal("requires disposable Actions cluster")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 6*time.Minute)
	defer cancel()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	wait := func(label string, ok func() bool) {
		t.Helper()
		deadline := time.Now().Add(80 * time.Second)
		for !ok() {
			if time.Now().After(deadline) || ctx.Err() != nil {
				t.Fatalf("timeout waiting for %s", label)
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
	const ns = "evals-recovery"
	phase := os.Getenv("RECOVERY_PHASE")
	dir := os.Getenv("RECOVERY_DIR")
	if phase == "" {
		dir = t.TempDir()
		config := filepath.Join(dir, "config.yaml")
		must(os.WriteFile(config, []byte("frontend.visibilityMaxPageSize:\n  - value: 2\n    constraints:\n      namespace: "+ns+"\nworker.batcherConcurrency:\n  - value: 1\n    constraints:\n      namespace: "+ns+"\n"), 0600))
		if os.Getenv("PRINCIPAL_PROBE") == "true" {
			f, err := os.OpenFile(config, os.O_APPEND|os.O_WRONLY, 0)
			must(err)
			_, err = f.WriteString("frontend.enablePrincipalHeader:\n  - value: true\nfrontend.enablePrincipalPropagation:\n  - value: true\n")
			must(err)
			must(f.Close())
		}
		t.Setenv("DYNAMIC_CONFIG", config)
		env, err := serverEnvironment()
		must(err)
		env = append(env, "TEMPORAL_WORKER_BATCH_NAMESPACE="+ns, "RECOVERY_DIR="+dir)
		impl := map[string]string{"frontend": cluster.Go, "history": cluster.Go, "matching": cluster.Go, "worker": first}
		bins := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
		servers, err := cluster.Start(ctx, cluster.Config{Binaries: bins, Impl: impl, Env: env, LogDir: dir})
		must(err)
		defer servers.Kill()
		check := func() int {
			pid := servers.PIDs()["worker"]
			actual, err := os.Readlink(fmt.Sprintf("/proc/%d/exe", pid))
			must(err)
			want, err := filepath.EvalSymlinks(bins[impl["worker"]])
			must(err)
			if actual != want {
				t.Fatalf("worker %s expected %s", actual, want)
			}
			t.Logf("system Worker pid=%d binary=%s", pid, actual)
			return pid
		}
		old := check()
		setup, err := scenarios.SetupNamespace(ctx, servers, ns)
		must(err)
		setup.Close()
		launch := func(mode string) *exec.Cmd {
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.v", "-test.run=^TestWorkerRecovery$")
			cmd.Env = append(os.Environ(), "RECOVERY_PHASE="+mode, "RECOVERY_DIR="+dir)
			cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
			must(cmd.Start())
			t.Logf("coordinator %s pid=%d", mode, cmd.Process.Pid)
			return cmd
		}
		before := launch("submit")
		wait("checkpoint", func() bool { _, err := os.Stat(filepath.Join(dir, "ready")); return err == nil })
		must(servers.CrashService("worker"))
		must(before.Process.Kill())
		if before.Wait() == nil || before.ProcessState.ExitCode() != -1 {
			t.Fatal("coordinator did not crash")
		}
		after := launch("recover")
		wait("durable reload", func() bool { _, err := os.Stat(filepath.Join(dir, "loaded")); return err == nil })
		impl["worker"] = cluster.Rust
		if first == cluster.Rust {
			impl["worker"] = cluster.Go
		}
		must(os.WriteFile(filepath.Join(dir, "replaced"), nil, 0600))
		must(servers.StartService(ctx, "worker"))
		if check() == old || before.Process.Pid == after.Process.Pid {
			t.Fatal("process identity reused")
		}
		must(after.Wait())
		return
	}
	cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: ns})
	must(err)
	defer cli.Close()
	poller := worker.New(cli, ns, worker.Options{})
	poller.RegisterWorkflow(recoveryWait)
	poller.RegisterWorkflow(recoveryCancel)
	must(poller.Start())
	defer poller.Stop()
	api := cli.WorkflowService()
	mode := os.Getenv("BATCH_INPUT")
	receipt := os.Getenv("RECEIPT_PROBE") == "true"
	explicit := mode == "explicit" || mode == "race"
	linked := mode == "linked" || mode == "compete"
	var ledgerRun string
	var admin adminservice.AdminServiceClient
	if !explicit && !linked {
		conn, err := grpc.NewClient("passthrough:///"+cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
		must(err)
		defer conn.Close()
		admin = adminservice.NewAdminServiceClient(conn)
	}
	type pair struct{ W, R string }
	type manifest struct {
		Items   []pair
		Control pair
		Open    pair
	}
	request := func(x pair) string { return uuid.NewSHA1(uuid.Nil, []byte("job:cancel:"+x.W+":"+x.R)).String() }
	winner := func(x pair) string {
		if linked {
			it := cli.GetWorkflowHistory(ctx, x.W, x.R, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			for it.HasNext() {
				e, err := it.Next()
				must(err)
				if e.GetWorkflowExecutionCancelRequestedEventAttributes() == nil || len(e.Links) != 1 {
					continue
				}
				l := e.Links[0].GetWorkflowEvent()
				if l.GetNamespace() == ns && l.GetWorkflowId() == "ledger" && l.GetRunId() == ledgerRun && ledgerRun != "" {
					return request(x)
				}
			}
			return ""
		}
		state, err := admin.DescribeMutableState(ctx, &adminservice.DescribeMutableStateRequest{Namespace: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: x.W, RunId: x.R}, Archetype: "workflow.workflow"})
		must(err)
		info := state.GetDatabaseMutableState().GetExecutionInfo()
		if !info.GetCancelRequested() {
			return ""
		}
		return info.GetCancelRequestId()
	}
	const query = `WorkflowId IN ('w00','w01','w02','w03','w04','w05','w06','w07','w08','w09','w10')`
	list := func() []pair {
		req := &workflowservice.ListWorkflowExecutionsRequest{Namespace: ns, PageSize: 2, Query: query + ` AND ExecutionStatus = 'Running'`}
		var found []pair
		for {
			page, err := api.ListWorkflowExecutions(ctx, req)
			must(err)
			for _, row := range page.Executions {
				found = append(found, pair{row.Execution.WorkflowId, row.Execution.RunId})
			}
			if len(page.NextPageToken) == 0 {
				return found
			}
			req.NextPageToken = page.NextPageToken
		}
	}
	credit := func(x pair) {
		if winner(x) != request(x) {
			t.Fatalf("unattributed %v", x)
		}
		must(cli.SignalWorkflow(ctx, "ledger", "", "credit", x))
	}
	dc := converter.GetDefaultDataConverter()
	checkpoint := func() bool {
		d, err := cli.DescribeWorkflowExecution(ctx, "job", "")
		must(err)
		if len(d.PendingActivities) != 1 || d.PendingActivities[0].HeartbeatDetails == nil {
			return false
		}
		a := d.PendingActivities[0]
		var p struct {
			SuccessCount, ErrorCount, CurrentPage, TotalEstimate int
			PageToken                                            []byte
		}
		must(dc.FromPayloads(a.HeartbeatDetails, &p))
		if explicit {
			return a.Attempt == 1 && p.SuccessCount == 0 && p.ErrorCount == 0 && p.CurrentPage == 0 && p.TotalEstimate == 11 && len(p.PageToken) == 0
		}
		return a.Attempt == 1 && p.SuccessCount == 2 && p.ErrorCount == 0 && p.CurrentPage == 1 && p.TotalEstimate == 11 && len(p.PageToken) > 0
	}
	if phase == "submit" {
		start := func(id string) pair {
			r, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: ns}, recoveryWait)
			must(err)
			return pair{id, r.GetRunID()}
		}
		want := map[pair]bool{}
		for i := range 11 {
			want[start(fmt.Sprintf("w%02d", i))] = true
		}
		m := manifest{Control: start("control")}
		if explicit {
			m.Open = start("open")
		}
		if receipt {
			m.Open = start("external-target")
			source, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "receipt-source", TaskQueue: ns}, recoveryCancel, m.Open.W, m.Open.R)
			must(err)
			must(source.Get(ctx, nil))
			if err := cli.GetWorkflow(ctx, m.Open.W, m.Open.R).Get(ctx, nil); !temporal.IsCanceledError(err) {
				t.Fatalf("external cancellation missing: %v", err)
			}
		}
		wait("visibility", func() bool { m.Items = list(); return len(m.Items) == 11 })
		for _, x := range m.Items {
			if !want[x] {
				t.Fatal("unexpected query member")
			}
			delete(want, x)
		}
		ledger, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: "ledger", TaskQueue: "unpolled"}, "Ledger", m)
		must(err)
		if linked {
			ledgerRun = ledger.GetRunID()
			must(os.WriteFile(filepath.Join(dir, "manifest-run"), []byte(ledgerRun), 0600))
		}
		_, err = api.RequestCancelWorkflowExecution(ctx, &workflowservice.RequestCancelWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: "control", RunId: m.Control.R}, Identity: "batch-canceler", Reason: "batch", RequestId: "independent"})
		must(err)
		batch := &workflowservice.StartBatchOperationRequest{Namespace: ns, JobId: "job", Reason: "batch", VisibilityQuery: query, MaxOperationsPerSecond: 1,
			Operation: &workflowservice.StartBatchOperationRequest_CancellationOperation{CancellationOperation: &batchpb.BatchOperationCancellation{Identity: "batch-canceler"}}}
		if explicit {
			batch.VisibilityQuery = ""
			for _, x := range m.Items {
				batch.TargetExecutions = append(batch.TargetExecutions, &commonpb.Execution{BusinessId: x.W, RunId: x.R, Type: enumspb.EXECUTION_TYPE_WORKFLOW})
			}
		}
		_, err = api.StartBatchOperation(ctx, batch)
		must(err)
		wait("fourth held and three closed", func() bool {
			_, err := os.Stat(filepath.Join(dir, "4"))
			return err == nil && checkpoint() && len(list()) == 8
		})
		for i := range 3 {
			data, err := os.ReadFile(filepath.Join(dir, fmt.Sprint(i+1)))
			must(err)
			x := m.Items[i]
			if explicit {
				id, err := os.ReadFile(filepath.Join(dir, fmt.Sprintf("id-%d", i+1)))
				must(err)
				if string(data) != x.W+"/"+x.R || string(id) != request(x) {
					t.Fatalf("unexpected initial request %s %s", data, id)
				}
				continue
			}
			if string(data) != x.W+"/"+x.R || winner(x) != request(x) {
				t.Fatalf("unexpected call %s for %v winner=%s want=%s", data, x, winner(x), request(x))
			}
			if i < 2 {
				credit(x)
			}
		}
		must(os.WriteFile(filepath.Join(dir, "ready"), nil, 0600))
		<-ctx.Done()
		t.Fatal("expected coordinator kill")
	}
	read := func() (manifest, map[pair]bool) {
		var m manifest
		saved := map[pair]bool{}
		it := cli.GetWorkflowHistory(ctx, "ledger", "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		for it.HasNext() {
			e, err := it.Next()
			must(err)
			if a := e.GetWorkflowExecutionStartedEventAttributes(); a != nil {
				must(dc.FromPayloads(a.Input, &m))
			}
			if a := e.GetWorkflowExecutionSignaledEventAttributes(); a != nil {
				var x pair
				must(dc.FromPayloads(a.Input, &x))
				if a.SignalName != "credit" || saved[x] || !slices.Contains(m.Items, x) {
					t.Fatalf("invalid credit %v", x)
				}
				saved[x] = true
			}
		}
		return m, saved
	}
	if linked {
		d, err := cli.DescribeWorkflowExecution(ctx, "ledger", "")
		must(err)
		ledgerRun = d.WorkflowExecutionInfo.Execution.RunId
	}
	m, saved := read()
	if receipt {
		// Recover both sides of a server-generated transfer from public histories.
		target := cli.GetWorkflowHistory(ctx, m.Open.W, m.Open.R, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		var source *commonpb.WorkflowExecution
		var initiated int64
		for target.HasNext() {
			e, err := target.Next()
			must(err)
			if a := e.GetWorkflowExecutionCancelRequestedEventAttributes(); a != nil {
				if source != nil || a.ExternalWorkflowExecution.GetWorkflowId() != "receipt-source" || a.ExternalWorkflowExecution.GetRunId() == "" || a.ExternalInitiatedEventId <= 0 {
					t.Fatalf("missing or ambiguous external origin %v", a)
				}
				source, initiated = a.ExternalWorkflowExecution, a.ExternalInitiatedEventId
			}
		}
		if source == nil {
			t.Fatal("no external cancellation event")
		}
		origin := cli.GetWorkflowHistory(ctx, source.WorkflowId, source.RunId, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		matched := false
		for origin.HasNext() {
			e, err := origin.Next()
			must(err)
			if e.EventId == initiated {
				x := e.GetRequestCancelExternalWorkflowExecutionInitiatedEventAttributes().GetWorkflowExecution()
				matched = x.GetWorkflowId() == m.Open.W && x.GetRunId() == m.Open.R
			}
		}
		if !matched {
			t.Fatal("source event did not identify the exact target")
		}
		// A late request carrying the diagnostic link must not replace the winner.
		if err := cli.GetWorkflow(ctx, m.Control.W, m.Control.R).Get(ctx, nil); !temporal.IsCanceledError(err) {
			t.Fatalf("control is not closed: %v", err)
		}
		_, err := api.RequestCancelWorkflowExecution(ctx, &workflowservice.RequestCancelWorkflowExecutionRequest{
			Namespace: ns, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: m.Control.W, RunId: m.Control.R},
			Identity: "batch-canceler", Reason: "batch", RequestId: request(m.Control),
		})
		must(err)
		if winner(m.Control) != "" {
			t.Fatal("late success acquired credit")
		}
		t.Logf("receipt source=%s initiated=%d target=%s late_success_credit=0", source.RunId, initiated, m.Open.R)
	}
	if len(m.Items) != 11 || !checkpoint() || !slices.Equal(list(), m.Items[3:]) {
		t.Fatal("expected three closed and eight remaining")
	}
	if explicit {
		if len(saved) != 0 {
			t.Fatal("unexpected external credit")
		}
		if mode == "race" {
			// Another caller wins while both system Workers are down.
			x := m.Items[10]
			_, err := api.RequestCancelWorkflowExecution(ctx, &workflowservice.RequestCancelWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: x.W, RunId: x.R}, Identity: "batch-canceler", Reason: "batch", RequestId: "independent"})
			must(err)
			if err := cli.GetWorkflow(ctx, x.W, x.R).Get(ctx, nil); !temporal.IsCanceledError(err) {
				t.Fatalf("expected independent close before takeover for %v, got %v", x, err)
			}
			t.Logf("independent member closed before replacement %v", x)
		}
	} else {
		if len(saved) != 2 || !saved[m.Items[0]] || !saved[m.Items[1]] {
			t.Fatal("expected two saved credits")
		}
		if (!linked && winner(m.Control) != "independent") || winner(m.Control) == request(m.Control) {
			t.Fatal("unrelated cancellation misattributed")
		}
		credit(m.Items[2])
		if mode == "compete" {
			x := m.Items[10]
			r := &workflowservice.RequestCancelWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: x.W, RunId: x.R}, Identity: "batch-canceler", Reason: "batch", RequestId: "independent"}
			_, err := api.RequestCancelWorkflowExecution(ctx, r)
			must(err)
			if err := cli.GetWorkflow(ctx, x.W, x.R).Get(ctx, nil); !temporal.IsCanceledError(err) || winner(x) != "" {
				t.Fatalf("independent close missing or attributed: %v", err)
			}
			wait("competing close visible", func() bool { return len(list()) == 7 })
		}
		t.Logf("reloaded frozen=11 saved=2 fresh=8 recovered=%v", m.Items[2])
	}
	must(os.WriteFile(filepath.Join(dir, "loaded"), nil, 0600))
	var result struct{ SuccessCount, ErrorCount int }
	must(cli.GetWorkflow(ctx, "job", "").Get(ctx, &result))
	desc, err := api.DescribeBatchOperation(ctx, &workflowservice.DescribeBatchOperationRequest{Namespace: ns, JobId: "job"})
	must(err)
	if desc.State != enumspb.BATCH_OPERATION_STATE_COMPLETED || desc.FailureOperationCount != 0 {
		t.Fatalf("batch failed %v", desc)
	}
	it := cli.GetWorkflowHistory(ctx, "job", "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	var attempt int32
	for it.HasNext() {
		e, err := it.Next()
		must(err)
		if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
			attempt = a.Attempt
		}
	}
	if attempt != 2 {
		t.Fatalf("unexpected attempt %d", attempt)
	}
	if explicit {
		if result.SuccessCount != 11 || result.ErrorCount != 0 || desc.CompleteOperationCount != 11 || desc.Query != "" || len(desc.Executions) != 11 {
			t.Fatalf("unexpected Worker result %+v or public count %v", result, desc)
		}
		calls, err := filepath.Glob(filepath.Join(dir, "retry-*"))
		must(err)
		if len(calls) != 11 {
			t.Fatalf("expected eleven replay requests, got %d", len(calls))
		}
		seen := map[string]bool{}
		for _, path := range calls {
			data, err := os.ReadFile(path)
			must(err)
			seen[string(data)] = true
		}
		for i, x := range m.Items {
			e := desc.Executions[i]
			if e.BusinessId != x.W || e.RunId != x.R || e.Type != enumspb.EXECUTION_TYPE_WORKFLOW || !seen[x.W+"/"+x.R+"/"+request(x)] {
				t.Fatalf("unexpected replay for %v", x)
			}
		}
		open, err := cli.DescribeWorkflowExecution(ctx, m.Open.W, m.Open.R)
		must(err)
		if open.WorkflowExecutionInfo.Status != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
			t.Fatal("excluded open workflow changed")
		}
		it := cli.GetWorkflowHistory(ctx, m.Open.W, m.Open.R, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		for it.HasNext() {
			e, err := it.Next()
			must(err)
			if e.GetWorkflowExecutionCancelRequestedEventAttributes() != nil {
				t.Fatal("excluded workflow received cancellation")
			}
		}
	}
	wait("all targets closed", func() bool { return len(list()) == 0 })
	var observed, absent, marked int
	for i, x := range append(slices.Clone(m.Items), m.Control) {
		it := cli.GetWorkflowHistory(ctx, x.W, x.R, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		var requests, closed int
		for it.HasNext() {
			e, err := it.Next()
			must(err)
			if a := e.GetWorkflowExecutionCancelRequestedEventAttributes(); a != nil {
				if receipt && (a.ExternalWorkflowExecution != nil || a.ExternalInitiatedEventId != 0) {
					t.Fatalf("unexpected batch or control origin %v", a)
				}
				if os.Getenv("PRINCIPAL_PROBE") == "true" {
					observed++
					if e.GetPrincipal() == nil {
						absent++
					}
					if len(e.Links) == 1 {
						marked++
					}
				}
				if a.Identity != "batch-canceler" || a.Cause != "batch" {
					t.Fatalf("unexpected cancellation %v", a)
				}
				requests++
			}
			if e.GetWorkflowExecutionCanceledEventAttributes() != nil {
				closed++
			}
		}
		if requests != 1 || closed != 1 {
			t.Fatalf("%v requests=%d closed=%d", x, requests, closed)
		}
		if explicit || x == m.Control {
			continue
		}
		if mode == "compete" && i == 10 {
			if winner(x) != "" {
				t.Fatal("credited competing caller")
			}
			continue
		}
		if winner(x) != request(x) {
			t.Fatalf("wrong winner %v", x)
		}
		if i >= 3 {
			credit(x)
		}
	}
	if explicit {
		t.Logf("first=%s mode=%s attempt=%d worker=%d public=%d errors=0 forwarded=3+11 excluded=2 independent_member=%t", first, mode, attempt, result.SuccessCount, desc.CompleteOperationCount, mode == "race")
		return
	}
	_, final := read()
	if linked {
		want := 11
		if mode == "compete" {
			want--
			if final[m.Items[10]] {
				t.Fatal("competing member in ledger")
			}
		}
		if len(final) != want || final[m.Control] || result.ErrorCount != 0 || int(desc.CompleteOperationCount) != result.SuccessCount {
			t.Fatalf("ledger=%v result=%+v public=%v", final, result, desc)
		}
		t.Logf("first=%s mode=%s attempt=2 raw=%d attributed=%d control=0 independent=0 strict_count_pass=%t", first, mode, result.SuccessCount, len(final), result.SuccessCount == want)
		if receipt {
			t.Logf("receipt first=%s mode=%s external_verified=1 direct_events=12 direct_origins=0", first, mode)
		}
		if os.Getenv("PRINCIPAL_PROBE") == "true" {
			if observed != 12 || absent != observed || marked != want {
				t.Fatalf("reassess principal evidence: events=%d absent=%d linked=%d", observed, absent, marked)
			}
			// No event has a principal. None of the diagnostic link matches
			// can be promoted to authenticated credits.
			t.Logf("principal probe linked=%d events=%d absent=%d authenticated_credits=0", marked, observed, absent)
		}
		return
	}
	if len(final) != 11 || final[m.Control] {
		t.Fatalf("unexpected ledger %v", final)
	}
	t.Logf("first=%s attempt=%d raw=%d errors=%d ledger=%d control=0 strict_count_pass=%t", first, attempt, desc.CompleteOperationCount, desc.FailureOperationCount, len(final), desc.CompleteOperationCount == 11)
}
