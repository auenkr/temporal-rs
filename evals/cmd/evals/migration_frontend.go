package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Capture page one from each live Frontend and resume it on the other.
// Optional History swaps use the Go Frontend for the membership barrier.
func migrationFrontend(ctx context.Context, c *cluster.Cluster) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" ||
		os.Getenv("DBNAME") != "temporal_business_ids" || os.Getenv("VISIBILITY_DBNAME") != "temporal_visibility_business_ids" {
		return fmt.Errorf("migration pagination requires disposable Actions databases")
	}
	ns := "evals-migration-" + uuid.NewString()
	const query = "WorkflowType = 'MigrationSeed'"
	type page struct {
		rows  []migrationTarget
		token []byte
	}
	inflight := os.Getenv("MIGRATION_INFLIGHT") == "true"
	ties := os.Getenv("MIGRATION_TIES") == "true"
	var held heldMigration
	defer held.cancel()
	var first page
	var baseline []migrationTarget
	expected := map[string]string{}
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	for phase, impl := range []string{cluster.Go, cluster.Rust, cluster.Go} {
		if phase > 0 {
			roles := []string{"frontend"}
			if inflight || os.Getenv("MIGRATION_HISTORY") == "true" {
				roles = []string{"history", "frontend"}
				if inflight || os.Getenv("MIGRATION_MATCHING") == "true" {
					roles = []string{"matching", "history", "frontend"}
				}
				if impl == cluster.Go {
					slices.Reverse(roles)
				}
			}
			for _, role := range roles {
				before := c.PIDs()
				swap := c.SwapNamespaceFrontend
				if role == "history" {
					swap = c.SwapHistory
				} else if role == "matching" {
					swap = c.SwapMatching
				}
				if err := swap(ctx, impl); err != nil {
					return fmt.Errorf("migration %s to %s: %w", role, impl, err)
				}
				after := c.PIDs()
				for service, pid := range before {
					if after[service] == 0 || (service == role) != (after[service] != pid) {
						return fmt.Errorf("unexpected process change %v -> %v", before, after)
					}
				}
				if role == "history" {
					fmt.Printf("Migration History handoff to=%s pid=%d->%d\n", impl, before[role], after[role])
				}
			}
		}
		pid := c.PIDs()["frontend"]
		binary := os.Getenv("GO_SERVER")
		if impl == cluster.Rust {
			binary = os.Getenv("NAMESPACE_FRONTEND")
		}
		file, err := os.Stat(binary)
		if err != nil {
			return err
		}
		proc, err := os.Stat(fmt.Sprintf("/proc/%d/exe", pid))
		if err != nil || !os.SameFile(file, proc) {
			return fmt.Errorf("unexpected %s frontend pid %d", impl, pid)
		}
		conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		api := wf.NewWorkflowServiceClient(conn)
		wait := func(filter string, count int64) error {
			deadline := time.Now().Add(45 * time.Second)
			for {
				<-tick.C
				resp, err := api.CountWorkflowExecutions(ctx, &wf.CountWorkflowExecutionsRequest{Namespace: ns, Query: filter})
				if err == nil && resp.Count == count {
					return nil
				}
				if ctx.Err() != nil || time.Now().After(deadline) {
					return fmt.Errorf("%s count %q want %d got %v: %v", impl, filter, count, resp, err)
				}
			}
		}
		if phase == 0 {
			_, err := api.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
			if err != nil {
				return err
			}
			if err := wait(query, 0); err != nil {
				return err
			}
		}
		if inflight {
			if err := conn.Close(); err != nil {
				return err
			}
			if os.Getenv("MIGRATION_CRASH") == "true" || os.Getenv("MIGRATION_LIVE_SQL") == "true" {
				return inflightMigrationPhase(ctx, c, ns, impl, phase, &held)
			}
			if err := inflightMigrationPhase(ctx, c, ns, impl, phase, &held); err != nil {
				return err
			}
			continue
		}
		if phase == 0 {
			if os.Getenv("MIGRATION_COMPLETED") == "true" {
				if err := completedMigrationSeeds(ctx, c, ns, expected); err != nil {
					return err
				}
				if err := wait("", 7); err != nil {
					return err
				}
				if err := wait(query+" AND ExecutionStatus = 'Completed'", 6); err != nil {
					return err
				}
			} else if err := terminatedMigrationSeeds(ctx, c, ns, expected, api, wait, query, ties); err != nil {
				return err
			}
			if ties {
				desc, err := api.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: ns})
				if err != nil {
					return err
				}
				if err := tieMigrationRows(ctx, desc.GetNamespaceInfo().GetId(), expected); err != nil {
					return err
				}
			}
		}
		if err := wait(query, 6); err != nil {
			return err
		}
		list := func(filter string, size int32, token []byte) (page, error) {
			<-tick.C
			call := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false", "caller-name", ns, "caller-type", "preemptable")
			resp, err := api.ListWorkflowExecutions(call, &wf.ListWorkflowExecutionsRequest{Namespace: ns, Query: filter, PageSize: size, NextPageToken: token})
			if err != nil {
				return page{}, err
			}
			p := page{token: resp.NextPageToken}
			for _, row := range resp.Executions {
				if row.Execution == nil || row.StartTime == nil {
					return page{}, fmt.Errorf("missing migration identity or start")
				}
				item := migrationTarget{id: row.Execution.WorkflowId, run: row.Execution.RunId, start: row.StartTime.AsTime().UnixMicro()}
				if row.CloseTime != nil {
					item.close = row.CloseTime.AsTime().UnixMicro()
				}
				p.rows = append(p.rows, item)
			}
			return p, nil
		}
		empty, err := list("WorkflowType = 'MissingSeed'", 1000, nil)
		if err != nil || len(empty.rows) != 0 || len(empty.token) != 0 {
			return fmt.Errorf("%s empty page: %v %v", impl, empty, err)
		}
		finish := func(origin string, p page) error {
			if len(p.rows) != 2 || len(p.token) == 0 {
				return fmt.Errorf("missing %s first page cursor", origin)
			}
			rows := slices.Clone(p.rows)
			for i, size := range []int32{1, 3, 1000} {
				next, err := list(query, size, p.token)
				if err != nil {
					return err
				}
				if len(next.rows) != []int{1, 3, 0}[i] || (len(next.token) == 0) != (i == 2) {
					return fmt.Errorf("unexpected %s page %d: %v", impl, i+2, next)
				}
				rows = append(rows, next.rows...)
				p = next
			}
			seen := map[string]string{}
			for _, row := range rows {
				seen[row.id] = row.run
			}
			if len(rows) != len(expected) || !maps.Equal(seen, expected) {
				return fmt.Errorf("target mismatch: %v want %v", rows, expected)
			}
			if ties {
				for i, row := range rows {
					if row.start != tiedStart.UnixMicro() || row.close != tiedClose.UnixMicro() || (i > 0 && row.run <= rows[i-1].run) {
						return fmt.Errorf("invalid tied migration order or precision: %v", rows)
					}
				}
			}
			if baseline == nil {
				baseline = rows
			}
			if !slices.Equal(rows, baseline) {
				return fmt.Errorf("migration order or timestamps differ: %v want %v", rows, baseline)
			}
			fmt.Printf("Migration gRPC verified %s -> %s pid=%d pages=2,1,3,0 targets=%v\n", origin, impl, pid, rows)
			return nil
		}
		if phase > 0 {
			origin := cluster.Go
			if phase == 2 {
				origin = cluster.Rust
			}
			if err := finish(origin, first); err != nil {
				return err
			}
		}
		if phase < 2 {
			first, err = list(query, 2, nil)
			if err != nil {
				return err
			}
			if err := finish(impl, first); err != nil {
				return err
			}
		}
		if err := captureMigrationPages(ctx, ns, query, phase, baseline); err != nil {
			return err
		}
		if err := migrationWorkflowReplay(ctx, ns, phase, baseline); err != nil {
			return err
		}
		if err := conn.Close(); err != nil {
			return err
		}
	}
	return nil
}

type migrationTarget struct {
	id, run      string
	start, close int64
}

// Compare actual activity output with the independently checked gRPC baseline.
// A checkpoint is the previous completed activity payload, including its cursor.
func captureMigrationPages(ctx context.Context, ns, query string, phase int, baseline []migrationTarget) error {
	dir := filepath.Join(os.Getenv("RESULTS"), "migration-capture", ns)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	type capturedPage struct {
		Executions []struct {
			ID        string `json:"business_id"`
			Run       string `json:"run_id"`
			Archetype uint32 `json:"archetype_id"`
		}
		NextPageToken                []byte
		LastStartTime, LastCloseTime time.Time
	}
	invoke := func(previous, output string, size int32, from, to int) ([]byte, error) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
		input, err := json.Marshal(map[string]any{"Namespace": ns, "Query": query, "Previous": previous, "Output": output, "Size": size})
		if err != nil {
			return nil, err
		}
		cmd := exec.CommandContext(ctx, os.Getenv("LIST_ACTIVITY_BIN"), "-test.run=^TestCapturedMigrationList$", "-test.timeout=20s")
		cmd.Env = append(os.Environ(), "LIST_CAPTURE_DIR="+dir)
		cmd.Stdin = bytes.NewReader(input)
		if log, err := cmd.CombinedOutput(); err != nil {
			return nil, fmt.Errorf("list activity %s: %w: %s", output, err, log)
		}
		data, err := os.ReadFile(filepath.Join(dir, output+".json"))
		if err != nil {
			return nil, err
		}
		var page capturedPage
		if err := json.Unmarshal(data, &page); err != nil {
			return nil, err
		}
		if len(page.Executions) != to-from || (len(page.NextPageToken) > 0) != (to > from) {
			return nil, fmt.Errorf("unexpected activity page %s: %s", output, data)
		}
		var start, close time.Time
		for i, row := range page.Executions {
			want := baseline[from+i]
			if row.ID != want.id || row.Run != want.run || row.Archetype != 0 {
				return nil, fmt.Errorf("activity target mismatch %s index %d: %v want %v", output, i, row, want)
			}
			start = time.UnixMicro(want.start)
			if want.close != 0 {
				close = time.UnixMicro(want.close)
			}
		}
		if !start.Equal(page.LastStartTime) || !close.Equal(page.LastCloseTime) {
			return nil, fmt.Errorf("activity watermark mismatch %s: %s", output, data)
		}
		fmt.Printf("ListWorkflows capture=%s pid=%d rows=%d cursor=%d\n", output, cmd.Process.Pid, len(page.Executions), len(page.NextPageToken))
		return data, nil
	}
	if phase > 0 {
		prefix := []string{"", "go-rust", "rust-go"}[phase]
		// Restart twice from the same saved first page. Only the replay is
		// used for continuation, so the abandoned result cannot inflate totals.
		attempt, err := invoke(prefix+"-first", prefix+"-attempt", 1, 2, 3)
		if err != nil {
			return err
		}
		replay, err := invoke(prefix+"-first", prefix+"-replay", 1, 2, 3)
		if err != nil {
			return err
		}
		if !bytes.Equal(attempt, replay) {
			return fmt.Errorf("%s restart changed the activity payload", prefix)
		}
		if _, err := invoke(prefix+"-replay", prefix+"-last", 3, 3, 6); err != nil {
			return err
		}
		if _, err := invoke(prefix+"-last", prefix+"-end", 1000, 6, 6); err != nil {
			return err
		}
		fmt.Printf("Migration activity verified %s targets=6 restart=identical terminal=empty\n", prefix)
	}
	if phase < 2 {
		prefix := []string{"go-rust", "rust-go"}[phase]
		_, err := invoke("", prefix+"-first", 2, 0, 2)
		return err
	}
	return nil
}

func migrationWorkflowReplay(ctx context.Context, ns string, phase int, baseline []migrationTarget) error {
	var expected []map[string]string
	for _, row := range baseline {
		expected = append(expected, map[string]string{"business_id": row.id, "run_id": row.run})
	}
	type stage struct {
		direction         string
		resume, interrupt bool
	}
	stages := [][]stage{
		{{"go-go", false, false}, {"go-go", true, false}, {"go-go", false, true}, {"go-go", true, true}, {"go-rust", false, false}, {"go-rust", false, true}},
		{{"go-rust", true, true}, {"go-rust", true, false}, {"rust-go", false, false}, {"rust-go", false, true}},
		{{"rust-go", true, true}, {"rust-go", true, false}},
	}
	for _, step := range stages[phase] {
		direction := step.direction
		input, err := json.Marshal(map[string]any{"Namespace": ns, "Direction": direction, "Resume": step.resume, "Interrupt": step.interrupt, "Expected": expected})
		if err != nil {
			return err
		}
		cmd := exec.CommandContext(ctx, os.Getenv("LIST_ACTIVITY_BIN"), "-test.run=^TestMigrationHistoryReplay$", "-test.v", "-test.timeout=80s")
		cmd.Env = append(os.Environ(), "LIST_CAPTURE_DIR="+filepath.Join(os.Getenv("RESULTS"), "migration-capture", ns))
		cmd.Stdin = bytes.NewReader(input)
		log, err := cmd.CombinedOutput()
		fmt.Print(string(log))
		if step.interrupt && !step.resume {
			if cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != 73 {
				return fmt.Errorf("expected page two interruption for %s, got %v", direction, err)
			}
			fmt.Printf("Migration page two interrupted %s pid=%d\n", direction, cmd.Process.Pid)
			continue
		}
		if err != nil {
			return fmt.Errorf("migration history %s phase %d: %w", direction, phase, err)
		}
	}
	return nil
}

var (
	tiedStart = time.Date(2025, 1, 2, 3, 4, 5, 123456000, time.UTC)
	tiedClose = tiedStart.Add(987654 * time.Microsecond)
)

// Tie projection timestamps after the close writes, preserving real History keys.
func tieMigrationRows(ctx context.Context, ns string, expected map[string]string) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("VISIBILITY_DBNAME") != "temporal_visibility_business_ids" {
		return fmt.Errorf("tied migration rows require disposable visibility")
	}
	namespace, err := uuid.Parse(ns)
	if err != nil {
		return err
	}
	var sql strings.Builder
	sql.WriteString("BEGIN;\n")
	for i := 0; i < 6; i++ {
		id := fmt.Sprintf("migration-%d", i)
		run, err := uuid.Parse(expected[id])
		if err != nil {
			return err
		}
		fmt.Fprintf(&sql, `UPDATE executions_visibility SET start_time='%s', execution_time='%s', close_time='%s'
WHERE namespace_id='%s' AND workflow_id='%s' AND run_id='%s' AND workflow_type_name='MigrationSeed' AND close_time IS NOT NULL;
`, tiedStart.Format(time.DateTime+".000000"), tiedStart.Format(time.DateTime+".000000"), tiedClose.Format(time.DateTime+".000000"), namespace, id, run)
	}
	sql.WriteString("COMMIT;\n")
	var cmd *exec.Cmd
	switch os.Getenv("SQL_PORT") {
	case "33306":
		cmd = exec.CommandContext(ctx, "mysql", "--no-defaults", "-h", "127.0.0.1", "-P", "33306", "-u", "root", "temporal_visibility_business_ids")
		cmd.Env = append(os.Environ(), "MYSQL_PWD="+os.Getenv("SQL_PASSWORD"))
	case "5432":
		cmd = exec.CommandContext(ctx, "psql", "-X", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-p", "5432", "-U", "temporal", "temporal_visibility_business_ids")
		cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	default:
		return fmt.Errorf("unexpected migration SQL port")
	}
	cmd.Stdin = strings.NewReader(sql.String())
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("tie visibility timestamps: %w: %s", err, out)
	}
	return nil
}

func terminatedMigrationSeeds(ctx context.Context, c *cluster.Cluster, ns string, expected map[string]string, api wf.WorkflowServiceClient, wait func(string, int64) error, query string, ties bool) error {
	reverse := os.Getenv("MIGRATION_REVERSE") == "true"
	var input, details *commonpb.Payloads
	var identity string
	if reverse {
		identity = "migration-writer-" + ns
		payload := func(label string) *commonpb.Payloads {
			return &commonpb.Payloads{Payloads: []*commonpb.Payload{{Metadata: map[string][]byte{"encoding": []byte("binary/plain")}, Data: []byte(label + "\x00\xff" + ns)}}}
		}
		input, details = payload("start"), payload("terminate")
	}
	// Close the excluded control under Go before Rust writes the selected runs.
	order := []int{0, 1, 2, 3, 4, 5, 6}
	if reverse {
		order = []int{6, 0, 1, 2, 3, 4, 5}
	}
	for _, i := range order {
		if reverse && i == 0 {
			if err := c.SwapHistory(ctx, cluster.Rust); err != nil {
				return err
			}
		}
		id, kind := fmt.Sprintf("migration-%d", i), "MigrationSeed"
		if ties {
			id = fmt.Sprintf("migration-%d", [...]int{5, 1, 4, 2, 0, 3, 6}[i])
		}
		if i == 6 {
			kind = "ExcludedSeed"
		}
		started, err := api.StartWorkflowExecution(ctx, &wf.StartWorkflowExecutionRequest{
			Namespace: ns, WorkflowId: id, RequestId: uuid.NewString(), Input: input, Identity: identity,
			WorkflowType: &commonpb.WorkflowType{Name: kind}, TaskQueue: &taskqueuepb.TaskQueue{Name: "unpolled-migration"},
			WorkflowExecutionTimeout: durationpb.New(10 * time.Minute),
		})
		if err != nil {
			return err
		}
		if i != 6 {
			expected[id] = started.RunId
		} else if !reverse {
			continue
		}
		if ties || i%2 == 0 {
			_, err = api.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: id, RunId: started.RunId}, Reason: "migration fixture", Details: details, Identity: identity})
			if err != nil {
				return err
			}
		}
		if reverse {
			h, err := api.GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{Namespace: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: id, RunId: started.RunId}})
			if err != nil {
				return err
			}
			events := h.GetHistory().GetEvents()
			if len(events) != 3 || len(h.NextPageToken) != 0 || events[1].GetWorkflowTaskScheduledEventAttributes() == nil {
				return fmt.Errorf("unexpected writer history for %s: %v", id, h)
			}
			start, end := events[0].GetWorkflowExecutionStartedEventAttributes(), events[2].GetWorkflowExecutionTerminatedEventAttributes()
			if start.GetWorkflowId() != id || start.GetOriginalExecutionRunId() != started.RunId || start.GetWorkflowType().GetName() != kind || start.GetIdentity() != identity || end.GetIdentity() != identity || end.GetReason() != "migration fixture" || !proto.Equal(start.GetInput(), input) || !proto.Equal(end.GetDetails(), details) {
				return fmt.Errorf("writer payload or identity mismatch for %s: %v", id, h)
			}
			if i != 6 {
				dir := filepath.Join(os.Getenv("RESULTS"), "migration-capture", ns)
				if err := os.MkdirAll(dir, 0700); err != nil {
					return err
				}
				data, err := (proto.MarshalOptions{Deterministic: true}).Marshal(h.History)
				if err != nil {
					return err
				}
				if err := os.WriteFile(filepath.Join(dir, "rust-writer-"+started.RunId+".pb"), data, 0600); err != nil {
					return err
				}
				fmt.Printf("Migration Rust writer verified pid=%d workflow=%s run=%s\n", c.PIDs()["history"], id, started.RunId)
			}
		}
	}
	if err := wait("", 7); err != nil {
		return err
	}
	terminated := 3
	if ties {
		terminated = 6
	}
	if err := wait(query+" AND ExecutionStatus = 'Terminated'", int64(terminated)); err != nil {
		return err
	}
	if reverse {
		if err := c.SwapHistory(ctx, cluster.Go); err != nil {
			return err
		}
	}
	return nil
}

func completedMigrationSeeds(ctx context.Context, c *cluster.Cluster, ns string, expected map[string]string) error {
	dir := filepath.Join(os.Getenv("RESULTS"), "migration-capture", ns)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	matching := os.Getenv("MIGRATION_MATCHING") == "true"
	roles := []string{"frontend", "history"}
	if matching {
		roles = append(roles, "matching")
	}
	for _, writer := range []string{cluster.Go, cluster.Rust} {
		if writer == cluster.Rust {
			if matching {
				if err := c.SwapMatching(ctx, cluster.Rust); err != nil {
					return err
				}
			}
			if err := c.SwapHistory(ctx, cluster.Rust); err != nil {
				return err
			}
			if err := c.SwapNamespaceFrontend(ctx, cluster.Rust); err != nil {
				return err
			}
		}
		pids := c.PIDs()
		binary := os.Getenv("GO_SERVER")
		if writer == cluster.Rust {
			binary = os.Getenv("NAMESPACE_FRONTEND")
		}
		want, err := os.Stat(binary)
		if err != nil {
			return err
		}
		for _, role := range roles {
			actual, err := os.Stat(fmt.Sprintf("/proc/%d/exe", pids[role]))
			if err != nil || !os.SameFile(want, actual) {
				return fmt.Errorf("unexpected %s %s pid %d", writer, role, pids[role])
			}
		}
		fmt.Printf("Migration completed seed writer=%s frontend=%d history=%d matching=%d\n", writer, pids["frontend"], pids["history"], pids["matching"])
		cmd := exec.CommandContext(ctx, os.Getenv("LIST_ACTIVITY_BIN"), "-test.run=^TestCompletedMigrationSeeds$", "-test.v", "-test.timeout=90s")
		cmd.Env = append(os.Environ(), "LIST_CAPTURE_DIR="+dir, "SEED_NAMESPACE="+ns, "SEED_WRITER="+writer)
		out, err := cmd.CombinedOutput()
		fmt.Print(string(out))
		if err != nil {
			return fmt.Errorf("%s completed seeds: %w", writer, err)
		}
	}
	if err := c.SwapNamespaceFrontend(ctx, cluster.Go); err != nil {
		return err
	}
	if err := c.SwapHistory(ctx, cluster.Go); err != nil {
		return err
	}
	if matching {
		if err := c.SwapMatching(ctx, cluster.Go); err != nil {
			return err
		}
	}
	data, err := os.ReadFile(filepath.Join(dir, "completed.json"))
	if err != nil {
		return err
	}
	return json.Unmarshal(data, &expected)
}

// Verify all three owners before polling or releasing a held activity.
func inflightMigrationPhase(ctx context.Context, c *cluster.Cluster, ns, impl string, phase int, held *heldMigration) error {
	dir := filepath.Join(os.Getenv("RESULTS"), "migration-capture", ns)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	binary := os.Getenv("GO_SERVER")
	if impl == cluster.Rust {
		binary = os.Getenv("NAMESPACE_FRONTEND")
	}
	want, err := os.Stat(binary)
	if err != nil {
		return err
	}
	pids := c.PIDs()
	for _, role := range []string{"frontend", "history", "matching"} {
		actual, err := os.Stat(fmt.Sprintf("/proc/%d/exe", pids[role]))
		if err != nil || !os.SameFile(want, actual) {
			return fmt.Errorf("unexpected %s %s pid %d", impl, role, pids[role])
		}
	}
	fmt.Printf("Inflight owner=%s frontend=%d history=%d matching=%d\n", impl, pids["frontend"], pids["history"], pids["matching"])
	loss := os.Getenv("MIGRATION_LOSS") == "true"
	if !loss && os.Getenv("MIGRATION_HEARTBEAT") == "true" {
		return held.phase(ctx, dir, ns, impl, phase)
	}
	stages := [][]string{{"control", "pause-go-rust"}, {"finish-go-rust", "pause-rust-go"}, {"finish-rust-go"}}
	if loss {
		stages[0] = []string{"pause-control", "finish-control", "pause-go-rust"}
	}
	crash := os.Getenv("MIGRATION_CRASH") == "true"
	if crash {
		stages[0] = append(stages[0], "finish-go-rust", "pause-rust-go", "finish-rust-go")
	}
	live := os.Getenv("MIGRATION_LIVE_SQL") == "true"
	if live {
		stages[0] = []string{"pause-control", "finish-control", "fresh-go", "pause-rust", "finish-rust", "fresh-rust"}
	}
	var historyStart string
	var starts []sqlStartObservation
	for _, stage := range stages[phase] {
		if live && strings.HasPrefix(stage, "pause-") {
			if stage == "pause-rust" {
				if err := c.SwapHistory(ctx, cluster.Rust); err != nil {
					return err
				}
				impl = cluster.Rust
				pids["history"] = c.PIDs()["history"]
			}
			var err error
			historyStart, err = historyProcessStart(pids["history"])
			if err != nil {
				return err
			}
		}
		cmd := exec.CommandContext(ctx, os.Getenv("LIST_ACTIVITY_BIN"), "-test.run=^TestCompletedMigrationSeeds$", "-test.v", "-test.timeout=90s")
		cmd.Env = append(os.Environ(), "LIST_CAPTURE_DIR="+dir, "SEED_NAMESPACE="+ns, "SEED_WRITER="+impl, "SEED_STAGE="+stage)
		out, err := cmd.CombinedOutput()
		fmt.Print(string(out))
		if loss && strings.HasPrefix(stage, "pause-") {
			if cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != 74 {
				return fmt.Errorf("expected worker loss at %s: %v", stage, err)
			}
			fmt.Printf("Migration worker lost stage=%s pid=%d\n", stage, cmd.Process.Pid)
			if os.Getenv("MIGRATION_SQL_STARTS") == "true" {
				starts, err = measureSQLStarts(ctx, ns, impl)
				if err != nil {
					return err
				}
			} else if live {
				if err := migrationSQLStep(ctx, "restart"); err != nil {
					return err
				}
			}
			if crash {
				next := cluster.Go
				if stage == "pause-go-rust" {
					next = cluster.Rust
				}
				if err := crashMigrationHistory(ctx, c, impl, next, pids); err != nil {
					return err
				}
				impl = next
			}
			continue
		}
		if err != nil {
			return fmt.Errorf("inflight %s: %w", stage, err)
		}
		if live {
			start, err := historyProcessStart(pids["history"])
			if err != nil || start != historyStart || !maps.Equal(pids, c.PIDs()) {
				return fmt.Errorf("service continuity failed: %v -> %v, History start %s -> %s: %v", pids, c.PIDs(), historyStart, start, err)
			}
			if strings.HasPrefix(stage, "finish-") && starts != nil {
				if err := verifySQLStarts(ctx, ns, impl, starts); err != nil {
					return err
				}
			}
			if !strings.HasPrefix(stage, "fresh-") {
				continue
			}
			if os.Getenv("MIGRATION_SQL_POOL") == "true" {
				if err := poolRound(ctx, impl, "audit", nil, nil, nil, nil); err != nil {
					return err
				}
				if os.Getenv("MIGRATION_SQL_LOCK") == "true" {
					cmd := exec.CommandContext(ctx, "python3", "scripts/migration-sql-restart.py", "audit-locks", impl)
					cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
					if err := cmd.Run(); err != nil {
						return err
					}
				}
				fmt.Printf("SQL pool verified impl=%s capacity=4\n", impl)
			}
			fmt.Printf("Migration live History verified impl=%s pid=%d start_ticks=%s services=%v\n", impl, pids["history"], start, pids)
		}
		if os.Getenv("MIGRATION_SQL_RESTART") == "true" && os.Getenv("MIGRATION_SQL_POOL") != "true" {
			if err := migrationSQLStep(ctx, "verify"); err != nil {
				return err
			}
		}
	}
	return nil
}

// The SDK process owns its token throughout. Only readiness and release markers
// cross the process boundary, after the pending heartbeat has been observed.
type heldMigration struct {
	cmd  *exec.Cmd
	done chan error
	gate string
}

func (h *heldMigration) cancel() {
	if h.cmd != nil {
		_ = h.cmd.Process.Kill()
		<-h.done
	}
}

func (h *heldMigration) phase(ctx context.Context, dir, ns, impl string, phase int) error {
	if phase > 0 {
		if err := os.WriteFile(h.gate+".release", nil, 0600); err != nil {
			return err
		}
		err := <-h.done
		h.cmd = nil
		if err != nil || phase == 2 {
			return err
		}
	}
	for _, stage := range [][]string{{"control", "go-rust"}, {"rust-go"}}[phase] {
		cmd := exec.CommandContext(ctx, os.Getenv("LIST_ACTIVITY_BIN"), "-test.run=^TestCompletedMigrationSeeds$", "-test.v", "-test.timeout=150s")
		cmd.Env = append(os.Environ(), "LIST_CAPTURE_DIR="+dir, "SEED_NAMESPACE="+ns, "SEED_WRITER="+impl, "SEED_STAGE="+stage)
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stdout
		if stage == "control" {
			if err := cmd.Run(); err != nil {
				return err
			}
			continue
		}
		if err := cmd.Start(); err != nil {
			return err
		}
		h.cmd, h.done, h.gate = cmd, make(chan error, 1), filepath.Join(dir, ns+"-"+stage)
		go func() { h.done <- cmd.Wait() }()
		for {
			select {
			case err := <-h.done:
				h.cmd = nil
				return fmt.Errorf("%s exited before heartbeat: %v", stage, err)
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(100 * time.Millisecond):
				if _, err := os.Stat(h.gate + ".ready"); err == nil {
					return nil
				} else if !os.IsNotExist(err) {
					return err
				}
			}
		}
	}
	return nil
}

// CrashService waits for cmd.Wait before removing the process from the cluster.
// Check the OS as well before launching a new owner on the same address.
func crashMigrationHistory(ctx context.Context, c *cluster.Cluster, from, to string, fixed map[string]int) error {
	old := c.PIDs()["history"]
	if old <= 0 || os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("MIGRATION_LOSS") != "true" {
		return fmt.Errorf("expected disposable History after worker loss")
	}
	if err := c.CrashService("history"); err != nil {
		return err
	}
	if _, err := os.Stat(fmt.Sprintf("/proc/%d", old)); !os.IsNotExist(err) || c.PIDs()["history"] != 0 {
		return fmt.Errorf("History exit unconfirmed for pid %d: %v", old, err)
	}
	fmt.Printf("Migration History reaped impl=%s pid=%d\n", from, old)
	if os.Getenv("MIGRATION_SQL_RESTART") == "true" {
		if err := migrationSQLStep(ctx, "restart"); err != nil {
			return err
		}
	}
	if err := c.RecoverHistory(ctx, to); err != nil {
		return err
	}
	after := c.PIDs()
	if after["history"] == old || after["history"] <= 0 {
		return fmt.Errorf("unexpected History replacement %v", after)
	}
	for role, pid := range fixed {
		if role != "history" && after[role] != pid {
			return fmt.Errorf("%s changed during isolated History crash: %v -> %v", role, fixed, after)
		}
	}
	fmt.Printf("Migration History crash recovered %s->%s pid=%d->%d fixed=%v\n", from, to, old, after["history"], after)
	return nil
}

func migrationSQLStep(ctx context.Context, action string) error {
	cmd := exec.CommandContext(ctx, "python3", "scripts/migration-sql-restart.py", action)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	return cmd.Run()
}

// Linux /proc stat field 22 distinguishes PID reuse from process continuity.
func historyProcessStart(pid int) (string, error) {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		return "", err
	}
	fields := strings.Fields(string(data[bytes.LastIndexByte(data, ')')+1:]))
	if len(fields) < 20 || fields[0] == "Z" {
		return "", fmt.Errorf("invalid live History process %d", pid)
	}
	return fields[19], nil
}

type sqlStartObservation struct {
	request *wf.StartWorkflowExecutionRequest
	runs    []string
}

func (o *sqlStartObservation) attempt(ctx context.Context, client wf.WorkflowServiceClient, impl, phase string, budget time.Duration) error {
	call, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	start := time.Now()
	resp, err := client.StartWorkflowExecution(call, o.request)
	fmt.Printf("SQL start RPC impl=%s phase=%s workflow=%s request=%s code=%s ms=%d run=%s start_us=%d budget_ms=%d ctx=%v\n", impl, phase, o.request.WorkflowId, o.request.RequestId, status.Code(err), time.Since(start).Milliseconds(), resp.GetRunId(), start.UnixMicro(), budget.Milliseconds(), call.Err())
	if err == nil {
		o.runs = append(o.runs, resp.GetRunId())
	}
	return err
}

func measureSQLStarts(ctx context.Context, ns, impl string) ([]sqlStartObservation, error) {
	count := 3
	options := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry()}
	var sent chan string
	if os.Getenv("MIGRATION_SQL_MIXED") == "true" {
		count = 72
		sent = make(chan string, count)
		options = append(options, grpc.WithStatsHandler(poolSends{sent: sent}))
	}
	conn, err := grpc.NewClient(cluster.FrontendAddress, options...)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	observations := make([]sqlStartObservation, count)
	for i := range observations {
		id := uuid.NewString()
		observations[i].request = &wf.StartWorkflowExecutionRequest{
			Namespace: ns, WorkflowId: "sql-start-" + uuid.NewString(), RequestId: id, Identity: "sql-outage-probe",
			WorkflowType: &commonpb.WorkflowType{Name: "OutageSeed"}, TaskQueue: &taskqueuepb.TaskQueue{Name: ns + "-sql-start-" + impl},
			Input: &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte("\x00" + id)}}}, WorkflowExecutionTimeout: durationpb.New(10 * time.Minute),
		}
	}
	if os.Getenv("MIGRATION_SQL_POOL") == "true" {
		client := wf.NewWorkflowServiceClient(conn)
		if sent != nil {
			for i := range 6 {
				wave := observations[i*12 : (i+1)*12]
				if err := poolRound(ctx, impl, fmt.Sprintf("wave%d", i), client, nil, wave, sent); err != nil {
					return nil, err
				}
			}
			return observations, nil
		}
		rounds := []string{"early", "late", "reuse"}
		if os.Getenv("MIGRATION_SQL_HANDSHAKE") == "true" || os.Getenv("MIGRATION_SQL_LOCK") == "true" {
			rounds = handshakeRounds
		}
		for i, round := range rounds {
			if err := poolRound(ctx, impl, round, client, &observations[i], nil, nil); err != nil {
				return nil, err
			}
		}
		return observations, nil
	}
	if err := migrationSQLStep(ctx, "stop"); err != nil {
		return nil, err
	}
	// Every outage result, including a deadline, must be reconciled after recovery.
	for i := range observations[:2] {
		budget := 800 * time.Millisecond
		if i == 1 && os.Getenv("MIGRATION_SQL_TRACE") == "true" {
			budget = 5 * time.Second
		}
		observations[i].attempt(ctx, wf.NewWorkflowServiceClient(conn), impl, "down", budget)
	}
	restarted := make(chan error, 1)
	go func() { restarted <- migrationSQLStep(ctx, "start") }()
	observations[2].attempt(ctx, wf.NewWorkflowServiceClient(conn), impl, "restart-window", 800*time.Millisecond)
	if err := <-restarted; err != nil {
		return nil, err
	}
	for i := range observations {
		observations[i].attempt(ctx, wf.NewWorkflowServiceClient(conn), impl, "readable", 800*time.Millisecond)
	}
	return observations, nil
}

func verifySQLStarts(ctx context.Context, ns, impl string, observations []sqlStartObservation) error {
	ctx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer conn.Close()
	client := wf.NewWorkflowServiceClient(conn)
	expected := map[string]string{}
	for _, o := range observations {
		r := o.request
		for tries := 1; ; tries++ {
			err := o.attempt(ctx, client, impl, "recover", 3*time.Second)
			if err == nil {
				break
			}
			if tries == 4 || ctx.Err() != nil {
				return err
			}
			time.Sleep(250 * time.Millisecond)
		}
		if err := o.attempt(ctx, client, impl, "replay", 3*time.Second); err != nil {
			return err
		}
		run := o.runs[0]
		for _, got := range o.runs {
			if got != run || run == "" {
				return fmt.Errorf("inconsistent runs for %s: %v", r.RequestId, o.runs)
			}
		}
		execution := &commonpb.WorkflowExecution{WorkflowId: r.WorkflowId, RunId: run}
		read := func(n int) (*historypb.History, error) {
			res, err := client.GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{Namespace: ns, Execution: execution})
			if err != nil {
				return nil, err
			}
			if len(res.GetNextPageToken()) != 0 || len(res.GetHistory().GetEvents()) != n {
				return nil, fmt.Errorf("expected %d events for %s: %v", n, run, res)
			}
			for i, event := range res.History.Events {
				if event.EventId != int64(i+1) {
					return nil, fmt.Errorf("unexpected event ID for %s: %v", run, event)
				}
			}
			return res.History, nil
		}
		open, err := read(2)
		if err != nil {
			return err
		}
		a := open.Events[0].GetWorkflowExecutionStartedEventAttributes()
		b := open.Events[1].GetWorkflowTaskScheduledEventAttributes()
		if a.GetOriginalExecutionRunId() != run || a.GetIdentity() != r.Identity || !proto.Equal(a.GetInput(), r.Input) || !proto.Equal(a.GetWorkflowType(), r.WorkflowType) || a.GetTaskQueue().GetName() != r.TaskQueue.Name || b.GetTaskQueue().GetName() != r.TaskQueue.Name {
			return fmt.Errorf("unexpected start history for %s: %v", run, open)
		}
		const reason = "SQL recovery verified"
		if _, err := client.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: execution, Reason: reason, Identity: r.Identity}); err != nil {
			return err
		}
		closed, err := read(3)
		if err != nil {
			return err
		}
		end := closed.Events[2].GetWorkflowExecutionTerminatedEventAttributes()
		if !proto.Equal(open.Events[0], closed.Events[0]) || !proto.Equal(open.Events[1], closed.Events[1]) || end.GetReason() != reason || end.GetIdentity() != r.Identity {
			return fmt.Errorf("unexpected closed history for %s: %v", run, closed)
		}
		again, err := read(3)
		if err != nil || !proto.Equal(closed, again) {
			return fmt.Errorf("history reread failed for %s: %v", run, err)
		}
		expected[r.WorkflowId] = run
		fmt.Printf("SQL start durable impl=%s request=%s run=%s events=3\n", impl, r.RequestId, run)
	}
	data, err := json.Marshal(expected)
	if err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, "python3", "scripts/migration-sql-restart.py", "starts")
	cmd.Stdin, cmd.Stdout, cmd.Stderr = bytes.NewReader(data), os.Stdout, os.Stderr
	return cmd.Run()
}

// The History-only overlay holds actual connections. Release is synchronized
// with the blocked transaction or the client result, independent of SQL speed.
func poolRound(ctx context.Context, impl, round string, client wf.WorkflowServiceClient, o *sqlStartObservation, wave []sqlStartObservation, sent <-chan string) error {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	base := filepath.Join(os.Getenv("RESULTS"), "namespace-logs", "pool-"+impl, round)
	signal := func(s string) error { return os.WriteFile(base+s, nil, 0600) }
	wait := func(s string) error {
		tick := time.NewTicker(5 * time.Millisecond)
		defer tick.Stop()
		for {
			if _, err := os.Stat(base + s); err == nil {
				return nil
			} else if !os.IsNotExist(err) {
				return err
			}
			select {
			case <-ctx.Done():
				return fmt.Errorf("pool marker %s%s: %w", base, s, ctx.Err())
			case <-tick.C:
			}
		}
	}
	if o != nil && os.Getenv("MIGRATION_SQL_LOCK") == "true" {
		return lockStart(ctx, impl, round, client, o, signal, wait)
	}
	if err := signal(".hold"); err != nil {
		return err
	}
	defer signal(".release")
	if wave != nil {
		defer signal(".one")
	}
	if err := wait(".held"); err != nil {
		return err
	}
	if o != nil && os.Getenv("MIGRATION_SQL_HANDSHAKE") == "true" {
		return handshakeStart(ctx, impl, round, client, o, signal, wait)
	}
	if wave != nil {
		if err := contendPool(ctx, impl, round, client, wave, sent, signal, wait); err != nil {
			return err
		}
	}
	result := make(chan error, 1)
	if o != nil {
		budget := 5 * time.Second
		if round == "late" {
			budget = 800 * time.Millisecond
		}
		go func() { result <- o.attempt(ctx, client, impl, round, budget) }()
		if err := wait(".waiting"); err != nil {
			return err
		}
		if round == "late" {
			if err := <-result; status.Code(err) != codes.DeadlineExceeded {
				return fmt.Errorf("expected deadline before pool release, got %v", err)
			}
		} else {
			select {
			case err := <-result:
				return fmt.Errorf("start returned before pool release: %v", err)
			default:
			}
		}
	}
	if err := signal(".release"); err != nil {
		return err
	}
	if err := wait(".done"); err != nil {
		return err
	}
	if o != nil {
		if round == "late" {
			return o.attempt(ctx, client, impl, "late-replay", 5*time.Second)
		}
		return <-result
	}
	return nil
}

// Count distinct outbound messages before canceling any client. The pool
// marker independently establishes contention in the History process.
type poolSends struct{ sent chan<- string }

func (poolSends) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context   { return ctx }
func (poolSends) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (poolSends) HandleConn(context.Context, stats.ConnStats)                       {}
func (s poolSends) HandleRPC(_ context.Context, event stats.RPCStats) {
	if out, ok := event.(*stats.OutPayload); ok {
		if req, ok := out.Payload.(*wf.StartWorkflowExecutionRequest); ok {
			s.sent <- req.RequestId
		}
	}
}

func contendPool(ctx context.Context, impl, round string, client wf.WorkflowServiceClient, wave []sqlStartObservation, sent <-chan string, signal, wait func(string) error) error {
	cancelCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	pending := map[string]bool{}
	short, canceled, long := make(chan error, 3), make(chan error, 3), make(chan error, 6)
	for i := range wave {
		o := &wave[i]
		pending[o.request.RequestId] = true
		switch i % 4 {
		case 0:
			go func() { short <- o.attempt(ctx, client, impl, round+"-short", 400*time.Millisecond) }()
		case 1:
			go func() { canceled <- o.attempt(cancelCtx, client, impl, round+"-cancel", 6*time.Second) }()
		default:
			go func() { long <- o.attempt(ctx, client, impl, round+"-long", 6*time.Second) }()
		}
	}
	for len(pending) > 0 {
		select {
		case id := <-sent:
			delete(pending, id)
		case <-ctx.Done():
			return fmt.Errorf("%s missed outbound messages: %v", round, pending)
		}
	}
	if err := wait(".waiting"); err != nil {
		return err
	}
	for range 3 {
		if err := <-short; status.Code(err) != codes.DeadlineExceeded {
			return fmt.Errorf("%s short call while held: %v", round, err)
		}
	}
	cancel()
	for range 3 {
		if err := <-canceled; status.Code(err) != codes.Canceled {
			return fmt.Errorf("%s canceled call while held: %v", round, err)
		}
	}
	select {
	case err := <-long:
		return fmt.Errorf("%s long call returned before release: %v", round, err)
	default:
	}
	if err := signal(".one"); err != nil {
		return err
	}
	for range 6 {
		if err := <-long; err != nil {
			return fmt.Errorf("%s long waiter: %w", round, err)
		}
	}
	return nil
}

// An independent transaction locks one fixture row. The observer confirms
// the server-side wait before the RPC is allowed to finish or be canceled.
func lockStart(ctx context.Context, impl, round string, client wf.WorkflowServiceClient, o *sqlStartObservation, signal, wait func(string) error) error {
	holder := exec.CommandContext(ctx, "python3", "scripts/migration-sql-restart.py", "lock", impl, round)
	holder.Stdout, holder.Stderr = os.Stdout, os.Stderr
	if err := holder.Start(); err != nil {
		return err
	}
	defer func() {
		if holder.ProcessState == nil {
			_ = signal(".release")
			_ = holder.Wait()
		}
	}()
	if err := wait(".held"); err != nil {
		return err
	}
	call, cancel := context.WithCancel(ctx)
	defer cancel()
	budget := 5 * time.Second
	native := os.Getenv("MIGRATION_SQL_NATIVE") == "true"
	if native {
		budget = 6 * time.Second
	} else if round == "expire" {
		budget = 800 * time.Millisecond
	}
	result := make(chan error, 1)
	go func() { result <- o.attempt(call, client, impl, "lock-"+round, budget) }()
	if err := wait(".waiting"); err != nil {
		return err
	}
	select {
	case err := <-result:
		return fmt.Errorf("%s returned before lock wait was observed: %v", round, err)
	default:
	}
	if native {
		if err := <-result; err != nil {
			return fmt.Errorf("native lock start: %w", err)
		}
	} else if round == "cancel" {
		cancel()
		if err := <-result; status.Code(err) != codes.Canceled {
			return fmt.Errorf("expected canceled RPC: %v", err)
		}
	} else if round == "expire" {
		if err := <-result; status.Code(err) != codes.DeadlineExceeded {
			return fmt.Errorf("expected expired RPC: %v", err)
		}
	}
	if err := signal(".release"); err != nil {
		return err
	}
	if err := holder.Wait(); err != nil {
		return err
	}
	if native {
		return nil
	}
	if round == "resume" {
		return <-result
	}
	return o.attempt(ctx, client, impl, "lock-"+round+"-retry", 5*time.Second)
}
