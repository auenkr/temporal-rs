// Overlay into cmd/evals. SQL ListConcreteExecutions is unsupported on both sides.
// Page only unique fixture IDs and use each implementation's real point reads.
package main

import (
	"context"
	dbsql "database/sql"
	"errors"
	"fmt"
	"github.com/google/uuid"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	pb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/common/persistence/sql"
	"go.temporal.io/server/common/resolver"
	"go.temporal.io/server/service/worker/scanner/executions"
	"google.golang.org/protobuf/types/known/timestamppb"
	"net"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"
)

func executionRead(ctx context.Context, t *testing.T, cli client.Client, ns string, command func(string, ...string) *exec.Cmd) {
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const database = "temporal_scanner_eval"
	plugin := os.Getenv("SQL_PLUGIN")
	port, err := strconv.ParseUint(os.Getenv("SQL_PORT"), 10, 16)
	must(err)
	if os.Getenv("DBNAME") != database || os.Getenv("SQL_HOST") != "127.0.0.1" || port == 0 || (plugin != "postgres12" && plugin != "mysql8") || !strings.HasPrefix(ns, "evals-") || os.Getenv("SCENARIO") != "execution-read" {
		t.Fatal("disposable execution fixture required")
	}
	address := net.JoinHostPort("127.0.0.1", os.Getenv("SQL_PORT"))
	user, password := os.Getenv("SQL_USER"), os.Getenv("SQL_PASSWORD")
	driver, dsn := "pgx", fmt.Sprintf("postgres://%s:%s@%s/%s", user, password, address, database)
	query := "SELECT shard_id, workflow_id, run_id FROM executions WHERE namespace_id=$1 AND workflow_id>$2 ORDER BY workflow_id LIMIT 3"
	if plugin == "mysql8" {
		driver, dsn = "mysql", fmt.Sprintf("%s:%s@tcp(%s)/%s", user, password, address, database)
		query = strings.NewReplacer("$1", "?", "$2", "?").Replace(query)
	}
	db, err := dbsql.Open(driver, dsn)
	must(err)
	defer db.Close()
	factory := sql.NewFactory(config.SQL{PluginName: plugin, DatabaseName: database, User: user, Password: password, ConnectAddr: address, ConnectProtocol: "tcp", MaxConns: 5, MaxIdleConns: 5}, resolver.NewNoopResolver(), "active", log.NewNoopLogger(), metrics.NoopMetricsHandler, serialization.NewSerializer())
	defer factory.Close()
	store, err := factory.NewExecutionStore()
	must(err)
	manager := persistence.NewExecutionManager(store, serialization.NewSerializer(), nil, log.NewNoopLogger(), func() int { return 4 << 20 }, func() bool { return false })
	defer manager.Close()
	_, err = manager.ListConcreteExecutions(ctx, &persistence.ListConcreteExecutionsRequest{ShardID: 1, PageSize: 3})
	var unsupported *serviceerror.Unimplemented
	if !errors.As(err, &unsupported) {
		t.Fatalf("unexpected SQL list result %v", err)
	}
	desc, err := cli.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: ns})
	must(err)
	nsid := desc.NamespaceInfo.Id
	raw := uuid.MustParse(nsid)
	cases := []string{"clean", "bounds", "empty", "invalid", "missing", "expired", "buffer", "clean"}
	runs := map[string]string{}
	for i, kind := range cases {
		id := fmt.Sprintf("execution-read-%02d", i)
		r, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: "eval-unpolled"}, "fixture")
		must(err)
		runs[id] = r.GetRunID()
		if kind == "expired" || kind == "missing" || kind == "buffer" || i == 7 {
			must(cli.TerminateWorkflow(ctx, id, r.GetRunID(), "fixture"))
		}
	}
	type key struct {
		shard   int32
		id, run string
	}
	page := func(after string) []key {
		rows, err := db.QueryContext(ctx, query, raw[:], after)
		must(err)
		defer rows.Close()
		var keys []key
		for rows.Next() {
			var k key
			var b []byte
			must(rows.Scan(&k.shard, &k.id, &b))
			u, err := uuid.FromBytes(b)
			must(err)
			k.run = u.String()
			if runs[k.id] != k.run {
				t.Fatalf("unexpected execution %+v", k)
			}
			keys = append(keys, k)
		}
		must(rows.Err())
		return keys
	}
	check := func(k key, kind, side string) string {
		hours := 48
		if kind == "buffer" {
			hours = 25
		}
		if side == "rust" {
			out, err := command(ns, "--execution-read", fmt.Sprint(k.shard), nsid, k.id, k.run, kind, fmt.Sprint(hours)).Output()
			must(err)
			return strings.TrimSpace(string(out))
		}
		response, err := manager.GetWorkflowExecution(ctx, &persistence.GetWorkflowExecutionRequest{ShardID: k.shard, NamespaceID: nsid, WorkflowID: k.id, RunID: k.run})
		must(err)
		s := response.State
		v := s.ExecutionInfo.VersionHistories
		h := v.Histories[v.CurrentVersionHistoryIndex]
		last := h.Items[len(h.Items)-1].EventId
		switch kind {
		case "bounds":
			s.ActivityInfos = map[int64]*pb.ActivityInfo{}
			s.TimerInfos = map[string]*pb.TimerInfo{}
			s.ChildExecutionInfos = map[int64]*pb.ChildExecutionInfo{}
			s.RequestCancelInfos = map[int64]*pb.RequestCancelInfo{}
			s.SignalInfos = map[int64]*pb.SignalInfo{}
			for _, id := range []int64{0, 1, last, last + 1} {
				s.ActivityInfos[id] = &pb.ActivityInfo{}
				s.TimerInfos[fmt.Sprint(id)] = &pb.TimerInfo{StartedEventId: id}
				s.ChildExecutionInfos[id] = &pb.ChildExecutionInfo{}
				s.RequestCancelInfos[id] = &pb.RequestCancelInfo{}
				s.SignalInfos[id] = &pb.SignalInfo{}
			}
		case "empty":
			h.Items = nil
			s.SignalInfos = map[int64]*pb.SignalInfo{0: {}}
		case "invalid":
			v.CurrentVersionHistoryIndex = 99
		case "missing":
			s.ExecutionInfo.LastUpdateTime = nil
		case "expired", "buffer":
			s.ExecutionInfo.LastUpdateTime = timestamppb.New(time.Now().Add(-time.Duration(hours) * time.Hour))
			s.SignalInfos = map[int64]*pb.SignalInfo{0: {}}
		}
		tags, err := executions.ValidateForEval(ctx, s)
		if err != nil {
			switch err.Error() {
			case "version histories index is out of range.":
				return "invalid version history"
			case "Cannot get last update time from a closed workflow":
				return "missing last update"
			}
			t.Fatal(err)
		}
		return strings.Join(tags, ",")
	}
	var baseline []string
	for _, owners := range [][]string{{"go", "go", "go"}, {"rust", "rust", "rust"}, {"go", "rust", "go"}, {"rust", "go", "rust"}} {
		after := ""
		i := 0
		for p, side := range owners {
			keys := page(after)
			if len(keys) != min(3, len(cases)-i) {
				t.Fatalf("bad page %d: %+v", p, keys)
			}
			if p == 1 {
				interrupted := check(keys[0], cases[i], owners[0])
				keys = page(after)
				if check(keys[0], cases[i], side) != interrupted {
					t.Fatal("restart changed first result")
				}
			}
			for _, k := range keys {
				if k.id != fmt.Sprintf("execution-read-%02d", i) {
					t.Fatal("cursor skipped or repeated", k)
				}
				got := check(k, cases[i], side)
				if len(baseline) == i {
					baseline = append(baseline, got)
					t.Log(cases[i], got)
				} else if baseline[i] != got {
					t.Fatalf("%s %s: got %q want %q", side, cases[i], got, baseline[i])
				}
				i++
			}
			after = keys[len(keys)-1].id
		}
		if i != len(cases) || len(page(after)) != 0 {
			t.Fatal("incomplete scan")
		}
		t.Log("completed pages 3/3/2 with interrupted second page", owners)
	}
	if baseline[0] != "" || strings.Count(baseline[1], "mutable_state_validator_") != 10 || baseline[2] != "" || baseline[3] != "invalid version history" || baseline[4] != "missing last update" || baseline[5] != "mutable_state_validator_retention" || baseline[6] != "mutable_state_validator_signal" || baseline[7] != "" {
		t.Fatal("unexpected pinned Go outcomes", baseline)
	}
}
