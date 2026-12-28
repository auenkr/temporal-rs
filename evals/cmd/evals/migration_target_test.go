//go:build migrationpoll

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	"go.temporal.io/sdk/client"
	persist "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/service/worker/migration"
	"google.golang.org/protobuf/proto"
)

const targetMethod = "ShardedDescribeTargetCluster"

var targetCounts = map[string]int32{"evals-migration-west": 32, "evals-migration-zero": 0, "evals-migration-negative": -3}

// Called only after TestMigrationPoll's disposable database guard. No connection
// or replication is enabled. Include invalid counts to exercise persisted metadata.
func seedTargetClusters(t *testing.T, ctx context.Context) {
	t.Helper()
	for i, name := range []string{"evals-migration-west", "evals-migration-zero", "evals-migration-negative"} {
		row := &persist.ClusterMetadata{ClusterName: name, ClusterId: uuid.NewString(), InitialFailoverVersion: int64(i + 2), FailoverVersionIncrement: 10, HistoryShardCount: targetCounts[name]}
		raw, err := proto.Marshal(row)
		if err != nil {
			t.Fatal(err)
		}
		query := fmt.Sprintf("INSERT INTO cluster_metadata_info (metadata_partition,cluster_name,data,data_encoding,version) VALUES (0,'%s',decode('%x','hex'),'Proto3',1)", name, raw)
		cmd := exec.CommandContext(ctx, "psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"), "-d", "temporal_migration_poll", "-c", query)
		cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("seed target %v %s", err, out)
		}
	}
}

func checkTargetCluster(t *testing.T, ctx context.Context, cli client.Client, kind, owner, dir, queue string) {
	t.Helper()
	for _, tc := range []struct{ mode, name string }{
		{"read", "evals-migration-west"}, {"repeat", "evals-migration-west"}, {"missing", "evals-migration-\"absent\n"}, {"empty", ""}, {"zero", "evals-migration-zero"}, {"negative", "evals-migration-negative"},
	} {
		count, ok := targetCounts[tc.name]
		checkTargetRead(t, ctx, targetProbe{cli,kind,owner,dir,queue}, tc.mode, tc.name, count, ok)
	}
}

func checkTargetRead(t *testing.T, ctx context.Context, p targetProbe, mode, name string, count int32, ok bool) {
	t.Helper()
	cli,kind,owner,dir,queue := p.cli,p.kind,p.owner,p.dir,p.queue
	must := func(err error) { t.Helper(); if err != nil { t.Fatal(err) } }
		typ, message := "", ""
		if !ok {
			typ = "TargetClusterNotRegistered"
			message = fmt.Sprintf("target cluster %q not registered in cluster metadata", name)
		} else if count <= 0 {
			typ = "InvalidTargetShardCount"
			message = fmt.Sprintf("target cluster %q has non-positive ShardCount (%d) in cluster metadata", name, count)
		}
		in := routeInput{queue, targetMethod, mode, name}
		run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: routeProbe, WorkflowExecutionTimeout: 45 * time.Second}, routeProbe, in)
		must(err)
		var result migration.MetadataResponse
		err = run.Get(ctx, &result)
		h := &history.History{}
		it := cli.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		for it.HasNext() {
			e, readErr := it.Next()
			must(readErr)
			h.Events = append(h.Events, e)
		}
		raw, marshalErr := proto.Marshal(h)
		must(marshalErr)
		must(os.WriteFile(filepath.Join(dir, kind+"-"+targetMethod+"-"+mode+".pb"), raw, 0600))
		if typ == "" {
			must(err)
			if result.ShardCount != count {
				t.Fatalf("target result %v", result)
			}
		} else if err == nil {
			t.Fatal("expected target failure")
		}
		var scheduled, started int64
		terminal := 0
		for _, e := range h.Events {
			if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
				var request map[string]string
				if scheduled != 0 || a.TaskQueue.Name != queue || a.ActivityType.Name != targetMethod || a.RetryPolicy.MaximumAttempts != 1 || len(a.Input.Payloads) != 1 || json.Unmarshal(a.Input.Payloads[0].Data, &request) != nil || len(request) != 1 || request["TargetClusterName"] != name {
					t.Fatalf("bad target schedule %v", a)
				}
				if _, ok := request["TargetClusterName"]; !ok {
					t.Fatal("missing TargetClusterName")
				}
				scheduled = e.EventId
			}
			if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
				if started != 0 || scheduled == 0 || a.ScheduledEventId != scheduled || a.Attempt != 1 || a.Identity != owner {
					t.Fatalf("bad target start %v", a)
				}
				started = e.EventId
			}
			if a := e.GetActivityTaskCompletedEventAttributes(); a != nil {
				var out map[string]int32
				if typ != "" || started == 0 || a.ScheduledEventId != scheduled || a.StartedEventId != started || a.Identity != owner || len(a.Result.Payloads) != 1 || json.Unmarshal(a.Result.Payloads[0].Data, &out) != nil || len(out) != 1 || out["ShardCount"] != count {
					t.Fatalf("bad target completion %v", a)
				}
				terminal++
			}
			if a := e.GetActivityTaskFailedEventAttributes(); a != nil {
				app := a.Failure.GetApplicationFailureInfo()
				if typ == "" || started == 0 || a.ScheduledEventId != scheduled || a.StartedEventId != started || a.Identity != owner || app.GetType() != typ || !app.GetNonRetryable() || a.Failure.Message != message {
					t.Fatalf("bad target failure %v want %s %s", a, typ, message)
				}
				terminal++
			}
		}
		if terminal != 1 {
			t.Fatalf("target terminals %d", terminal)
		}
		t.Logf("verified target owner=%s mode=%s count=%d type=%s", owner, mode, count, typ)
	}
