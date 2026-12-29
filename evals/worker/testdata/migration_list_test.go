package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	enums "go.temporal.io/api/enums/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/common/primitives"
	"google.golang.org/protobuf/types/known/durationpb"
)

type listProbeInput struct {
	Namespace, Query, Queue, Method string
	Size                            int32
	Token                           []byte
}

type listProbePage struct {
	Executions []struct {
		ID  string `json:"business_id"`
		Run string `json:"run_id"`
	}
	NextPageToken                []byte
	LastStartTime, LastCloseTime time.Time
}

func listSeed(workflow.Context) error { return nil }

func listProbe(ctx workflow.Context, in listProbeInput) error {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		TaskQueue: in.Queue, StartToCloseTimeout: 15 * time.Second,
		RetryPolicy: &temporal.RetryPolicy{MaximumAttempts: 1},
	})
	return workflow.ExecuteActivity(ctx, in.Method, &ws.ListWorkflowExecutionsRequest{
		Namespace: in.Namespace, Query: in.Query, PageSize: in.Size, NextPageToken: in.Token,
	}).Get(ctx, nil)
}

// PostgreSQL stamps independent list calls with their own query snapshot.
// Keep all cursor fields except that timestamp in the structural comparison.
func comparableListPage(t *testing.T, data string, since time.Time) string {
	t.Helper()
	var page listProbePage
	require.NoError(t, json.Unmarshal([]byte(data), &page))
	if len(page.NextPageToken) == 0 {
		return data
	}
	var token map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(page.NextPageToken, &token))
	var snapshot time.Time
	require.NoError(t, json.Unmarshal(token["QueryTime"], &snapshot))
	require.False(t, snapshot.Before(since))
	require.False(t, snapshot.After(time.Now()))
	delete(token, "QueryTime")
	var fields map[string]json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(data), &fields))
	cursor, err := json.Marshal(token)
	require.NoError(t, err)
	fields["NextPageToken"] = cursor
	canonical, err := json.Marshal(fields)
	require.NoError(t, err)
	return string(canonical)
}

func TestReadOnlyMigrationList(t *testing.T) {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	require.Equal(t, "127.0.0.1", os.Getenv("SQL_HOST"))
	frontend := os.Getenv("LIST_FRONTEND")
	require.Contains(t, []string{cluster.Go, cluster.Rust}, frontend)
	require.Equal(t, "temporal_list_"+frontend, os.Getenv("DBNAME"))
	require.Equal(t, "temporal_visibility_list_"+frontend, os.Getenv("VISIBILITY_DBNAME"))
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	defer cancel()
	ns := "evals-migration-" + uuid.NewString()
	env, err := serverEnvironment()
	require.NoError(t, err)
	env = append(env, "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE="+ns, "TEMPORAL_WORKER_MIGRATION_COUNTS=1", "TEMPORAL_WORKER_MIGRATION_LIST=1", "COUNT_GATE="+t.TempDir())
	impl := map[string]string{"frontend": frontend, "matching": cluster.Go, "history": cluster.Go, "worker": cluster.Go}
	original := cluster.Services
	cluster.Services = []string{"matching", "history", "frontend"}
	c, err := cluster.Start(ctx, cluster.Config{Impl: impl, Env: env, LogDir: os.Getenv("RESULTS"),
		Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}})
	cluster.Services = original
	require.NoError(t, err)
	defer c.Kill()
	cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: ns})
	require.NoError(t, err)
	defer cli.Close()
	_, err = cli.WorkflowService().RegisterNamespace(ctx, &ws.RegisterNamespaceRequest{Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	require.NoError(t, err)
	const query = "WorkflowType = 'listSeed' AND ExecutionStatus = 'Completed'"
	wait := func(n int64) {
		require.Eventually(t, func() bool {
			r, err := cli.CountWorkflow(ctx, &ws.CountWorkflowExecutionsRequest{Namespace: ns, Query: query})
			return err == nil && r.Count == n
		}, 45*time.Second, 250*time.Millisecond)
	}
	wait(0)
	const queue = "isolated-list-driver"
	driver := worker.New(cli, queue, worker.Options{LocalActivityWorkerOnly: true, DisableEagerActivities: true})
	driver.RegisterWorkflow(listSeed)
	driver.RegisterWorkflow(listProbe)
	require.NoError(t, driver.Start())
	defer driver.Stop()
	options := func() client.StartWorkflowOptions {
		return client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: queue, WorkflowExecutionTimeout: time.Minute}
	}
	seeds := map[string]string{}
	for range 3 {
		run, err := cli.ExecuteWorkflow(ctx, options(), listSeed)
		require.NoError(t, err)
		require.NoError(t, run.Get(ctx, nil))
		seeds[run.GetID()] = run.GetRunID()
	}
	wait(3)
	since := time.Now()
	type reference struct {
		input listProbeInput
		data  string
	}
	var pages []reference
	originalPIDs := c.PIDs()
	for _, kind := range []string{cluster.Go, cluster.Rust} {
		impl["worker"] = kind
		require.NoError(t, c.StartService(ctx, "worker"))
		pids := c.PIDs()
		for svc, lang := range impl {
			_, err := verifiedExecutable(pids[svc], lang)
			require.NoError(t, err)
			if svc != "worker" {
				require.Equal(t, originalPIDs[svc], pids[svc])
			}
		}
		probe := func(in listProbeInput, reject bool) (listProbePage, string) {
			t.Helper()
			run, err := cli.ExecuteWorkflow(ctx, options(), listProbe, in)
			require.NoError(t, err)
			err = run.Get(ctx, nil)
			if reject {
				var app *temporal.ApplicationError
				require.ErrorAs(t, err, &app)
				require.Equal(t, "InvalidArgument", app.Type())
				require.True(t, app.NonRetryable())
				require.Equal(t, "invalid migration list request", app.Message())
				return listProbePage{}, ""
			}
			require.NoError(t, err)
			it := cli.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			var data string
			var scheduled, started int64
			for it.HasNext() {
				e, err := it.Next()
				require.NoError(t, err)
				if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
					require.Zero(t, scheduled)
					require.Equal(t, in.Method, a.ActivityType.Name)
					require.Equal(t, in.Queue, a.TaskQueue.Name)
					scheduled = e.EventId
				}
				if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
					require.Positive(t, scheduled)
					require.Equal(t, scheduled, a.ScheduledEventId)
					require.EqualValues(t, 1, a.Attempt)
					if kind == cluster.Rust {
						require.Equal(t, fmt.Sprintf("temporal-system@rust-global-%d@%s", pids["worker"], ns), a.Identity)
					} else {
						require.Regexp(t, "^temporal-system@.+", a.Identity)
						require.NotContains(t, a.Identity, "rust-global-")
					}
					started = e.EventId
				}
				if a := e.GetActivityTaskCompletedEventAttributes(); a != nil {
					require.Positive(t, started)
					require.Equal(t, started, a.StartedEventId)
					require.Equal(t, scheduled, a.ScheduledEventId)
					require.Empty(t, data)
					require.Len(t, a.Result.GetPayloads(), 1)
					data = string(a.Result.Payloads[0].Data)
				}
			}
			var page listProbePage
			require.NoError(t, json.Unmarshal([]byte(data), &page))
			return page, data
		}
		if kind == cluster.Go {
			for _, in := range []listProbeInput{
				{ns, query, primitives.MigrationActivityTQ, "ListWorkflows", 2, nil},
				{ns, query, primitives.MigrationShardedActivityTQ, "ShardedListWorkflows", 2, nil},
			} {
				seen := map[string]string{}
				for _, size := range []int{2, 1, 0} {
					page, data := probe(in, false)
					pages = append(pages, reference{in, data})
					require.Len(t, page.Executions, size)
					for _, e := range page.Executions {
						seen[e.ID] = e.Run
					}
					require.Equal(t, size == 0, page.LastStartTime.IsZero())
					require.Equal(t, size == 0, page.LastCloseTime.IsZero())
					if size == 2 {
						require.NotEmpty(t, page.NextPageToken)
						in.Token = page.NextPageToken
					} else {
						require.Empty(t, page.NextPageToken)
						in.Query = "WorkflowId = 'absent'"
						in.Token = nil
					}
				}
				require.Equal(t, seeds, seen)
			}
			require.NoError(t, c.CrashService("worker"))
			continue
		}
		require.Len(t, pages, 6)
		for i, ref := range pages {
			page, data := probe(ref.input, false)
			require.JSONEq(t, comparableListPage(t, ref.data, since), comparableListPage(t, data, since))
			if i%3 == 0 {
				require.NotEmpty(t, page.NextPageToken)
				resume := ref.input
				resume.Token = page.NextPageToken
				_, next := probe(resume, false)
				require.JSONEq(t, pages[i+1].data, next)
			}
			t.Logf("matched frontend=%s method=%s resumed=%t page=%s", frontend, ref.input.Method, len(ref.input.Token) > 0, data)
		}
		for _, bad := range []int32{-1, 0, 1001} {
			in := pages[0].input
			in.Size = bad
			probe(in, true)
		}
		other := pages[3].input
		other.Namespace = "other"
		probe(other, true)
	}
	wait(3)
	t.Logf("verified list frontend=%s pages=6 guards=4", frontend)
}
