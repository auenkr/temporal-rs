package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/dgryski/go-farm"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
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
		ID        string `json:"business_id"`
		Run       string `json:"run_id"`
		Archetype uint32 `json:"archetype_id"`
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
	if in.Method == "CountWorkflow" || in.Method == "ShardedCountWorkflow" {
		return workflow.ExecuteActivity(ctx, in.Method, &ws.CountWorkflowExecutionsRequest{
			Namespace: in.Namespace, Query: in.Query,
		}).Get(ctx, nil)
	}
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
	for _, entry := range env {
		require.False(t, strings.HasPrefix(entry, "TEMPORAL_WORKER_MIGRATION_COUNTS="))
	}
	env = append(env, "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE="+ns, "TEMPORAL_WORKER_MIGRATION_LIST=1")
	history := os.Getenv("LIST_HISTORY")
	if history == "" {
		history = cluster.Go
	}
	require.Contains(t, []string{cluster.Go, cluster.Rust}, history)
	if os.Getenv("LIST_VISIBILITY_PREACK") == "1" || os.Getenv("LIST_PAUSED_PREACK") == "1" {
		if os.Getenv("LIST_PAUSED_PREACK") == "1" {
			require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
			require.Equal(t, "scheduler", os.Getenv("LIST_CHASM"))
			require.Equal(t, "1", os.Getenv("LIST_HISTORY_SWAP"))
			require.Equal(t, "1", os.Getenv("LIST_PAUSED_CRASH"))
			require.Empty(t, os.Getenv("LIST_PAUSED_PENDING"))
		} else {
			require.Equal(t, "1", os.Getenv("LIST_PENDING_TERMINAL"))
		}
		dir, err := os.MkdirTemp(os.Getenv("RESULTS"), "preack-")
		require.NoError(t, err)
		t.Setenv("EVAL_VISIBILITY_ACK_DIR", dir)
		env = append(env, "EVAL_VISIBILITY_ACK_DIR="+dir, "EVAL_VISIBILITY_SOURCE="+history)
	}
	impl := map[string]string{"frontend": frontend, "matching": cluster.Go, "history": history, "worker": cluster.Go}
	t.Logf("listing frontend=%s history=%s matching=%s", frontend, history, cluster.Go)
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
	chasmKind := os.Getenv("LIST_CHASM")
	require.Contains(t, []string{"", "activity", "scheduler"}, chasmKind)
	query := "WorkflowType = 'listSeed' AND ExecutionStatus = 'Completed'"
	var archetype uint32
	if chasmKind != "" {
		archetype = farm.Fingerprint32([]byte(chasmKind + "." + chasmKind))
		query = fmt.Sprintf("TemporalNamespaceDivision = '%d'", archetype)
	}
	wait := func(n int64) {
		require.EventuallyWithT(t, func(check *assert.CollectT) {
			r, err := cli.CountWorkflow(ctx, &ws.CountWorkflowExecutionsRequest{Namespace: ns, Query: query})
			require.NoError(check, err)
			require.Equal(check, n, r.Count, "%s", query)
		}, 45*time.Second, 250*time.Millisecond)
	}
	wait(0)
	if chasmKind == "scheduler" && os.Getenv("LIST_PAUSED_HOUR") == "1" {
		checkPausedHour(t, ctx, c, cli.WorkflowService(), ns, frontend, history, wait)
		return
	}
	if chasmKind == "scheduler" && os.Getenv("LIST_HISTORY_SWAP") == "1" {
		checkPausedHandoff(t, ctx, c, cli.WorkflowService(), ns, frontend, history, wait)
		return
	}
	if chasmKind == "activity" && (os.Getenv("LIST_PREPUBLICATION") == "1" || os.Getenv("LIST_PENDING_TERMINAL") == "1") {
		checkPendingVisibility(t, ctx, c, cli.WorkflowService(), ns, frontend, history, wait)
		return
	}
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
	if chasmKind != "" {
		seeds = seedListChasm(t, ctx, cli.WorkflowService(), ns, chasmKind)
	} else {
		for range 3 {
			run, err := cli.ExecuteWorkflow(ctx, options(), listSeed)
			require.NoError(t, err)
			require.NoError(t, run.Get(ctx, nil))
			seeds[run.GetID()] = run.GetRunID()
		}
	}
	wait(3)
	if chasmKind == "activity" && os.Getenv("LIST_HISTORY_SWAP") == "1" {
		target := cluster.Rust
		if history == cluster.Rust {
			target = cluster.Go
		}
		before := c.PIDs()
		for _, svc := range []string{"history", "frontend", "matching"} {
			_, err := verifiedExecutable(before[svc], impl[svc])
			require.NoError(t, err)
		}
		checkListActivityLifecycle(t, ctx, cli.WorkflowService(), ns, seeds, func() {
			require.NoError(t, c.SwapHistory(ctx, target))
			after := c.PIDs()
			require.NotEqual(t, before["history"], after["history"])
			for _, svc := range []string{"frontend", "matching"} {
				require.Equal(t, before[svc], after[svc])
			}
		})
		wait(6)
		desc, err := cli.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: ns})
		require.NoError(t, err)
		require.Equal(t, enums.NAMESPACE_STATE_REGISTERED, desc.NamespaceInfo.State)
		for id, run := range seeds {
			require.Equal(t, run, listChasmRoot(t, ctx, desc.NamespaceInfo.Id, id))
		}
		t.Logf("verified visibility handoff frontend=%s from=%s to=%s roots=6", frontend, history, target)
		return
	}
	if chasmKind == "activity" && os.Getenv("LIST_LIFECYCLE_ONLY") == "1" {
		require.Equal(t, cluster.Go, history)
		checkListActivityLifecycle(t, ctx, cli.WorkflowService(), ns, seeds, nil)
		return
	}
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
			// Pace both Frontends below the namespace visibility limit,
			// leaving room for the driver's readiness checks.
			time.Sleep(200 * time.Millisecond)
			run, err := cli.ExecuteWorkflow(ctx, options(), listProbe, in)
			require.NoError(t, err)
			err = run.Get(ctx, nil)
			count := in.Method == "CountWorkflow" || in.Method == "ShardedCountWorkflow"
			if count {
				var app *temporal.ApplicationError
				require.ErrorAs(t, err, &app)
				require.Equal(t, "ActivityNotRegisteredError", app.Type())
				prefix := "unable to find activity type: " + in.Method + ". Supported types: "
				require.True(t, strings.HasPrefix(app.Message(), prefix), app.Message())
				supported := strings.TrimPrefix(app.Message(), prefix)
				require.NotContains(t, supported, "CountWorkflow")
				require.Contains(t, supported, strings.Replace(in.Method, "CountWorkflow", "ListWorkflows", 1))
			} else if reject {
				var app *temporal.ApplicationError
				require.ErrorAs(t, err, &app)
				require.Equal(t, "InvalidArgument", app.Type())
				require.True(t, app.NonRetryable())
				require.Equal(t, "invalid migration list request", app.Message())
				return listProbePage{}, ""
			} else {
				require.NoError(t, err)
			}
			it := cli.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			var data string
			var scheduled, started, failed int64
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
					require.False(t, count)
					require.Positive(t, started)
					require.Equal(t, started, a.StartedEventId)
					require.Equal(t, scheduled, a.ScheduledEventId)
					require.Empty(t, data)
					require.Len(t, a.Result.GetPayloads(), 1)
					data = string(a.Result.Payloads[0].Data)
				}
				if a := e.GetActivityTaskFailedEventAttributes(); a != nil {
					require.True(t, count)
					require.Zero(t, failed)
					require.Positive(t, started)
					require.Equal(t, started, a.StartedEventId)
					require.Equal(t, scheduled, a.ScheduledEventId)
					require.Equal(t, "ActivityNotRegisteredError", a.Failure.GetApplicationFailureInfo().GetType())
					failed = e.EventId
				}
			}
			if count {
				require.Positive(t, failed)
				t.Logf("unregistered frontend=%s queue=%s method=%s", frontend, in.Queue, in.Method)
				return listProbePage{}, ""
			}
			var page listProbePage
			require.NoError(t, json.Unmarshal([]byte(data), &page))
			return page, data
		}
		if kind == cluster.Go {
			for _, in := range []listProbeInput{
				{ns, query, primitives.MigrationActivityTQ, "ListWorkflows", 2, nil},
				{ns, query, primitives.MigrationShardedActivityTQ, "ShardedListWorkflows", 2, nil},
				{ns, query, primitives.DefaultWorkerTaskQueue, "ListWorkflows", 2, nil},
				{ns, query, primitives.DefaultWorkerTaskQueue, "ShardedListWorkflows", 2, nil},
			} {
				seen := map[string]string{}
				for _, size := range []int{2, 1, 0} {
					page, data := probe(in, false)
					pages = append(pages, reference{in, data})
					require.Len(t, page.Executions, size)
					for _, e := range page.Executions {
						require.Equal(t, archetype, e.Archetype)
						seen[e.ID] = e.Run
					}
					require.Equal(t, size == 0, page.LastStartTime.IsZero())
					require.Equal(t, size == 0 || archetype != 0, page.LastCloseTime.IsZero())
					if size == 2 {
						require.NotEmpty(t, page.NextPageToken)
						in.Token = page.NextPageToken
					} else {
						require.Empty(t, page.NextPageToken)
						in.Query = query + " AND WorkflowId = 'absent'"
						in.Token = nil
					}
				}
				require.Equal(t, seeds, seen)
			}
			require.NoError(t, c.CrashService("worker"))
			continue
		}
		require.Len(t, pages, 12)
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
			t.Logf("matched frontend=%s queue=%s method=%s resumed=%t page=%s", frontend, ref.input.Queue, ref.input.Method, len(ref.input.Token) > 0, data)
		}
		for _, offset := range []int{0, 6} {
			for _, bad := range []int32{-1, 0, 1001} {
				in := pages[offset].input
				in.Size = bad
				probe(in, true)
			}
			other := pages[offset+3].input
			other.Namespace = "other"
			probe(other, true)
			for _, i := range []int{offset, offset + 3} {
				in := pages[i].input
				in.Method = strings.Replace(in.Method, "ListWorkflows", "CountWorkflow", 1)
				probe(in, false)
			}
		}
	}
	wait(3)
	if chasmKind != "" {
		desc, err := cli.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: ns})
		require.NoError(t, err)
		require.Equal(t, enums.NAMESPACE_STATE_REGISTERED, desc.NamespaceInfo.State)
		for id, run := range seeds {
			require.Equal(t, run, listChasmRoot(t, ctx, desc.NamespaceInfo.Id, id))
			if chasmKind == "scheduler" {
				d, err := cli.WorkflowService().DescribeSchedule(ctx, &ws.DescribeScheduleRequest{Namespace: ns, ScheduleId: id})
				require.NoError(t, err)
				require.True(t, d.GetSchedule().GetState().GetPaused())
				require.NotNil(t, d.Info)
				require.Zero(t, d.Info.ActionCount)
				if os.Getenv("LIST_ORDINARY_PAUSED") == "1" {
					checkOrdinaryPaused(t, ctx, desc.NamespaceInfo.Id, id, d)
				}
			}
		}
		t.Logf("verified CHASM frontend=%s kind=%s history=%s matching=%s archetype=%d roots=3", frontend, chasmKind, history, cluster.Go, archetype)
		if chasmKind == "activity" {
			checkListActivityLifecycle(t, ctx, cli.WorkflowService(), ns, seeds, nil)
		}
	}
	t.Logf("verified list-only frontend=%s pages=12 guards=8 counts-disabled=4", frontend)
}
