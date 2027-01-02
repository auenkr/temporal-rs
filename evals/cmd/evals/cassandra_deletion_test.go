package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gocql/gocql"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	op "go.temporal.io/api/operatorservice/v1"
	schedulepb "go.temporal.io/api/schedule/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/service/worker/deletenamespace"
	"go.temporal.io/server/service/worker/deletenamespace/deleteexecutions"
	"go.temporal.io/server/service/worker/deletenamespace/reclaimresources"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	systemNamespaceID = "32049b68-7872-4094-8e63-d0dd59896a83"
	deletionPage      = 6
	deletionDelay     = time.Minute
)

// disposable is a namespace with runs that nobody works on.
type disposable struct {
	name, id string
	runs     map[string]string
}

func (d disposable) tombstone() string { return d.name + "-deleted-" + d.id[:5] }
func (d disposable) parent() string    { return deletenamespace.WorkflowName + "/" + d.name }
func (d disposable) reclaim() string   { return reclaimresources.WorkflowName + "/" + d.tombstone() }
func (d disposable) pages() string     { return deleteexecutions.WorkflowName + "/" + d.tombstone() }

func (r *cassandraCombined) client(name string) client.Client {
	r.t.Helper()
	sdk, err := client.NewLazyClient(client.Options{HostPort: r.c.address, Namespace: name})
	require.NoError(r.t, err)
	r.t.Cleanup(sdk.Close)
	return sdk
}

// populate registers a namespace and starts workflows in it. The first closed
// ones are terminated.
func (r *cassandraCombined) populate(name string, ids []string, closed int) disposable {
	r.t.Helper()
	_, err := r.c.workflow.RegisterNamespace(r.ctx, &wf.RegisterNamespaceRequest{Namespace: name, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	require.NoError(r.t, err)
	described, err := r.c.workflow.DescribeNamespace(r.ctx, &wf.DescribeNamespaceRequest{Namespace: name})
	require.NoError(r.t, err)
	d := disposable{name: name, id: described.GetNamespaceInfo().GetId(), runs: map[string]string{}}
	sdk := r.client(name)
	for i, id := range ids {
		require.NoError(r.t, awaitRestore(r.ctx, id+" started in "+name, func(ctx context.Context) error {
			run, err := sdk.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: "no-pollers"}, "target")
			if err == nil {
				d.runs[id] = run.GetRunID()
			}
			return err
		}))
		if i < closed {
			require.NoError(r.t, sdk.TerminateWorkflow(r.ctx, id, d.runs[id], "closed"))
		}
	}
	require.NoError(r.t, awaitRestore(r.ctx, name+" listed", func(ctx context.Context) error {
		rows, err := visibilityRows(ctx, d.id)
		open := 0
		for _, row := range rows {
			if strings.HasSuffix(row, "|1") {
				open++
			}
		}
		if err == nil && (len(rows) != len(ids) || open != len(ids)-closed) {
			err = fmt.Errorf("visibility has %d runs, %d of them open", len(rows), open)
		}
		return err
	}))
	executions, nodes, err := r.stored(r.ctx, d)
	require.NoError(r.t, err)
	// Each run, and the current run of each ID.
	require.Len(r.t, executions, 2*len(ids))
	require.GreaterOrEqual(r.t, len(nodes), len(ids))
	return d
}

func visibilityRows(ctx context.Context, namespaceID string) ([]string, error) {
	if _, err := uuid.Parse(namespaceID); err != nil {
		return nil, err
	}
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-h", os.Getenv("SQL_HOST"), "-U", os.Getenv("SQL_USER"), "-d", getenv("CASSANDRA_VISIBILITY", "visibility_active"),
		"-c", fmt.Sprintf("SELECT workflow_id, run_id::text, status FROM executions_visibility WHERE namespace_id = '%s' ORDER BY workflow_id", namespaceID))
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	out, err := cmd.CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("%w: %s", err, out)
	}
	return strings.Fields(string(out)), nil
}

// stored returns what Cassandra has of the runs of a namespace.
func (r *cassandraCombined) stored(ctx context.Context, d disposable) (executions, nodes []string, err error) {
	for shard := 1; shard <= 4; shard++ {
		rows := r.db.Query(`SELECT workflow_id,run_id,next_event_id,db_record_version FROM executions WHERE shard_id=? AND type=1 AND namespace_id=?`, shard, d.id).Consistency(gocql.LocalQuorum).WithContext(ctx).Iter()
		var id, run string
		var next, version int64
		for rows.Scan(&id, &run, &next, &version) {
			executions = append(executions, fmt.Sprintf("%s %s %d %d", id, run, next, version))
		}
		if err := rows.Close(); err != nil {
			return nil, nil, err
		}
	}
	for _, id := range slices.Sorted(maps.Keys(d.runs)) {
		rows := r.db.Query(`SELECT branch_id,node_id,txn_id FROM history_node WHERE tree_id=?`, d.runs[id]).Consistency(gocql.LocalQuorum).WithContext(ctx).Iter()
		var branch string
		var node, txn int64
		for rows.Scan(&branch, &node, &txn) {
			nodes = append(nodes, fmt.Sprintf("%s %s %d %d", id, branch, node, txn))
		}
		if err := rows.Close(); err != nil {
			return nil, nil, err
		}
	}
	return executions, nodes, nil
}

// names returns the rows that Cassandra has of a namespace, under its name, its
// name after the deletion and its ID.
func (r *cassandraCombined) names(consistency gocql.Consistency, d disposable) (found []string, err error) {
	for _, name := range []string{d.name, d.tombstone()} {
		var id string
		err := r.db.Query(`SELECT id FROM namespaces WHERE namespaces_partition=0 AND name=?`, name).Consistency(consistency).WithContext(r.ctx).Scan(&id)
		if err == nil {
			found = append(found, name+" "+id)
		} else if !errors.Is(err, gocql.ErrNotFound) {
			return nil, err
		}
	}
	var name string
	err = r.db.Query(`SELECT name FROM namespaces_by_id WHERE id=?`, d.id).Consistency(consistency).WithContext(r.ctx).Scan(&name)
	if err == nil {
		found = append(found, d.id+" "+name)
	} else if !errors.Is(err, gocql.ErrNotFound) {
		return nil, err
	}
	return found, nil
}

func (r *cassandraCombined) events(sdk client.Client, id string) (events []*historypb.HistoryEvent) {
	r.t.Helper()
	iter := sdk.GetWorkflowHistory(r.ctx, id, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for iter.HasNext() {
		event, err := iter.Next()
		require.NoError(r.t, err)
		events = append(events, event)
	}
	return events
}

// snapshot has all that must not change in a namespace.
func (r *cassandraCombined) snapshot(d disposable) []string {
	r.t.Helper()
	encode := func(m proto.Message) string {
		data, err := proto.MarshalOptions{Deterministic: true}.Marshal(m)
		require.NoError(r.t, err)
		return fmt.Sprintf("%x", data)
	}
	described, err := r.c.workflow.DescribeNamespace(r.ctx, &wf.DescribeNamespaceRequest{Id: d.id})
	require.NoError(r.t, err)
	require.Equal(r.t, d.name, described.GetNamespaceInfo().GetName())
	all := []string{encode(described)}
	names, err := r.names(gocql.LocalQuorum, d)
	require.NoError(r.t, err)
	visible, err := visibilityRows(r.ctx, d.id)
	require.NoError(r.t, err)
	executions, nodes, err := r.stored(r.ctx, d)
	require.NoError(r.t, err)
	all = slices.Concat(all, names, visible, executions, nodes)
	sdk := r.client(d.name)
	for _, id := range slices.Sorted(maps.Keys(d.runs)) {
		for _, event := range r.events(sdk, id) {
			all = append(all, id+" "+encode(event))
		}
	}
	return all
}

// enqueue starts the workflow that deletes a namespace. Frontend would start it
// for all Workers; this queue belongs to the one of the eval.
func (r *cassandraCombined) enqueue(system client.Client, d disposable, delay time.Duration) {
	r.t.Helper()
	_, err := op.NewOperatorServiceClient(r.c.conn).SoftDeleteNamespace(r.ctx, &op.SoftDeleteNamespaceRequest{Namespace: d.name})
	require.NoError(r.t, err)
	_, err = system.ExecuteWorkflow(r.ctx, client.StartWorkflowOptions{ID: d.parent(), TaskQueue: "evals-reclaim-" + d.name}, deletenamespace.WorkflowName,
		deletenamespace.DeleteNamespaceWorkflowParams{Namespace: namespace.Name(d.name), NamespaceDeleteDelay: delay,
			DeleteExecutionsConfig: deleteexecutions.DeleteExecutionsConfig{DeleteActivityRPS: 100, PageSize: deletionPage, PagesPerExecution: 256, ConcurrentDeleteExecutionsActivities: 1}})
	require.NoError(r.t, err)
}

// deleter starts a Worker that only deletes this namespace.
func (r *cassandraCombined) deleter(version string, d disposable, variables ...string) (cmd *exec.Cmd, identity, log string) {
	r.t.Helper()
	env := r.c.env
	defer func() { r.c.env = env }()
	r.c.env = append(slices.Clone(env), "EVAL_RECLAIM_QUEUE=evals-reclaim-"+d.name, "TEMPORAL_WORKER_RECLAIM_EVAL="+d.name+"/"+d.id)
	r.c.env = append(r.c.env, variables...)
	cmd, _ = r.launch(version + ":worker")
	log = filepath.Join(os.Getenv("RESULTS"), "namespace-logs", fmt.Sprintf("%s-%02d-%s-worker.log", r.c.name, r.launches, version))
	return cmd, fmt.Sprintf("%s-reclaim-%d", version, cmd.Process.Pid), log
}

// requested returns the runs that a Worker asked History to delete.
func requested(t *testing.T, log string) (runs []string) {
	t.Helper()
	out, err := os.ReadFile(log)
	require.NoError(t, err)
	for line := range strings.Lines(string(out)) {
		if fields := strings.Fields(line); len(fields) == 3 && fields[0] == "reclaim-request" {
			runs = append(runs, fields[1]+" "+fields[2])
		}
	}
	return runs
}

// gone waits until nothing is left of a namespace.
func (r *cassandraCombined) gone(d disposable) {
	r.t.Helper()
	require.NoError(r.t, awaitRestore(r.ctx, d.name+" gone", func(ctx context.Context) error {
		for _, request := range []*wf.DescribeNamespaceRequest{{Namespace: d.name}, {Namespace: d.tombstone()}, {Id: d.id}} {
			if _, err := r.c.workflow.DescribeNamespace(ctx, request); status.Code(err) != codes.NotFound {
				return fmt.Errorf("described %v: %v", request, err)
			}
		}
		names, err := r.names(gocql.LocalQuorum, d)
		if err != nil {
			return err
		}
		visible, err := visibilityRows(ctx, d.id)
		if err != nil {
			return err
		}
		executions, nodes, err := r.stored(ctx, d)
		if err != nil {
			return err
		}
		if left := slices.Concat(names, visible, executions, nodes); len(left) > 0 {
			return fmt.Errorf("%d rows are left: %q", len(left), left)
		}
		return nil
	}))
}

// deletionEvents returns the sorted events of the workflows that deleted a
// namespace, without those that depend on time and on which Worker ran them.
func (r *cassandraCombined) deletionEvents(system client.Client, d disposable) map[string][]string {
	r.t.Helper()
	found := map[string][]string{}
	for kind, id := range map[string]string{"parent": d.parent(), "reclaim": d.reclaim(), "pages": d.pages()} {
		for _, event := range r.events(system, id) {
			name := event.GetEventType().String()
			if !strings.HasPrefix(name, "WorkflowTask") && !strings.HasPrefix(name, "Timer") {
				found[kind] = append(found[kind], name)
			}
		}
		slices.Sort(found[kind])
	}
	return found
}

// A Worker of each version deletes a part of a namespace of Cassandra. The
// first one is killed between a deletion and its heartbeat, the quorum is lost
// before the second one takes the queued rest, and again before it removes the
// namespace itself. Another namespace with the same workflow IDs must stay.
func TestCassandraNamespaceDeletion(t *testing.T) {
	roles, owners := os.Getenv("ROLES"), strings.Fields(os.Getenv("WORKERS"))
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("RPC_QUORUM") != "true" || roles == "" {
		t.Skip("requires disposable Actions services")
	}
	require.Len(t, owners, 2)
	// The context of the test ends before its servers are stopped.
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Minute)
	t.Cleanup(cancel)
	r := startCombined(t, ctx)
	// Rust's Worker deletes nothing outside of Actions.
	r.c.env = append(r.c.env, "GITHUB_ACTIONS=true")
	r.deploy(roles + "-combined")
	system := r.client("temporal-system")

	ids := []string{"reused-job"}
	for i := range 20 {
		ids = append(ids, fmt.Sprintf("target-%02d", i))
	}
	target := r.populate("evals-"+uuid.NewString(), ids, 5)
	sentinel := r.populate("sentinel-"+uuid.NewString(), ids[:4], 1)
	before := r.snapshot(sentinel)
	unchanged := func(stage string) {
		t.Helper()
		require.Equal(t, before, r.snapshot(sentinel), "another namespace changed %s", stage)
	}

	const scope = "TEMPORAL_WORKER_RECLAIM_EVAL="
	rust := os.Getenv("RUST_WORKER")
	r.refused("ordinary", os.Getenv("RUST_SERVER"), "not implemented in the Rust server: worker", scope+target.name+"/"+target.id)
	r.refused("other-part", rust, "not verified in the Rust server: Cassandra with parts of the Worker", scope+target.name+"/"+target.id, "TEMPORAL_WORKER_BATCH_NAMESPACE="+target.name)
	r.refused("other-id", rust, "invalid reclaim identity", scope+target.name+"/"+sentinel.id)
	r.refused("other-name", rust, "invalid isolated reclamation environment", scope+sentinel.name+"/"+sentinel.id)
	r.refused("system", rust, "invalid isolated reclamation environment", scope+"temporal-system/"+systemNamespaceID)

	r.enqueue(system, target, deletionDelay)
	time.Sleep(5 * time.Second)
	found, err := startedBy(ctx, system, target.parent())
	require.NoError(t, err)
	require.Empty(t, found, "the deletion ran without a Worker")
	executions, _, err := r.stored(ctx, target)
	require.NoError(t, err)
	require.Len(t, executions, 2*len(ids))

	first, firstIdentity, firstLog := r.deleter(owners[0], target, "EVAL_RECLAIM_PAUSE=before")
	require.NoError(t, awaitRestoreFor(ctx, 2*time.Minute, "the first Worker holds a page", func(context.Context) error {
		out, err := os.ReadFile(firstLog)
		if err == nil && !strings.Contains(string(out), "reclaim-before-heartbeat") {
			err = fmt.Errorf("requested %d deletions", len(requested(t, firstLog)))
		}
		return err
	}))
	require.NoError(t, first.Process.Kill())
	require.Error(t, first.Wait())
	r.c.peers = slices.DeleteFunc(r.c.peers, func(p *exec.Cmd) bool { return p == first })
	waited, ok := first.ProcessState.Sys().(syscall.WaitStatus)
	require.True(t, ok && waited.Signal() == syscall.SIGKILL, "%v", first.ProcessState)
	t.Logf("the Worker %s is gone: %v", firstIdentity, first.ProcessState)
	done := requested(t, firstLog)
	require.Len(t, done, deletionPage+1)

	require.NoError(t, r.ring("outage"))
	require.NoError(t, r.ring("restore"))
	served := r.served(time.Now())
	r.heard(time.Now(), "frontend", "history", "matching")
	require.NoError(t, awaitRestoreFor(ctx, 2*time.Minute, "the rest of the page queued again", func(ctx context.Context) error {
		info, err := system.DescribeWorkflowExecution(ctx, target.pages(), "")
		if err != nil {
			return err
		}
		pending := info.GetPendingActivities()
		if len(pending) != 1 || pending[0].GetAttempt() != 2 || pending[0].GetState() != enumspb.PENDING_ACTIVITY_STATE_SCHEDULED {
			return fmt.Errorf("pending: %v", pending)
		}
		require.Equal(t, firstIdentity, pending[0].GetLastWorkerIdentity())
		visible, err := visibilityRows(ctx, target.id)
		if err == nil && len(visible) != len(ids)-len(done) {
			err = fmt.Errorf("%d runs are visible", len(visible))
		}
		return err
	}))
	unchanged("before the second Worker")

	since := time.Now()
	second, secondIdentity, secondLog := r.deleter(owners[1], target)
	var due time.Time
	require.NoError(t, awaitRestoreFor(ctx, 3*time.Minute, "all runs deleted", func(context.Context) error {
		for _, event := range r.events(system, target.reclaim()) {
			if a := event.GetTimerStartedEventAttributes(); a.GetStartToFireTimeout().AsDuration() == deletionDelay {
				due = event.GetEventTime().AsTime().Add(deletionDelay)
				return nil
			}
		}
		return errors.New("the namespace is not waiting yet")
	}))
	took := time.Since(since)
	require.NoError(t, r.ring("outage"))
	require.True(t, time.Now().Before(due), "the quorum was lost too late")
	time.Sleep(time.Until(due) + 10*time.Second)
	names, err := r.names(gocql.One, target)
	require.NoError(t, err)
	require.Len(t, names, 2, "the namespace was removed without a quorum")
	state, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", second.Process.Pid))
	require.NoError(t, err)
	require.NotContains(t, string(state), "State:\tZ", "the Worker did not survive")
	require.NoError(t, r.ring("restore"))
	restored := time.Now()

	wait, stop := context.WithTimeout(ctx, 5*time.Minute)
	defer stop()
	var result reclaimresources.ReclaimResourcesResult
	require.NoError(t, system.GetWorkflow(wait, target.reclaim(), "").Get(wait, &result))
	removed := time.Since(restored)
	t.Logf("result %+v", result)
	require.True(t, result.NamespaceDeleted)
	require.Zero(t, result.DeleteErrorCount)
	// The killed Worker may not have reported its last deletion.
	require.Contains(t, []int{len(ids) - 1, len(ids)}, result.DeleteSuccessCount)

	done = append(done, requested(t, secondLog)...)
	var want []string
	for id, run := range target.runs {
		want = append(want, id+" "+run)
	}
	distinct := slices.Compact(slices.Sorted(slices.Values(done)))
	t.Logf("%d deletions requested, %d runs", len(done), len(distinct))
	require.ElementsMatch(t, want, distinct)

	var pages []string
	for _, event := range r.events(system, target.pages()) {
		if a := event.GetActivityTaskStartedEventAttributes(); a != nil {
			pages = append(pages, fmt.Sprintf("%s %d", a.GetIdentity(), a.GetAttempt()))
		}
	}
	require.GreaterOrEqual(t, len(pages), 3)
	require.Equal(t, []string{firstIdentity + " 1", secondIdentity + " 2"}, pages[:2])
	require.Equal(t, []string{secondIdentity + " 1"}, slices.Compact(pages[2:]))
	started := func(id string) []string {
		found, err := startedBy(ctx, system, id)
		require.NoError(t, err)
		return slices.Compact(found)
	}
	require.Equal(t, []string{firstIdentity}, started(target.parent()))
	require.Equal(t, []string{firstIdentity, secondIdentity}, started(target.reclaim()))
	r.gone(target)
	unchanged("at the end")
	r.stop(second)

	// Go alone, without an interruption.
	reference := r.populate("evals-"+uuid.NewString(), ids, 5)
	r.enqueue(system, reference, 3*time.Second)
	// Right after an outage a server of Go may find no fresh heartbeat but its
	// own, and then it never joins the others.
	r.heard(restored, "frontend", "history", "matching")
	last, _, _ := r.deleter("go", reference)
	wait, stop = context.WithTimeout(ctx, 3*time.Minute)
	defer stop()
	require.NoError(t, system.GetWorkflow(wait, reference.parent(), "").Get(wait, nil))
	require.NoError(t, system.GetWorkflow(wait, reference.reclaim(), "").Get(wait, &result))
	require.Equal(t, reclaimresources.ReclaimResourcesResult{DeleteSuccessCount: len(ids), NamespaceDeleted: true}, result)
	r.gone(reference)
	require.Equal(t, r.deletionEvents(system, reference), r.deletionEvents(system, target), "the Workers left different histories")
	r.stop(last)

	unchanged("by another deletion")
	require.NoError(t, r.client(sentinel.name).SignalWorkflow(ctx, "target-02", sentinel.runs["target-02"], "still-there", nil))
	summarize(t, "| Other services | Workers | Completes a workflow after the first loss | Second Worker deletes the rest after | Namespace removed after the second loss | Deletions requested |",
		fmt.Sprintf("| %s | %s | %.1f s | %.1f s | %.1f s | %d of %d |", roles, strings.Join(owners, ", "), served.Seconds(), took.Seconds(), removed.Seconds(), len(done), len(ids)))
}

// isNotFound reports whether the SDK got such an error.
func isNotFound(err error) bool {
	var missing *serviceerror.NotFound
	return errors.As(err, &missing)
}

// By default a schedule is no workflow of the Worker: History runs it. It is
// paused, stays so when the services are replaced, and goes on afterwards.
func TestCassandraSchedulePause(t *testing.T) {
	old, replacement := os.Getenv("OLD"), os.Getenv("REPLACEMENT")
	if os.Getenv("GITHUB_ACTIONS") != "true" || old == "" {
		t.Skip("requires disposable Actions services")
	}
	// The context of the test ends before its servers are stopped.
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	t.Cleanup(cancel)
	r := startCombined(t, ctx)
	r.deploy(old + "-combined")
	sdk := r.client("startup")
	create := func(id string, jitter *durationpb.Duration) error {
		_, err := r.c.workflow.CreateSchedule(ctx, &wf.CreateScheduleRequest{Namespace: "startup", ScheduleId: id, RequestId: uuid.NewString(), Schedule: &schedulepb.Schedule{
			Spec: &schedulepb.ScheduleSpec{Interval: []*schedulepb.IntervalSpec{{Interval: durationpb.New(tickEvery)}}, Jitter: jitter},
			Action: &schedulepb.ScheduleAction{Action: &schedulepb.ScheduleAction_StartWorkflow{StartWorkflow: &workflowpb.NewWorkflowExecutionInfo{
				WorkflowId: id, WorkflowType: &commonpb.WorkflowType{Name: "target"}, TaskQueue: &taskqueuepb.TaskQueue{Name: "no-pollers"}}}},
			Policies: &schedulepb.SchedulePolicies{OverlapPolicy: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL},
			State:    &schedulepb.ScheduleState{},
		}})
		return err
	}
	// The SDK always sends a jitter. Rust's History does not accept one yet, not
	// even of zero. That is a gap of its scheduler, whatever the database is.
	err := create("jitter", durationpb.New(0))
	if old == "rust" {
		require.Equal(t, codes.Unimplemented, status.Code(err), "the gap is closed, let the SDK create the schedule: %v", err)
		t.Logf("scheduler dependency: %v", err)
	} else {
		require.NoError(t, err)
		require.NoError(t, sdk.ScheduleClient().GetHandle(ctx, "jitter").Delete(ctx))
	}
	require.NoError(t, create("paused", nil))
	schedule := sdk.ScheduleClient().GetHandle(ctx, "paused")
	// Only a placeholder has the ID that the workflow would have.
	info, err := sdk.DescribeWorkflowExecution(ctx, "temporal-sys-scheduler:paused", "")
	require.NoError(t, err)
	require.NotEqual(t, "temporal-sys-scheduler-workflow", info.GetWorkflowExecutionInfo().GetType().GetName())
	acts := func(more int) int {
		t.Helper()
		start := -1
		var now int
		require.NoError(t, awaitRestore(ctx, "the schedule acts", func(ctx context.Context) error {
			state, err := schedule.Describe(ctx)
			if err != nil {
				return err
			}
			if now = state.Info.NumActions; start < 0 {
				start = now
			}
			if now < start+more {
				return fmt.Errorf("%d actions after %d", now, start)
			}
			return nil
		}))
		return now
	}
	rests := func(stage string) int {
		t.Helper()
		time.Sleep(tickEvery)
		var actions int
		for i := range 2 {
			state, err := schedule.Describe(ctx)
			require.NoError(t, err)
			require.True(t, state.Schedule.State.Paused, stage)
			require.Equal(t, "evals", state.Schedule.State.Note, stage)
			if i == 1 {
				require.Equal(t, actions, state.Info.NumActions, "the schedule acted %s", stage)
				break
			}
			actions = state.Info.NumActions
			time.Sleep(3 * tickEvery)
		}
		return actions
	}
	acts(2)
	require.NoError(t, schedule.Pause(ctx, client.SchedulePauseOptions{Note: "evals"}))
	actions := rests("before the exchange")
	r.deploy(replacement + "-combined")
	require.Equal(t, actions, rests("after the exchange"))
	require.NoError(t, schedule.Unpause(ctx, client.ScheduleUnpauseOptions{Note: "goes on"}))
	total := acts(2)
	require.Greater(t, total, actions)
	require.NoError(t, schedule.Delete(ctx))
	require.NoError(t, awaitRestore(ctx, "schedule gone", func(ctx context.Context) error {
		if _, err := schedule.Describe(ctx); !isNotFound(err) {
			return fmt.Errorf("described: %v", err)
		}
		return nil
	}))
	summarize(t, "| Old | Replacement | Actions before the pause | At the end |", fmt.Sprintf("| %s | %s | %d | %d |", old, replacement, actions, total))
}
