package migration

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enums "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

const captureQuery = "WorkflowType = 'MigrationSeed'"

// The cursor lives only in workflow history. A completed capture is an
// external effect that must not be reissued when the workflow replays.
func capturedListing(ctx workflow.Context, ns string, interrupt bool) error {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 15 * time.Second,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 1},
	})
	var token []byte
	for i, size := range []int32{2, 1, 3, 1000} {
		req := &wf.ListWorkflowExecutionsRequest{Namespace: ns, Query: captureQuery, PageSize: size, NextPageToken: token}
		var page listWorkflowsResponse
		listCtx := ctx
		if interrupt && i == 1 {
			listCtx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
				StartToCloseTimeout: 8 * time.Second, ScheduleToCloseTimeout: 90 * time.Second,
				RetryPolicy: &temporal.RetryPolicy{InitialInterval: time.Second, MaximumAttempts: 2},
			})
		}
		if err := workflow.ExecuteActivity(listCtx, "ListWorkflows", req).Get(listCtx, &page); err != nil {
			return err
		}
		if len(page.Executions) != []int{2, 1, 3, 0}[i] || (len(page.NextPageToken) == 0) != (i == 3) {
			return fmt.Errorf("unexpected page %d", i)
		}
		if len(page.Executions) > 0 {
			if err := workflow.ExecuteActivity(ctx, "CaptureTargets", page.Executions).Get(ctx, nil); err != nil {
				return err
			}
		}
		token = page.NextPageToken
		if i == 0 {
			var resume bool
			workflow.GetSignalChannel(ctx, "resume").Receive(ctx, &resume)
			if !resume {
				return fmt.Errorf("invalid resume signal")
			}
		}
	}
	return nil
}

func TestMigrationHistoryReplay(t *testing.T) {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	require.Equal(t, "127.0.0.1", os.Getenv("SQL_HOST"))
	require.Equal(t, "temporal_visibility_business_ids", os.Getenv("VISIBILITY_DBNAME"))
	var in struct {
		Namespace, Direction string
		Resume, Interrupt    bool
		Expected             []*ExecutionInfo
	}
	require.NoError(t, json.NewDecoder(os.Stdin).Decode(&in))
	require.Regexp(t, `^evals-migration-[0-9a-f-]{36}$`, in.Namespace)
	require.Contains(t, []string{"go-rust", "rust-go", "go-go"}, in.Direction)
	require.Len(t, in.Expected, 6)
	dir := os.Getenv("LIST_CAPTURE_DIR")
	require.NotEmpty(t, dir)
	if in.Interrupt {
		in.Direction = "retry-" + in.Direction
	}
	prefix := filepath.Join(dir, "history-"+in.Direction)
	id := "listing-" + in.Direction
	queue := in.Namespace + "-" + id
	identity := fmt.Sprintf("%s-%d", queue, os.Getpid())
	ctx, cancel := context.WithTimeout(t.Context(), 65*time.Second)
	defer cancel()
	cli, err := client.DialContext(ctx, client.Options{HostPort: "127.0.0.1:7233", Namespace: in.Namespace, Identity: identity})
	require.NoError(t, err)
	defer cli.Close()
	worker.SetStickyWorkflowCacheSize(0)
	w := worker.New(cli, queue, worker.Options{DisableEagerActivities: true})
	w.RegisterWorkflow(capturedListing)
	a := &activities{frontendClient: cli.WorkflowService()}
	w.RegisterActivityWithOptions(func(call context.Context, req *wf.ListWorkflowExecutionsRequest) (*listWorkflowsResponse, error) {
		page, err := a.ListWorkflows(call, req)
		if err != nil || !in.Interrupt || req.PageSize != 1 {
			return page, err
		}
		info := activity.GetInfo(call)
		observed := retryObservation{info.WorkflowExecution.RunID, info.ActivityID, identity, info.Attempt, req.NextPageToken, page}
		data, err := json.Marshal(observed)
		if err != nil {
			return nil, err
		}
		if err := os.WriteFile(fmt.Sprintf("%s-attempt-%d.json", prefix, info.Attempt), data, 0600); err != nil {
			return nil, err
		}
		if !in.Resume && info.Attempt == 1 {
			// Exit inside the activity before the SDK can report this result.
			os.Exit(73)
		}
		return page, nil
	}, activity.RegisterOptions{Name: "ListWorkflows"})
	w.RegisterActivityWithOptions(func(_ context.Context, rows []*ExecutionInfo) error {
		f, err := os.OpenFile(prefix+".jsonl", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
		if err != nil {
			return err
		}
		defer f.Close()
		for _, row := range rows {
			if err := json.NewEncoder(f).Encode(row); err != nil {
				return err
			}
		}
		return f.Sync()
	}, activity.RegisterOptions{Name: "CaptureTargets"})
	require.NoError(t, w.Start())
	defer w.Stop()
	var runID string
	history := func(id, runID string) []*historypb.HistoryEvent {
		it := cli.GetWorkflowHistory(ctx, id, runID, false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		var events []*historypb.HistoryEvent
		for it.HasNext() {
			e, err := it.Next()
			require.NoError(t, err)
			events = append(events, e)
		}
		return events
	}
	if !in.Resume {
		run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: queue, WorkflowExecutionTimeout: 4 * time.Minute}, capturedListing, in.Namespace, in.Interrupt)
		require.NoError(t, err)
		runID = run.GetRunID()
		require.NoError(t, os.WriteFile(prefix+".run", []byte(runID), 0600))
		for {
			events := history(id, runID)
			completed := 0
			for _, e := range events {
				if e.GetActivityTaskCompletedEventAttributes() != nil {
					completed++
				}
			}
			if completed == 2 && events[len(events)-1].GetWorkflowTaskCompletedEventAttributes() != nil {
				break
			}
			if events[len(events)-1].GetWorkflowExecutionFailedEventAttributes() != nil {
				t.Fatalf("listing failed: %v", events[len(events)-1])
			}
			time.Sleep(300 * time.Millisecond)
		}
	} else {
		data, err := os.ReadFile(prefix + ".run")
		require.NoError(t, err)
		runID = string(data)
		if !in.Interrupt {
			require.NoError(t, cli.SignalWorkflow(ctx, id, runID, "resume", true))
		}
		require.NoError(t, cli.GetWorkflow(ctx, id, runID).Get(ctx, nil))
	}
	events := history(id, runID)
	data, err := json.Marshal(events)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(fmt.Sprintf("%s-%t.json", prefix, in.Resume), data, 0600))
	dc := converter.GetDefaultDataConverter()
	var cursor []byte
	var owner, method string
	var scheduled int64
	var pageTwoID string
	var pageTwoCursor []byte
	var pageTwoResult listWorkflowsResponse
	var pages, effects, signals, starts int
	var targets []*ExecutionInfo
	for _, e := range events {
		require.Nil(t, e.GetWorkflowTaskFailedEventAttributes())
		require.Nil(t, e.GetWorkflowTaskTimedOutEventAttributes())
		if e.GetWorkflowExecutionSignaledEventAttributes() != nil {
			require.Equal(t, 1, pages)
			require.Equal(t, 1, effects)
			signals++
		}
		if s := e.GetActivityTaskScheduledEventAttributes(); s != nil {
			require.Zero(t, scheduled)
			scheduled = e.EventId
			method = s.ActivityType.Name
			require.Equal(t, queue, s.TaskQueue.Name)
			if method == "ListWorkflows" {
				require.Less(t, pages, 4)
				var req wf.ListWorkflowExecutionsRequest
				require.NoError(t, dc.FromPayloads(s.Input, &req))
				require.Equal(t, in.Namespace, req.Namespace)
				require.Equal(t, captureQuery, req.Query)
				require.Equal(t, []int32{2, 1, 3, 1000}[pages], req.PageSize)
				require.Equal(t, cursor, req.NextPageToken)
				if pages == 1 {
					pageTwoID = s.ActivityId
					pageTwoCursor = cursor
				}
				if pages > 0 {
					require.Equal(t, 1, signals)
				}
			} else {
				require.Equal(t, "CaptureTargets", method)
			}
		}
		if s := e.GetActivityTaskStartedEventAttributes(); s != nil {
			require.Equal(t, scheduled, s.ScheduledEventId)
			if in.Interrupt && method == "ListWorkflows" && pages == 1 {
				require.EqualValues(t, 2, s.Attempt)
				require.Equal(t, enums.TIMEOUT_TYPE_START_TO_CLOSE, s.GetLastFailure().GetTimeoutFailureInfo().GetTimeoutType())
			} else {
				require.EqualValues(t, 1, s.Attempt)
			}
			if starts == 0 {
				owner = s.Identity
				require.NotEmpty(t, owner)
			}
			if signals == 0 {
				require.Equal(t, owner, s.Identity)
			} else {
				require.NotEqual(t, owner, s.Identity)
				require.Equal(t, identity, s.Identity)
			}
			starts++
		}
		if result := e.GetActivityTaskCompletedEventAttributes(); result != nil {
			require.Equal(t, scheduled, result.ScheduledEventId)
			scheduled = 0
			if method == "ListWorkflows" {
				var page listWorkflowsResponse
				require.NoError(t, dc.FromPayloads(result.Result, &page))
				if pages == 1 {
					pageTwoResult = page
				}
				cursor = page.NextPageToken
				pages++
				targets = append(targets, page.Executions...)
			} else {
				effects++
			}
		}
	}
	require.Zero(t, scheduled)
	want := in.Expected[:2]
	if in.Resume {
		want = in.Expected
		require.Equal(t, []int{4, 3, 1, 7}, []int{pages, effects, signals, starts})
		require.Empty(t, cursor)
		require.NotNil(t, events[len(events)-1].GetWorkflowExecutionCompletedEventAttributes())
	} else {
		require.Equal(t, []int{1, 1, 0, 2}, []int{pages, effects, signals, starts})
		require.NotEmpty(t, cursor)
		require.Equal(t, identity, owner)
	}
	require.Equal(t, want, targets)
	f, err := os.Open(prefix + ".jsonl")
	require.NoError(t, err)
	defer f.Close()
	var captured []*ExecutionInfo
	decoder := json.NewDecoder(f)
	for decoder.More() {
		var row ExecutionInfo
		require.NoError(t, decoder.Decode(&row))
		captured = append(captured, &row)
	}
	require.Equal(t, want, captured)
	if in.Interrupt {
		if !in.Resume {
			require.NoError(t, cli.SignalWorkflow(ctx, id, runID, "resume", true))
			select {
			case <-ctx.Done():
				t.Fatal("worker did not interrupt page two")
			case <-time.After(20 * time.Second):
				t.Fatal("page two was not intercepted")
			}
		}
		for attempt, who := range []string{owner, identity} {
			data, err := os.ReadFile(fmt.Sprintf("%s-attempt-%d.json", prefix, attempt+1))
			require.NoError(t, err)
			var observed retryObservation
			require.NoError(t, json.Unmarshal(data, &observed))
			require.Equal(t, runID, observed.Run)
			require.Equal(t, pageTwoID, observed.ID)
			require.Equal(t, who, observed.Owner)
			require.EqualValues(t, attempt+1, observed.Attempt)
			require.Equal(t, pageTwoCursor, observed.Cursor)
			require.Equal(t, &pageTwoResult, observed.Result)
		}
		if os.Getenv("MIGRATION_TIES") == "true" {
			seen := make(map[string]bool)
			for _, target := range captured {
				require.NotEmpty(t, target.RunID)
				require.False(t, seen[target.RunID])
				seen[target.RunID] = true
				events := history(target.BusinessID, target.RunID)
				require.NotEmpty(t, events)
				start := events[0].GetWorkflowExecutionStartedEventAttributes()
				require.Equal(t, target.BusinessID, start.GetWorkflowId())
				require.Equal(t, target.RunID, start.GetOriginalExecutionRunId())
				require.Equal(t, "MigrationSeed", start.GetWorkflowType().GetName())
				if os.Getenv("MIGRATION_COMPLETED") == "true" {
					require.NotNil(t, events[len(events)-1].GetWorkflowExecutionCompletedEventAttributes())
				} else {
					end := events[len(events)-1].GetWorkflowExecutionTerminatedEventAttributes()
					require.Equal(t, "migration fixture", end.GetReason())
				}
				if os.Getenv("MIGRATION_HISTORY") == "true" {
					data, err := (proto.MarshalOptions{Deterministic: true}).Marshal(&historypb.History{Events: events})
					require.NoError(t, err)
					path := filepath.Join(dir, "go-control-"+target.RunID+".pb")
					if os.Getenv("MIGRATION_REVERSE") == "true" || os.Getenv("MIGRATION_COMPLETED") == "true" {
						original, err := os.ReadFile(filepath.Join(dir, "rust-writer-"+target.RunID+".pb"))
						require.NoError(t, err)
						require.Equal(t, original, data, "Rust writer history changed for %s", target.RunID)
					}
					if in.Direction == "retry-go-go" {
						require.NoError(t, os.WriteFile(path, data, 0600))
					} else {
						control, err := os.ReadFile(path)
						require.NoError(t, err)
						require.Equal(t, control, data, "target history changed for %s", target.RunID)
					}
				}
				t.Logf("Migration target history verified %s workflow=%s run=%s events=%d", in.Direction, target.BusinessID, target.RunID, len(events))
			}
			require.Len(t, seen, 6)
		}
		t.Logf("Migration retry verified %s run=%s activity=%s attempts=1,2 timeout=start-to-close owner=%s current=%s targets=%d", in.Direction, runID, pageTwoID, owner, identity, len(captured))
		return
	}
	t.Logf("Migration history verified %s resume=%t run=%s owner=%s current=%s pages=%d effects=%d targets=%d", in.Direction, in.Resume, runID, owner, identity, pages, effects, len(captured))
}

type retryObservation struct {
	Run, ID, Owner string
	Attempt        int32
	Cursor         []byte
	Result         *listWorkflowsResponse
}

func completedMigrationSeed(ctx workflow.Context, input []byte) ([]byte, error) {
	return runMigrationSeed(ctx, input, 15*time.Second, 0, 1)
}

func heartbeatMigrationSeed(ctx workflow.Context, input []byte) ([]byte, error) {
	return runMigrationSeed(ctx, input, 110*time.Second, 100*time.Second, 1)
}

func lostMigrationSeed(ctx workflow.Context, input []byte) ([]byte, error) {
	return runMigrationSeed(ctx, input, 100*time.Second, 30*time.Second, 2)
}

func runMigrationSeed(ctx workflow.Context, input []byte, timeout, heartbeat time.Duration, attempts int32) ([]byte, error) {
	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: timeout,
		HeartbeatTimeout:    heartbeat,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: attempts},
	})
	var result []byte
	if err := workflow.ExecuteActivity(ctx, "TransformSeed", append([]byte("activity:"), input...)).Get(ctx, &result); err != nil {
		return nil, err
	}
	return append([]byte("completed:"), result...), nil
}

func TestCompletedMigrationSeeds(t *testing.T) {
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	inflight := os.Getenv("MIGRATION_INFLIGHT") == "true"
	require.True(t, inflight || os.Getenv("MIGRATION_COMPLETED") == "true")
	require.Equal(t, "127.0.0.1", os.Getenv("SQL_HOST"))
	require.Equal(t, "temporal_visibility_business_ids", os.Getenv("VISIBILITY_DBNAME"))
	ns, writer, dir := os.Getenv("SEED_NAMESPACE"), os.Getenv("SEED_WRITER"), os.Getenv("LIST_CAPTURE_DIR")
	require.Regexp(t, `^evals-migration-[0-9a-f-]{36}$`, ns)
	require.Contains(t, []string{"go", "rust"}, writer)
	require.NotEmpty(t, dir)
	kind, ids := "ExcludedSeed", []int{6}
	if writer == "rust" {
		kind, ids = "MigrationSeed", []int{5, 1, 4, 2, 0, 3}
	}
	queue := ns + "-completed-" + writer
	stage := os.Getenv("SEED_STAGE")
	live := os.Getenv("MIGRATION_LIVE_SQL") == "true"
	fresh := live && strings.HasPrefix(stage, "fresh-")
	loss := !fresh && os.Getenv("MIGRATION_LOSS") == "true"
	heartbeat := !fresh && os.Getenv("MIGRATION_HEARTBEAT") == "true"
	pause, finish := false, false
	if inflight {
		require.Contains(t, []string{"pause-rust", "finish-rust", "fresh-go", "fresh-rust", "pause-control", "finish-control", "control", "go-rust", "rust-go", "pause-go-rust", "finish-go-rust", "pause-rust-go", "finish-rust-go"}, stage)
		pause, finish = strings.HasPrefix(stage, "pause-"), strings.HasPrefix(stage, "finish-")
		direction := strings.TrimPrefix(strings.TrimPrefix(stage, "pause-"), "finish-")
		queue = ns + "-" + direction
		kind, ids = "MigrationSeed", []int{map[string]int{"control": 6, "go-rust": 0, "rust-go": 1, "rust": 2, "fresh-go": 3, "fresh-rust": 4}[direction]}
		worker.SetStickyWorkflowCacheSize(0)
	}
	prefix := filepath.Join(dir, queue)
	limit := 75 * time.Second
	if heartbeat {
		limit = 115 * time.Second
	}
	ctx, cancel := context.WithTimeout(t.Context(), limit)
	defer cancel()
	var mu sync.Mutex
	var originalToken []byte
	var completions int
	begun := make(chan activity.Info, 1)
	release := make(chan struct{})
	progress := []byte("progress\x00\xff" + queue)
	deliveries := map[string]int{}
	record := func(key string) {
		mu.Lock()
		defer mu.Unlock()
		deliveries[key]++
	}
	identity := queue
	if loss {
		identity += "-" + stage
	}
	opts := client.Options{HostPort: "127.0.0.1:7233", Namespace: ns, Identity: identity}
	matching := inflight || os.Getenv("MIGRATION_MATCHING") == "true"
	if matching {
		observe := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, options ...grpc.CallOption) error {
			if err := invoke(ctx, method, req, reply, cc, options...); err != nil {
				return err
			}
			if completed, ok := req.(*wf.RespondActivityTaskCompletedRequest); ok && heartbeat {
				mu.Lock()
				defer mu.Unlock()
				if len(originalToken) == 0 || !bytes.Equal(originalToken, completed.TaskToken) {
					return fmt.Errorf("completion token changed")
				}
				completions++
			}
			switch task := reply.(type) {
			case *wf.PollWorkflowTaskQueueResponse:
				if len(task.TaskToken) > 0 {
					record(fmt.Sprintf("workflow/%s/%d", task.GetWorkflowExecution().GetRunId(), task.StartedEventId))
				}
			case *wf.PollActivityTaskQueueResponse:
				if len(task.TaskToken) > 0 {
					if heartbeat {
						mu.Lock()
						if originalToken == nil {
							originalToken = bytes.Clone(task.TaskToken)
						}
						mu.Unlock()
					}
					record("activity/" + task.GetWorkflowExecution().GetRunId() + "/" + task.ActivityId)
				}
			}
			return nil
		}
		opts.ConnectionOptions.DialOptions = []grpc.DialOption{grpc.WithChainUnaryInterceptor(observe)}
	}
	cli, err := client.DialContext(ctx, opts)
	require.NoError(t, err)
	defer cli.Close()
	if loss && finish {
		raw, err := os.ReadFile(prefix + ".run")
		require.NoError(t, err)
		desc, err := cli.DescribeWorkflowExecution(ctx, fmt.Sprintf("migration-%d", ids[0]), string(raw))
		require.NoError(t, err)
		require.Len(t, desc.PendingActivities, 1)
		p := desc.PendingActivities[0]
		require.Equal(t, enums.PENDING_ACTIVITY_STATE_STARTED, p.GetState())
		require.EqualValues(t, 1, p.GetAttempt())
		require.Equal(t, queue+"-pause-"+strings.TrimPrefix(stage, "finish-"), p.GetLastWorkerIdentity())
		want, err := converter.GetDefaultDataConverter().ToPayloads(progress)
		require.NoError(t, err)
		require.True(t, proto.Equal(want, p.GetHeartbeatDetails()))
		require.NotNil(t, p.GetLastHeartbeatTime())
		if live || os.Getenv("MIGRATION_CRASH") == "true" {
			data, err := os.ReadFile(prefix + ".pending.pb")
			require.NoError(t, err)
			var prior workflowpb.PendingActivityInfo
			require.NoError(t, proto.Unmarshal(data, &prior))
			require.Equal(t, prior.GetActivityId(), p.GetActivityId())
			require.True(t, proto.Equal(prior.GetLastStartedTime(), p.GetLastStartedTime()))
			require.True(t, proto.Equal(prior.GetLastHeartbeatTime(), p.GetLastHeartbeatTime()))
			require.True(t, proto.Equal(prior.GetHeartbeatDetails(), p.GetHeartbeatDetails()))
			t.Logf("Migration recovered heartbeat stage=%s run=%s activity=%s attempt=%d", stage, raw, p.GetActivityId(), p.GetAttempt())
		}
	}
	w := worker.New(cli, queue, worker.Options{DisableEagerActivities: true, LocalActivityWorkerOnly: pause && !loss})
	seed := completedMigrationSeed
	if heartbeat {
		seed = heartbeatMigrationSeed
	}
	if loss {
		seed = lostMigrationSeed
	}
	w.RegisterWorkflowWithOptions(seed, workflow.RegisterOptions{Name: kind})
	w.RegisterActivityWithOptions(func(ctx context.Context, input []byte) ([]byte, error) {
		if matching {
			info := activity.GetInfo(ctx)
			record("execute/" + info.WorkflowExecution.RunID + "/" + info.ActivityID)
		}
		if loss && finish {
			var saved []byte
			if err := activity.GetHeartbeatDetails(ctx, &saved); err != nil {
				return nil, fmt.Errorf("missing saved progress: %w", err)
			}
			if activity.GetInfo(ctx).Attempt != 2 || !bytes.Equal(saved, progress) {
				return nil, fmt.Errorf("unexpected retry attempt or progress")
			}
		} else if heartbeat {
			activity.RecordHeartbeat(ctx, progress)
			begun <- activity.GetInfo(ctx)
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return append([]byte("result:"), input...), nil
	}, activity.RegisterOptions{Name: "TransformSeed"})
	require.NoError(t, w.Start())
	stop := sync.OnceFunc(w.Stop)
	defer stop()
	wantDeliveries := map[string]int{}
	runs := map[string]string{}
	input := []byte("seed\x00\xff" + ns)
	for _, n := range ids {
		id := fmt.Sprintf("migration-%d", n)
		var run client.WorkflowRun
		if finish {
			raw, err := os.ReadFile(prefix + ".run")
			require.NoError(t, err)
			require.NotEmpty(t, raw)
			run = cli.GetWorkflow(ctx, id, string(raw))
		} else {
			run, err = cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: queue, WorkflowExecutionTimeout: 2 * time.Minute}, kind, input)
			require.NoError(t, err)
		}
		var prefixEvents []*historypb.HistoryEvent
		if heartbeat && !finish {
			var info activity.Info
			select {
			case info = <-begun:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			require.Equal(t, id, info.WorkflowExecution.ID)
			require.Equal(t, run.GetRunID(), info.WorkflowExecution.RunID)
			require.EqualValues(t, 1, info.Attempt)
			mu.Lock()
			validToken := len(originalToken) > 0 && bytes.Equal(originalToken, info.TaskToken)
			mu.Unlock()
			require.True(t, validToken)
			want, err := converter.GetDefaultDataConverter().ToPayloads(progress)
			require.NoError(t, err)
			pending := func() *workflowpb.PendingActivityInfo {
				d, err := cli.DescribeWorkflowExecution(ctx, id, run.GetRunID())
				require.NoError(t, err)
				require.Equal(t, run.GetRunID(), d.GetWorkflowExecutionInfo().GetExecution().GetRunId())
				require.Len(t, d.PendingActivities, 1)
				p := d.PendingActivities[0]
				require.Equal(t, enums.PENDING_ACTIVITY_STATE_STARTED, p.GetState())
				require.Equal(t, info.ActivityID, p.GetActivityId())
				require.EqualValues(t, 1, p.GetAttempt())
				require.Equal(t, identity, p.GetLastWorkerIdentity())
				return p
			}
			before := pending()
			for deadline := time.Now().Add(10 * time.Second); before.GetLastHeartbeatTime() == nil && time.Now().Before(deadline); {
				time.Sleep(100 * time.Millisecond)
				before = pending()
			}
			require.NotNil(t, before.GetLastHeartbeatTime())
			require.True(t, proto.Equal(want, before.GetHeartbeatDetails()))
			it := cli.GetWorkflowHistory(ctx, id, run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			for it.HasNext() {
				e, err := it.Next()
				require.NoError(t, err)
				prefixEvents = append(prefixEvents, e)
			}
			require.Contains(t, []int{5, 6}, len(prefixEvents))
			if loss {
				if live || os.Getenv("MIGRATION_CRASH") == "true" {
					data, err := proto.Marshal(before)
					require.NoError(t, err)
					require.NoError(t, os.WriteFile(prefix+".pending.pb", data, 0600))
				}
				require.Len(t, prefixEvents, 5)
				require.Equal(t, info.ActivityID, prefixEvents[4].GetActivityTaskScheduledEventAttributes().GetActivityId())
				data, err := proto.Marshal(&historypb.History{Events: prefixEvents})
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(prefix+".before.pb", data, 0600))
				require.NoError(t, os.WriteFile(prefix+".run", []byte(run.GetRunID()), 0600))
				mu.Lock()
				defer mu.Unlock()
				require.Zero(t, completions)
				require.Equal(t, map[string]int{
					fmt.Sprintf("workflow/%s/%d", run.GetRunID(), prefixEvents[2].EventId): 1,
					"activity/" + run.GetRunID() + "/" + info.ActivityID:                   1,
					"execute/" + run.GetRunID() + "/" + info.ActivityID:                    1,
				}, deliveries)
				// Deliberately bypass SDK shutdown while the activity is blocked.
				os.Exit(74)
			}
			if stage != "control" {
				require.NoError(t, os.WriteFile(prefix+".ready", nil, 0600))
				for {
					if _, err := os.Stat(prefix + ".release"); err == nil {
						break
					}
					require.NoError(t, ctx.Err())
					time.Sleep(100 * time.Millisecond)
				}
			}
			after := pending()
			require.True(t, proto.Equal(before.GetLastHeartbeatTime(), after.GetLastHeartbeatTime()), "heartbeat time: %v -> %v", before.GetLastHeartbeatTime(), after.GetLastHeartbeatTime())
			require.True(t, proto.Equal(before.GetLastStartedTime(), after.GetLastStartedTime()))
			require.True(t, proto.Equal(want, after.GetHeartbeatDetails()))
			close(release)
		}
		if pause {
			it := cli.GetWorkflowHistory(ctx, id, run.GetRunID(), true, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			var before historypb.History
			for len(before.Events) < 5 {
				require.True(t, it.HasNext())
				event, err := it.Next()
				require.NoError(t, err)
				before.Events = append(before.Events, event)
			}
			scheduled := before.Events[4].GetActivityTaskScheduledEventAttributes()
			require.Equal(t, queue, scheduled.GetTaskQueue().GetName())
			stop()
			mu.Lock()
			defer mu.Unlock()
			require.Equal(t, map[string]int{fmt.Sprintf("workflow/%s/%d", run.GetRunID(), before.Events[2].EventId): 1}, deliveries)
			waitForMigrationTask(t, ctx, queue, id, run.GetRunID(), before.Events[4].EventId)
			data, err := proto.Marshal(&before)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(prefix+".before.pb", data, 0600))
			require.NoError(t, os.WriteFile(prefix+".run", []byte(run.GetRunID()), 0600))
			t.Logf("Migration durable pause %s id=%s run=%s scheduled=%d deliveries=0", stage, id, run.GetRunID(), before.Events[4].EventId)
			return
		}
		var result []byte
		require.NoError(t, run.Get(ctx, &result))
		require.Equal(t, append([]byte("completed:result:activity:"), input...), result)
		runs[id] = run.GetRunID()
		it := cli.GetWorkflowHistory(ctx, id, run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		var h historypb.History
		var types []enums.EventType
		for it.HasNext() {
			e, err := it.Next()
			require.NoError(t, err)
			h.Events = append(h.Events, e)
			types = append(types, e.EventType)
		}
		e := h.Events
		require.Len(t, e, 11)
		if finish {
			data, err := os.ReadFile(prefix + ".before.pb")
			require.NoError(t, err)
			var before historypb.History
			require.NoError(t, proto.Unmarshal(data, &before))
			require.True(t, proto.Equal(&before, &historypb.History{Events: e[:5]}), "scheduled history changed")
		}
		start := e[0].GetWorkflowExecutionStartedEventAttributes()
		require.Equal(t, id, start.GetWorkflowId())
		require.Equal(t, run.GetRunID(), start.GetOriginalExecutionRunId())
		require.Equal(t, kind, start.GetWorkflowType().GetName())
		require.Equal(t, queue, start.GetTaskQueue().GetName())
		scheduled := e[4].GetActivityTaskScheduledEventAttributes()
		require.Equal(t, "TransformSeed", scheduled.GetActivityType().GetName())
		require.Equal(t, queue, scheduled.GetTaskQueue().GetName())
		started := e[5].GetActivityTaskStartedEventAttributes()
		require.Equal(t, e[4].EventId, started.GetScheduledEventId())
		if loss {
			require.EqualValues(t, 2, started.GetAttempt())
			require.Equal(t, enums.TIMEOUT_TYPE_HEARTBEAT, started.GetLastFailure().GetTimeoutFailureInfo().GetTimeoutType())
		} else {
			require.EqualValues(t, 1, started.GetAttempt())
		}
		done := e[6].GetActivityTaskCompletedEventAttributes()
		require.Equal(t, e[4].EventId, done.GetScheduledEventId())
		require.Equal(t, e[5].EventId, done.GetStartedEventId())
		completed := e[10].GetWorkflowExecutionCompletedEventAttributes()
		if heartbeat {
			require.Equal(t, identity, started.GetIdentity())
			require.Equal(t, identity, done.GetIdentity())
			for i, event := range prefixEvents {
				require.True(t, proto.Equal(event, e[i]), "event %d changed", i+1)
			}
			data, err := proto.Marshal(&h)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(prefix+".history.pb", data, 0600))
		}
		for _, index := range []int{2, 8} {
			require.NotNil(t, e[index].GetWorkflowTaskStartedEventAttributes())
			if !finish || index == 8 {
				wantDeliveries[fmt.Sprintf("workflow/%s/%d", run.GetRunID(), e[index].EventId)] = 1
			}
		}
		for _, key := range []string{"activity/", "execute/"} {
			wantDeliveries[key+run.GetRunID()+"/"+scheduled.GetActivityId()] = 1
		}
		// Compare the event sequence and encoded payloads, excluding per-run IDs and times.
		semantic := []any{types, scheduled.GetActivityId(), start.GetInput(), scheduled.GetInput(), done.GetResult(), completed.GetResult()}
		for i, prefix := range []string{"", "activity:", "result:activity:", "completed:result:activity:"} {
			want, err := converter.GetDefaultDataConverter().ToPayloads(append([]byte(prefix), input...))
			require.NoError(t, err)
			require.True(t, proto.Equal(want, semantic[i+2].(proto.Message)), "payload %d", i)
		}
		data, err := json.Marshal(semantic)
		require.NoError(t, err)
		path := filepath.Join(dir, "go-completed-control.json")
		if fresh {
			path = filepath.Join(dir, "fresh-control.json")
		}
		if stage == "finish-control" || (writer == "go" && !finish && (!heartbeat || stage == "control")) {
			require.NoError(t, os.WriteFile(path, data, 0600))
		} else {
			control, err := os.ReadFile(path)
			require.NoError(t, err)
			require.JSONEq(t, string(control), string(data))
			raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(&h)
			require.NoError(t, err)
			file := filepath.Join(dir, "rust-writer-"+run.GetRunID()+".pb")
			if finish || heartbeat {
				file = prefix + ".after.pb"
			}
			require.NoError(t, os.WriteFile(file, raw, 0600))
		}
		if fresh {
			prior := "control"
			if writer == "rust" {
				prior = "rust"
			}
			base := filepath.Join(dir, ns+"-"+prior)
			oldRun, err := os.ReadFile(base + ".run")
			require.NoError(t, err)
			require.NotEqual(t, string(oldRun), run.GetRunID())
			oldData, err := os.ReadFile(base + ".history.pb")
			require.NoError(t, err)
			var original, reread historypb.History
			require.NoError(t, proto.Unmarshal(oldData, &original))
			oldID := original.Events[0].GetWorkflowExecutionStartedEventAttributes().GetWorkflowId()
			it := cli.GetWorkflowHistory(ctx, oldID, string(oldRun), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
			for it.HasNext() {
				event, err := it.Next()
				require.NoError(t, err)
				reread.Events = append(reread.Events, event)
			}
			require.True(t, proto.Equal(&original, &reread), "completed retry history changed")
			t.Logf("Migration fresh workflow verified history=%s new=%s recovered=%s events=%d", writer, run.GetRunID(), oldRun, len(reread.Events))
		}
		t.Logf("Migration completed writer verified writer=%s id=%s run=%s events=%d", writer, id, run.GetRunID(), len(e))
	}
	stop()
	if matching {
		mu.Lock()
		defer mu.Unlock()
		require.Equal(t, wantDeliveries, deliveries)
		if heartbeat {
			require.Equal(t, 1, completions)
			if loss {
				t.Logf("Migration heartbeat retry verified stage=%s runs=%v attempt=2 timeout=heartbeat progress=restored completions=%d", stage, runs, completions)
			} else {
				t.Logf("Migration heartbeat verified stage=%s runs=%v attempt=1 original_token=true completions=%d", stage, runs, completions)
			}
		}
		t.Logf("Migration deliveries verified writer=%s stage=%s workflow_tasks=%d activity_tasks=%d executions=%d", writer, stage, len(deliveries)-2*len(ids), len(ids), len(ids))
	}
	if writer == "rust" && !inflight {
		data, err := json.Marshal(runs)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, "completed.json"), data, 0600))
	}
}

// Read the private queue only. A scheduled event alone does not prove Matching
// has persisted the activity before the service processes are replaced.
func waitForMigrationTask(t *testing.T, ctx context.Context, queue, id, run string, event int64) {
	t.Helper()
	require.Equal(t, "temporal_business_ids", os.Getenv("DBNAME"))
	key := hex.EncodeToString([]byte(queue))
	for deadline := time.Now().Add(25 * time.Second); time.Now().Before(deadline); time.Sleep(300 * time.Millisecond) {
		var cmd *exec.Cmd
		var selectRows string
		switch os.Getenv("SQL_PORT") {
		case "33306":
			selectRows = "SELECT HEX(data) FROM %s WHERE LOCATE(UNHEX('" + key + "'),task_queue_id)>0"
			cmd = exec.CommandContext(ctx, "mysql", "--no-defaults", "-N", "-B", "-h", "127.0.0.1", "-P", "33306", "-u", "root", "temporal_business_ids")
			cmd.Env = append(os.Environ(), "MYSQL_PWD="+os.Getenv("SQL_PASSWORD"))
		case "5432":
			selectRows = "SELECT encode(data,'hex') FROM %s WHERE position(decode('" + key + "','hex') in task_queue_id)>0"
			cmd = exec.CommandContext(ctx, "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-p", "5432", "-U", "temporal", "temporal_business_ids")
			cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
		default:
			t.Fatal("unexpected SQL port")
		}
		cmd.Stdin = strings.NewReader(fmt.Sprintf(selectRows+" UNION ALL "+selectRows+";\n", "tasks", "tasks_v2"))
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", out)
		matches := 0
		for _, row := range strings.Fields(string(out)) {
			data, err := hex.DecodeString(row)
			require.NoError(t, err)
			var task persistencespb.AllocatedTaskInfo
			require.NoError(t, proto.Unmarshal(data, &task))
			info := task.GetData()
			if info.GetWorkflowId() == id && info.GetRunId() == run && info.GetScheduledEventId() == event {
				matches++
			}
		}
		if matches > 0 {
			require.Equal(t, 1, matches)
			return
		}
	}
	t.Fatalf("missing durable activity %s/%s event %d", id, run, event)
}
