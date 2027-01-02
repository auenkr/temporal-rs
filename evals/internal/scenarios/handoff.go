package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/server/api/historyservice/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

type storedRun struct {
	shard     int32
	epoch     int64
	nodes     int
	next      int64
	root      *persistencepb.ChasmNodeMetadata
	nodeBytes string
}

// Read the authoritative PostgreSQL row without altering ownership or CHASM.
func inspectRun(ctx context.Context, ns string, run client.WorkflowRun) (storedRun, error) {
	return inspectNodes(ctx, ns, run, 0)
}

func inspectNodes(ctx context.Context, ns string, run client.WorkflowRun, expectedCallbacks int) (storedRun, error) {
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-F", " ", "-v", "ON_ERROR_STOP=1",
		"-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"),
		"-d", os.Getenv("DBNAME"), "-v", "ns="+ns, "-v", "wid="+run.GetID(), "-v", "rid="+run.GetRunID())
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stdin = strings.NewReader(`SELECT e.shard_id, s.range_id, count(c.chasm_path), e.next_event_id,
coalesce(max(encode(c.metadata,'hex')) FILTER (WHERE octet_length(c.chasm_path)=0),'-'),
encode(convert_to(jsonb_agg(to_jsonb(c) ORDER BY c.chasm_path)::text,'UTF8'),'hex'),
count(*) FILTER (WHERE starts_with(convert_from(c.chasm_path,'UTF8'),'Callbacks#'))
FROM executions e JOIN shards s USING (shard_id)
LEFT JOIN chasm_node_maps c USING (shard_id, namespace_id, workflow_id, run_id)
WHERE e.namespace_id=uuid_send(:'ns'::uuid) AND e.workflow_id=:'wid' AND e.run_id=uuid_send(:'rid'::uuid)
GROUP BY e.shard_id,s.range_id,e.next_event_id;`)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return storedRun{}, fmt.Errorf("read execution: %w (%s)", err, out)
	}
	var row storedRun
	var metadata string
	var callbacks int
	if _, err := fmt.Sscan(string(out), &row.shard, &row.epoch, &row.nodes, &row.next, &metadata, &row.nodeBytes, &callbacks); err != nil {
		return row, fmt.Errorf("invalid execution row %q: %w", out, err)
	}
	if metadata == "-" || (expectedCallbacks == 0 && row.nodes != 1) || callbacks != expectedCallbacks {
		return row, fmt.Errorf("unexpected CHASM tree: nodes=%d callbacks=%d root present=%t", row.nodes, callbacks, metadata != "-")
	}
	data, err := hex.DecodeString(metadata)
	if err != nil {
		return row, err
	}
	row.root = &persistencepb.ChasmNodeMetadata{}
	if err := proto.Unmarshal(data, row.root); err != nil {
		return row, err
	}
	if row.root.GetComponentAttributes() == nil {
		return row, fmt.Errorf("workflow root has no component attributes")
	}
	fmt.Printf("namespace=%s workflow=%s run=%s shard=%d range=%d chasm_nodes=%d next=%d root=%v\n", ns, run.GetID(), run.GetRunID(), row.shard, row.epoch, row.nodes, row.next, row.root)
	return row, nil
}

func HistoryHandoff(original string) Scenario {
	return Scenario{Name: "history_handoff", Once: true, Run: func(ctx context.Context, env *Env) error {
		ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
		if err != nil {
			return err
		}
		id := ns.GetNamespaceInfo().GetId()
		input := uuid.NewString()
		run, err := env.start(ctx, completeWorkflow, input)
		if err != nil {
			return err
		}
		var result string
		if err := run.Get(ctx, &result); err != nil {
			return err
		}
		if result != "completed:"+input {
			return fmt.Errorf("initial result %q", result)
		}
		var taskCheck taskReadback
		if os.Getenv("GITHUB_ACTIONS") == "true" && os.Getenv("LEGACY_DLQ_CONFIG") != "" {
			return historyBaseline(ctx, env, original, id, run, result, &taskCheck)
		}
		if os.Getenv("GITHUB_ACTIONS") == "true" && (os.Getenv("DBNAME") == "temporal_baseline" || os.Getenv("DBNAME") == "temporal_rust_history") {
			if err := historyBaseline(ctx, env, original, id, run, result, &taskCheck); err != nil {
				return err
			}
			if err := rawCursorHandoff(ctx, env, original, id, run); err != nil {
				return err
			}
		}
		swap := func(impl string, run client.WorkflowRun) (storedRun, error) {
			before, err := inspectRun(ctx, id, run)
			if err != nil {
				return before, err
			}
			snapshot, err := pollRun(ctx, id, run, before)
			if err != nil {
				return before, err
			}
			if err := env.Cluster.SwapHistory(ctx, impl); err != nil {
				return before, err
			}
			after, err := inspectRun(ctx, id, run)
			if err != nil {
				return after, err
			}
			if before.shard != after.shard || after.epoch <= before.epoch || before.next != after.next || !proto.Equal(before.root, after.root) {
				return after, fmt.Errorf("invalid shard handoff %+v -> %+v", before, after)
			}
			reloaded, err := pollRun(ctx, id, run, after)
			if err != nil {
				return after, err
			}
			if !proto.Equal(snapshot, reloaded) {
				return after, fmt.Errorf("poll changed across History takeover: %v -> %v", snapshot, reloaded)
			}
			return after, nil
		}
		for _, impl := range []string{cluster.Go, original, cluster.Go} {
			pending, err := acceptBeforeHandoff(ctx, env)
			if err != nil {
				return err
			}
			updated, err := env.start(ctx, updateWorkflow)
			if err != nil {
				return err
			}
			updateID := uuid.NewString()
			args, err := converter.GetDefaultDataConverter().ToPayloads(2)
			if err != nil {
				return err
			}
			requestID := uuid.NewString()
			if err := callbackUpdate(ctx, env, updated, updateID, requestID, args); err != nil {
				return err
			}
			handle, err := env.Client.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
				WorkflowID: updated.GetID(), RunID: updated.GetRunID(), UpdateID: updateID,
				UpdateName: addUpdate, Args: []any{2}, WaitForStage: client.WorkflowUpdateStageCompleted,
			})
			if err != nil {
				return err
			}
			var total int
			if err := handle.Get(ctx, &total); err != nil {
				return err
			}
			if err := equal("original update outcome", total, 2); err != nil {
				return err
			}
			before, err := inspectRun(ctx, id, updated)
			if err != nil {
				return err
			}
			row, err := swap(impl, run)
			if err != nil {
				return err
			}
			if err := reread(ctx, env.Namespace, id, run, impl, row, result); err != nil {
				return err
			}
			if err := pending.complete(ctx, env); err != nil {
				return fmt.Errorf("%s accepted update takeover: %w", impl, err)
			}
			if err := retryCompletedUpdate(ctx, env, updated, updateID); err != nil {
				return fmt.Errorf("%s History takeover: %w", impl, err)
			}
			if err := callbackUpdate(ctx, env, updated, updateID, requestID, args); err != nil {
				return err
			}
			after, err := inspectRun(ctx, id, updated)
			if err != nil {
				return err
			}
			if before.shard != after.shard || after.epoch <= before.epoch || before.next != after.next {
				return fmt.Errorf("%s update takeover: range %d -> %d, next event %d -> %d", impl, before.epoch, after.epoch, before.next, after.next)
			}
			if err := env.Client.SignalWorkflow(ctx, updated.GetID(), updated.GetRunID(), finishSignal, nil); err != nil {
				return err
			}
			if err := wantResult(ctx, updated, 2); err != nil {
				return err
			}
			for _, kind := range []enumspb.EventType{enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED} {
				if err := env.wantEvents(ctx, updated, kind, 1); err != nil {
					return err
				}
			}
		}
		if taskCheck.request != nil {
			if err := taskCheck.verifyGo(ctx); err != nil {
				return err
			}
		}
		// Go owns the shard now. Each pass starts a run without a worker,
		// lets the next host finish it and reloads on the original creator.
		var goRoot *persistencepb.ChasmNodeMetadata
		for _, pair := range [][2]string{{original, cluster.Go}, {cluster.Go, original}} {
			if goRoot != nil {
				if err := env.Cluster.SwapHistory(ctx, original); err != nil {
					return err
				}
			}
			queue := "takeover-" + uuid.NewString()
			input = uuid.NewString()
			run, err = env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: queue}, completeWorkflow, input)
			if err != nil {
				return err
			}
			open, err := swap(pair[0], run)
			if err != nil {
				return err
			}
			if open.next != 3 {
				return fmt.Errorf("unexpected next event before first poll: %d", open.next)
			}
			if goRoot == nil {
				goRoot = open.root
			} else if !proto.Equal(goRoot, open.root) {
				return fmt.Errorf("new run root differs: Go %v, candidate %v", goRoot, open.root)
			}
			w := worker.New(env.Client, queue, worker.Options{})
			w.RegisterWorkflow(completeWorkflow)
			if err := w.Start(); err != nil {
				return err
			}
			defer w.Stop()
			if err := run.Get(ctx, &result); err != nil {
				return err
			}
			row, err := swap(pair[1], run)
			if err != nil {
				return err
			}
			if row.next != 6 || !proto.Equal(open.root, row.root) {
				return fmt.Errorf("unexpected completion next=%d, root before=%v after=%v", row.next, open.root, row.root)
			}
			if err := reread(ctx, env.Namespace, id, run, pair[1], row, "completed:"+input); err != nil {
				return err
			}
		}
		return searchAttributeHandoff(ctx, env, id, original)
	}}
}

// Each host writes an upsert. The next host must return it to a worker and
// through both the public description and reverse history.
func searchAttributeHandoff(ctx context.Context, env *Env, ns, original string) error {
	w := resetWorkflow{env: env, namespaceID: ns, id: uuid.NewString(), queue: "upsert-" + uuid.NewString()}
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: w.id, TaskQueue: w.queue}, "upsert")
	if err != nil {
		return err
	}
	const key = "TemporalChangeVersion"
	service := env.Client.WorkflowService()
	runID := run.GetRunID()
	task, err := w.poll(ctx, runID)
	if err != nil {
		return err
	}
	for i, next := range []string{cluster.Go, original} {
		want := fmt.Sprintf("handoff-%d", i+1)
		payload, err := converter.GetDefaultDataConverter().ToPayload([]string{want})
		if err != nil {
			return err
		}
		attrs := &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{key: payload}}
		command := &commandpb.Command{
			CommandType: enumspb.COMMAND_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES,
			Attributes: &commandpb.Command_UpsertWorkflowSearchAttributesCommandAttributes{
				UpsertWorkflowSearchAttributesCommandAttributes: &commandpb.UpsertWorkflowSearchAttributesCommandAttributes{SearchAttributes: attrs},
			},
		}
		if _, err := service.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
			Namespace: env.Namespace, TaskToken: task.GetTaskToken(), Commands: []*commandpb.Command{command},
		}); err != nil {
			return fmt.Errorf("upsert %s: %w", want, err)
		}
		if err := env.Cluster.SwapHistory(ctx, next); err != nil {
			return err
		}
		var description *workflowservice.DescribeWorkflowExecutionResponse
		if err := eventually(ctx, 15*time.Second, func() error {
			description, err = env.Client.DescribeWorkflowExecution(ctx, w.id, runID)
			return err
		}); err != nil {
			return err
		}
		check := func(source string, attrs *commonpb.SearchAttributes) error {
			value := attrs.GetIndexedFields()[key]
			var got []string
			if value == nil || string(value.Metadata["type"]) != "KeywordList" || converter.GetDefaultDataConverter().FromPayload(value, &got) != nil || !slices.Equal(got, []string{want}) {
				return fmt.Errorf("%s %s: want typed %s, got %v", next, source, want, value)
			}
			return nil
		}
		if err := check("describe", description.GetWorkflowExecutionInfo().GetSearchAttributes()); err != nil {
			return err
		}
		reverse, err := service.GetWorkflowExecutionHistoryReverse(ctx, &workflowservice.GetWorkflowExecutionHistoryReverseRequest{
			Namespace: env.Namespace, Execution: w.execution(runID), MaximumPageSize: 100,
		})
		if err != nil {
			return err
		}
		events := reverse.GetHistory().GetEvents()
		if len(events) == 0 {
			return fmt.Errorf("%s empty reverse history", next)
		}
		if err := check("reverse", events[0].GetUpsertWorkflowSearchAttributesEventAttributes().GetSearchAttributes()); err != nil {
			return err
		}
		if err := w.signal(ctx, runID, want); err != nil {
			return err
		}
		task, err = w.poll(ctx, runID)
		if err != nil {
			return err
		}
		var latest *commonpb.SearchAttributes
		for _, event := range task.GetHistory().GetEvents() {
			if upsert := event.GetUpsertWorkflowSearchAttributesEventAttributes(); upsert != nil {
				latest = upsert.GetSearchAttributes()
			}
		}
		if err := check("worker replay", latest); err != nil {
			return err
		}
	}
	_, err = service.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Namespace: env.Namespace, TaskToken: task.GetTaskToken(), Commands: []*commandpb.Command{{
			CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
			Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
				CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{},
			},
		}},
	})
	return err
}

func pollRun(ctx context.Context, ns string, run client.WorkflowRun, row storedRun) (*historyservice.PollMutableStateResponse, error) {
	conn, err := historyConn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	h := historyservice.NewHistoryServiceClient(conn)
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	request := &historyservice.PollMutableStateRequest{
		NamespaceId: ns,
		Execution:   &commonpb.WorkflowExecution{WorkflowId: run.GetID()},
	}
	state, err := h.PollMutableState(ctx, request)
	if err != nil {
		return nil, fmt.Errorf("poll current run: %w", err)
	}
	if state.GetExecution().GetRunId() != run.GetRunID() || state.GetNextEventId() != row.next || len(state.GetCurrentBranchToken()) == 0 {
		return nil, fmt.Errorf("poll disagrees with stored run %s next=%d: %v", run.GetRunID(), row.next, state)
	}
	histories := state.GetVersionHistories()
	index := int(histories.GetCurrentVersionHistoryIndex())
	if index < 0 || index >= len(histories.GetHistories()) {
		return nil, fmt.Errorf("invalid poll histories %v", histories)
	}
	items := histories.GetHistories()[index].GetItems()
	if len(items) == 0 {
		return nil, fmt.Errorf("missing version history items")
	}
	request.Execution.RunId = run.GetRunID()
	request.VersionHistoryItem = items[len(items)-1]
	request.CurrentBranchToken = state.GetCurrentBranchToken()
	request.ExpectedNextEventId = row.next - 1
	if state.GetWorkflowStatus() == enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED {
		// A closed run must return immediately even at the end of history.
		request.ExpectedNextEventId = row.next
	}
	explicit, err := h.PollMutableState(ctx, request)
	if err != nil {
		return nil, fmt.Errorf("poll explicit run: %w", err)
	}
	if !proto.Equal(state, explicit) {
		return nil, fmt.Errorf("current and explicit poll disagree: %v vs %v", state, explicit)
	}
	return state, nil
}

func reread(ctx context.Context, namespace, ns string, run client.WorkflowRun, impl string, row storedRun, want string) error {
	return rereadSignal(ctx, namespace, ns, run, impl, row, want, "", false)
}

func rereadSignal(ctx context.Context, namespace, ns string, run client.WorkflowRun, impl string, row storedRun, want, signalID string, idle bool) error {
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	h := historyservice.NewHistoryServiceClient(conn)
	for _, lookup := range []*historyservice.DescribeHistoryHostRequest{
		{ShardId: row.shard},
		{NamespaceId: ns, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: run.GetID()}},
	} {
		host, err := h.DescribeHistoryHost(ctx, lookup)
		if err != nil {
			return err
		}
		if !slices.Contains(host.ShardIds, row.shard) || int(host.GetShardsNumber()) != len(host.ShardIds) || host.GetAddress() == "" {
			return fmt.Errorf("%s invalid host for shard %d: %v", impl, row.shard, host)
		}
		cache := host.GetNamespaceCache()
		if cache.GetItemsInCacheByIdCount() == 0 || cache.GetItemsInCacheByNameCount() == 0 {
			return fmt.Errorf("%s empty namespace cache %v", impl, cache)
		}
	}
	getShard := func() (int64, error) {
		reply, err := h.GetShard(ctx, &historyservice.GetShardRequest{ShardId: row.shard})
		if err != nil {
			return 0, err
		}
		if reply.GetShardInfo().GetShardId() != row.shard {
			return 0, fmt.Errorf("unexpected shard %v", reply.GetShardInfo())
		}
		return reply.GetShardInfo().GetRangeId(), nil
	}
	epoch, err := getShard()
	if err != nil {
		return err
	}
	if epoch != row.epoch {
		return fmt.Errorf("%s GetShard range %d, stored %d", impl, epoch, row.epoch)
	}
	if _, err := h.CloseShard(ctx, &historyservice.CloseShardRequest{ShardId: row.shard}); err != nil {
		return err
	}
	if err := eventually(ctx, 15*time.Second, func() error {
		if _, err := pollRun(ctx, ns, run, row); err != nil {
			return err
		}
		next, err := getShard()
		if err != nil {
			return err
		}
		if next <= epoch {
			return fmt.Errorf("%s shard range did not advance after close: %d -> %d", impl, epoch, next)
		}
		return nil
	}); err != nil {
		return err
	}
	request := &workflowservice.GetWorkflowExecutionHistoryRequest{
		Namespace:       namespace,
		Execution:       &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()},
		MaximumPageSize: 1, HistoryEventFilterType: enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT,
	}
	var events []*historypb.HistoryEvent
	for page := 1; ; page++ {
		if page > 10 {
			return fmt.Errorf("history pagination did not finish")
		}
		response, err := h.GetWorkflowExecutionHistory(ctx, &historyservice.GetWorkflowExecutionHistoryRequest{NamespaceId: ns, Request: request})
		if err != nil {
			return err
		}
		history := response.GetHistory()
		if history == nil {
			history = response.GetResponse().GetHistory()
		}
		events = append(events, history.GetEvents()...)
		request.NextPageToken = response.GetResponse().GetNextPageToken()
		if len(request.NextPageToken) == 0 {
			break
		}
	}
	wantTypes := []enumspb.EventType{enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED, enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED}
	signalIndex := 2
	if idle {
		wantTypes = slices.Insert(wantTypes, 2, enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED, enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED)
		signalIndex = 4
	}
	if signalID != "" {
		wantTypes = slices.Insert(wantTypes, signalIndex, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED)
	}
	if len(events) != len(wantTypes) {
		return fmt.Errorf("reread got %d events", len(events))
	}
	for i, event := range events {
		if event.EventId != int64(i+1) || event.EventType != wantTypes[i] {
			return fmt.Errorf("reread unexpected event %d: %v", i, event.EventType)
		}
	}
	var got string
	if signalID != "" {
		signal := events[signalIndex].GetWorkflowExecutionSignaledEventAttributes()
		if signal.GetRequestId() != signalID || signal.GetSignalName() != finishSignal || converter.GetDefaultDataConverter().FromPayloads(signal.GetInput(), &got) != nil || got != want {
			return fmt.Errorf("incorrect persisted callback signal %v", signal)
		}
	}
	if err := converter.GetDefaultDataConverter().FromPayloads(events[len(events)-1].GetWorkflowExecutionCompletedEventAttributes().GetResult(), &got); err != nil {
		return err
	}
	if got != want {
		return fmt.Errorf("reread result %q, want %q", got, want)
	}
	// Attribute only the original owner inside the direct baseline window.
	if ctx.Value(historyWindow{}) != nil && os.Getenv("EVALS_SCENARIO") == "history_handoff" && os.Getenv("LEGACY_DLQ_CONFIG") == "" {
		reverse, err := h.GetWorkflowExecutionHistoryReverse(ctx, &historyservice.GetWorkflowExecutionHistoryReverseRequest{
			NamespaceId: ns, Request: &workflowservice.GetWorkflowExecutionHistoryReverseRequest{Namespace: namespace, Execution: request.Execution, MaximumPageSize: 100},
		})
		page := reverse.GetResponse()
		if err != nil || len(page.GetHistory().GetEvents()) != len(events) || len(page.GetNextPageToken()) != 0 {
			return fmt.Errorf("%s unexpected reverse history page: %v", impl, err)
		}
		for i, event := range page.History.Events {
			if !proto.Equal(event, events[len(events)-1-i]) {
				return fmt.Errorf("%s reverse history differs at offset %d", impl, i)
			}
		}
	}
	fmt.Printf("direct %s history reread verified %d ordered events and payload for %s\n", impl, len(events), run.GetRunID())
	return nil
}
