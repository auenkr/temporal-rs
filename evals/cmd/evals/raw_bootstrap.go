package main

import (
	"context"
	"fmt"
	"os"
	"slices"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	api "go.temporal.io/api/enums/v1"
	events "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	enums "go.temporal.io/server/api/enums/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
)

type rawBootstrap struct {
	name, ns string
	run      *common.WorkflowExecution
	want     *events.History
	receiver *restoreCluster
	next     *rawBootstrap
	middle   *rawBootstrap
}

func newRawBootstrap(ctx context.Context, source, receiver *restoreCluster, name string) (*rawBootstrap, error) {
	desc, err := source.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
	if err != nil {
		return nil, err
	}
	if os.Getenv("RAW_ACTIVITY_ROOT") == "true" {
		return rawActivityRoot(ctx, source, receiver, name, desc.NamespaceInfo.Id)
	}
	if os.Getenv("RAW_COMPLETED") == "true" {
		run, want, err := closedSnapshotRoot(ctx, source, name, desc.NamespaceInfo.Id, 1, false, false, nil)
		if err != nil {
			return nil, err
		}
		e := want.Events
		if e[2].GetWorkflowTaskStartedEventAttributes().GetScheduledEventId() != 2 || e[3].GetWorkflowTaskCompletedEventAttributes().GetStartedEventId() != 3 || e[4].GetWorkflowExecutionCompletedEventAttributes().GetWorkflowTaskCompletedEventId() != 4 {
			return nil, fmt.Errorf("invalid completion task links")
		}
		return &rawBootstrap{name, desc.NamespaceInfo.Id, run, want, receiver, nil, nil}, nil
	}
	req := smokeStartRequest(name)
	req.WorkflowId = shardOnePrefixed(desc.NamespaceInfo.Id, "gap-bootstrap-")
	start, err := source.workflow.StartWorkflowExecution(ctx, req)
	if err != nil {
		return nil, err
	}
	run := &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: start.RunId}
	if _, err := source.workflow.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{
		Namespace: name, WorkflowExecution: run, Reason: "LOW bootstrap",
	}); err != nil {
		return nil, err
	}
	want, err := fullLocalHistory(ctx, source.workflow, name, run)
	if err != nil || len(want.GetEvents()) != 3 || want.Events[2].GetWorkflowExecutionTerminatedEventAttributes() == nil {
		return nil, fmt.Errorf("invalid bootstrap source history: %v", err)
	}
	return &rawBootstrap{name, desc.NamespaceInfo.Id, run, want, receiver, nil, nil}, nil
}

func (b *rawBootstrap) rows(ctx context.Context) (string, error) {
	id := uuid.MustParse(b.run.RunId)
	return (&workerCluster{restoreCluster: b.receiver}).sql(ctx, fmt.Sprintf(`SELECT
	(SELECT count(*) FROM executions WHERE run_id=decode('%[1]x','hex')),
	(SELECT count(*) FROM current_executions WHERE run_id=decode('%[1]x','hex')),
	(SELECT count(*) FROM executions WHERE run_id=decode('%[1]x','hex') AND shard_id=1 AND next_event_id=%[2]d)`, id[:], len(b.want.Events)+1))
}

func (b *rawBootstrap) absent(ctx context.Context) error {
	if b.middle != nil {
		if err := b.middle.absent(ctx); err != nil {
			return err
		}
	}
	if b.next != nil {
		if err := b.next.absent(ctx); err != nil {
			return err
		}
	}
	rows, err := b.rows(ctx)
	if err != nil || rows != "0|0|0" {
		return fmt.Errorf("bootstrap receiver already populated %q: %v", rows, err)
	}
	fmt.Printf("bootstrap absent run=%s rows=%s before LOW release\n", b.run.RunId, rows)
	return nil
}

func (b *rawBootstrap) verify(ctx context.Context, captured, successor, mid *[]byte) error {
	ctx = metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer conn.Close()
	client := hs.NewHistoryServiceClient(conn)
	request := new(hs.ReplicateWorkflowStateRequest)
	if captured == nil || proto.Unmarshal(*captured, request) != nil || request.NamespaceId != b.ns || request.GetWorkflowState().GetExecutionState().GetRunId() != b.run.RunId {
		return fmt.Errorf("missing captured LOW bootstrap snapshot")
	}
	if b.next != nil {
		return b.verifyChain(ctx, client, request, successor, mid)
	}
	last := b.want.Events[len(b.want.Events)-1]
	wantActivities := int64(1)
	if os.Getenv("RAW_ACTIVITY_PARALLEL") == "true" {
		wantActivities = 2
		if os.Getenv("RAW_ACTIVITY_INTERLEAVED") == "true" {
			wantActivities = 3
		}
	}
	if os.Getenv("RAW_ACTIVITY_ROOT") == "true" && (request.WorkflowState.GetExecutionInfo().GetActivityCount() != wantActivities || len(request.WorkflowState.ActivityInfos) != 0) {
		return fmt.Errorf("snapshot has inconsistent completed activity state")
	}
	wantStatus := api.WORKFLOW_EXECUTION_STATUS_TERMINATED
	if last.GetWorkflowExecutionCompletedEventAttributes() != nil {
		wantStatus = api.WORKFLOW_EXECUTION_STATUS_COMPLETED
	} else if last.GetWorkflowExecutionFailedEventAttributes() != nil {
		wantStatus = api.WORKFLOW_EXECUTION_STATUS_FAILED
	}
	var newer *common.WorkflowExecution
	var newerHistory *events.History
	for replay := 0; replay <= 2; replay++ {
		if replay == 2 && (wantStatus == api.WORKFLOW_EXECUTION_STATUS_COMPLETED || wantStatus == api.WORKFLOW_EXECUTION_STATUS_FAILED) {
			req := smokeStartRequest(b.name)
			req.WorkflowId = b.run.WorkflowId
			req.WorkflowIdReusePolicy = api.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE
			started, err := b.receiver.workflow.StartWorkflowExecution(ctx, req)
			if err != nil || started.GetRunId() == b.run.RunId {
				return fmt.Errorf("start newer bootstrap owner: %v", err)
			}
			newer = &common.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: started.RunId}
			newerHistory, err = fullLocalHistory(ctx, b.receiver.workflow, b.name, newer)
			if err != nil || len(newerHistory.GetEvents()) != 2 {
				return fmt.Errorf("newer bootstrap history: %v", err)
			}
		}
		if replay > 0 {
			before, err := b.storage(ctx)
			if err != nil || before == "" {
				return fmt.Errorf("bootstrap storage before replay: %v", err)
			}
			if _, err := client.ReplicateWorkflowState(ctx, request); err != nil {
				return fmt.Errorf("duplicate LOW snapshot %d: %w", replay, err)
			}
			after, err := b.storage(ctx)
			if err != nil || before != after {
				return fmt.Errorf("duplicate %d rewrote bootstrap rows: %q -> %q: %v", replay, before, after, err)
			}
		}
		expected := "1|1|1"
		if newer != nil {
			expected = "1|0|1"
			current, err := fullLocalHistory(ctx, b.receiver.workflow, b.name, &common.WorkflowExecution{WorkflowId: newer.WorkflowId})
			if err != nil || !proto.Equal(current, newerHistory) {
				return fmt.Errorf("duplicate replaced newer current %s: %v", newer.RunId, err)
			}
			fmt.Printf("bootstrap preserved newer owner=%s unchanged storage\n", newer.RunId)
		}
		rows, err := b.rows(ctx)
		if err != nil || rows != expected {
			return fmt.Errorf("bootstrap receiver rows %q: %v", rows, err)
		}
		got, err := fullLocalHistory(ctx, b.receiver.workflow, b.name, b.run)
		if os.Getenv("RAW_ACTIVITY_ROOT") == "true" {
			id := uuid.MustParse(b.run.RunId)
			pending, readErr := (&workerCluster{restoreCluster: b.receiver}).sql(ctx, fmt.Sprintf("SELECT count(*) FROM activity_info_maps WHERE run_id=decode('%x','hex')", id[:]))
			if readErr != nil || pending != "0" {
				return fmt.Errorf("bootstrap pending activity rows=%s: %v", pending, readErr)
			}
		}
		if err != nil || !proto.Equal(got, b.want) {
			return fmt.Errorf("bootstrap history mismatch after %d duplicates: %v", replay, err)
		}
		if os.Getenv("RAW_ACTIVITY_EXHAUSTED") == "true" {
			resp, err := client.DescribeMutableState(ctx, &hs.DescribeMutableStateRequest{NamespaceId: b.ns, Execution: b.run})
			stored := resp.GetDatabaseMutableState()
			if err != nil || stored.GetExecutionInfo().GetActivityCount() != 1 || len(stored.GetActivityInfos()) != 0 || len(stored.GetBufferedEvents()) != 0 || stored.GetExecutionInfo().GetWorkflowTaskScheduledEventId() != 0 {
				return fmt.Errorf("unexpected work after handled failure replay=%d: %v", replay, err)
			}
		}
		if os.Getenv("RAW_ACTIVITY_MIXED") == "true" {
			resp, err := client.DescribeMutableState(ctx, &hs.DescribeMutableStateRequest{NamespaceId: b.ns, Execution: b.run})
			stored := resp.GetDatabaseMutableState()
			var ids []string
			for _, event := range b.want.Events {
				if signal := event.GetWorkflowExecutionSignaledEventAttributes(); signal != nil {
					ids = append(ids, signal.RequestId)
				}
			}
			slices.Sort(ids)
			sourceIDs := slices.Clone(request.WorkflowState.SignalRequestedIds)
			storedIDs := slices.Clone(stored.GetSignalRequestedIds())
			slices.Sort(sourceIDs)
			slices.Sort(storedIDs)
			if err != nil || len(ids) != 2 || request.WorkflowState.GetExecutionInfo().GetSignalCount() != 2 || stored.GetExecutionInfo().GetSignalCount() != 2 || !slices.Equal(ids, sourceIDs) || !slices.Equal(ids, storedIDs) || len(stored.GetBufferedEvents()) != 0 || len(stored.GetActivityInfos()) != 0 || stored.GetExecutionInfo().GetWorkflowTaskScheduledEventId() != 0 {
				return fmt.Errorf("mixed state after %d duplicates signals=%d ids=%v source=%v expected=%v: %v", replay, stored.GetExecutionInfo().GetSignalCount(), storedIDs, sourceIDs, ids, err)
			}
		}
		state, err := client.GetMutableState(ctx, &hs.GetMutableStateRequest{NamespaceId: b.ns, Execution: b.run})
		branches := state.GetVersionHistories().GetHistories()
		if err != nil || !proto.Equal(state.GetExecution(), b.run) || state.NextEventId != last.EventId+1 || state.WorkflowState != enums.WORKFLOW_EXECUTION_STATE_COMPLETED || state.WorkflowStatus != wantStatus || len(branches) != 1 || len(branches[0].Items) != 1 || branches[0].Items[0].EventId != last.EventId || branches[0].Items[0].Version != last.Version {
			return fmt.Errorf("bootstrap mutable state mismatch after %d duplicates: %v %v", replay, state, err)
		}
		fmt.Printf("bootstrap exact run=%s rows=%s events=%d next=%d status=%s duplicates=%d\n", b.run.RunId, rows, last.EventId, state.NextEventId, wantStatus, replay)
	}
	return nil
}

func (b *rawBootstrap) storage(ctx context.Context) (string, error) {
	id := uuid.MustParse(b.run.RunId)
	return (&workerCluster{restoreCluster: b.receiver}).sql(ctx, fmt.Sprintf(`SELECT 'execution', xmin, ctid FROM executions WHERE workflow_id='%[1]s'
UNION ALL SELECT 'owner', xmin, ctid FROM current_executions WHERE workflow_id='%[1]s'
UNION ALL SELECT 'tree', xmin, ctid FROM history_tree WHERE tree_id=decode('%[2]x','hex')
UNION ALL SELECT 'node', xmin, ctid FROM history_node WHERE tree_id=decode('%[2]x','hex') ORDER BY 1,3`, b.run.WorkflowId, id[:]))
}

func (b *rawBootstrap) verifyChain(ctx context.Context, client hs.HistoryServiceClient, root *hs.ReplicateWorkflowStateRequest, captured, mid *[]byte) error {
	tail := new(hs.ReplicateWorkflowStateRequest)
	if captured == nil || proto.Unmarshal(*captured, tail) != nil || tail.NamespaceId != b.ns || tail.GetWorkflowState().GetExecutionState().GetRunId() != b.next.run.RunId {
		return fmt.Errorf("missing linked LOW retry snapshots")
	}
	runs := []*rawBootstrap{b}
	requests := []*hs.ReplicateWorkflowStateRequest{root}
	middleEvents := 0
	if b.middle != nil {
		middle := new(hs.ReplicateWorkflowStateRequest)
		if mid == nil || proto.Unmarshal(*mid, middle) != nil || middle.NamespaceId != b.ns || middle.GetWorkflowState().GetExecutionState().GetRunId() != b.middle.run.RunId {
			return fmt.Errorf("missing middle LOW retry snapshot")
		}
		runs, requests = append(runs, b.middle), append(requests, middle)
		middleEvents = len(b.middle.want.Events)
	}
	runs, requests = append(runs, b.next), append(requests, tail)
	for i, request := range requests[:len(requests)-1] {
		if request.WorkflowState.GetExecutionInfo().GetNewExecutionRunId() != runs[i+1].run.RunId {
			return fmt.Errorf("wrong LOW forward link for attempt %d", i+1)
		}
	}
	current := b.next.want
	for replay := 0; replay <= 2; replay++ {
		if replay == 2 {
			req := smokeStartRequest(b.name)
			req.WorkflowId = b.run.WorkflowId
			req.WorkflowIdReusePolicy = api.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE
			newer, err := b.receiver.workflow.StartWorkflowExecution(ctx, req)
			if err != nil || newer.RunId == b.run.RunId || newer.RunId == b.next.run.RunId || (b.middle != nil && newer.RunId == b.middle.run.RunId) {
				return fmt.Errorf("newer retry owner: %v", err)
			}
			current, err = fullLocalHistory(ctx, b.receiver.workflow, b.name, &common.WorkflowExecution{WorkflowId: b.run.WorkflowId, RunId: newer.RunId})
			if err != nil || len(current.GetEvents()) != 2 {
				return fmt.Errorf("newer retry owner history: %v", err)
			}
		}
		for i, run := range runs {
			if replay > 0 {
				before, err := run.storage(ctx)
				if err != nil || before == "" {
					return fmt.Errorf("retry storage: %v", err)
				}
				if _, err := client.ReplicateWorkflowState(ctx, requests[i]); err != nil {
					return fmt.Errorf("retry duplicate run=%d: %w", i, err)
				}
				after, err := run.storage(ctx)
				if err != nil || before != after {
					return fmt.Errorf("retry duplicate rewrote run %d: %v", i, err)
				}
			}
			expected := "1|0|1"
			if run == b.next && replay < 2 {
				expected = "1|1|1"
			}
			rows, err := run.rows(ctx)
			if err != nil || rows != expected {
				return fmt.Errorf("retry rows run=%d got=%s want=%s: %v", i, rows, expected, err)
			}
			got, err := fullLocalHistory(ctx, b.receiver.workflow, b.name, run.run)
			if err != nil || !proto.Equal(got, run.want) {
				return fmt.Errorf("retry history run=%d: %v", i, err)
			}
			resp, err := client.DescribeMutableState(ctx, &hs.DescribeMutableStateRequest{NamespaceId: b.ns, Execution: run.run})
			state := resp.GetDatabaseMutableState()
			info := state.GetExecutionInfo()
			status := api.WORKFLOW_EXECUTION_STATUS_COMPLETED
			next := ""
			if run != b.next {
				status, next = api.WORKFLOW_EXECUTION_STATUS_FAILED, runs[i+1].run.RunId
			}
			if err != nil || state.GetExecutionState().GetStatus() != status || info.GetFirstExecutionRunId() != b.run.RunId || info.GetAttempt() != int32(i+1) || info.GetNewExecutionRunId() != next || len(state.GetActivityInfos()) != 0 || len(state.GetBufferedEvents()) != 0 || info.GetWorkflowTaskScheduledEventId() != 0 {
				return fmt.Errorf("retry state run=%d status=%v attempt=%d next=%s: %v", i, state.GetExecutionState().GetStatus(), info.GetAttempt(), info.GetNewExecutionRunId(), err)
			}
		}
		got, err := fullLocalHistory(ctx, b.receiver.workflow, b.name, &common.WorkflowExecution{WorkflowId: b.run.WorkflowId})
		if err != nil || !proto.Equal(got, current) {
			return fmt.Errorf("retry current history replay=%d: %v", replay, err)
		}
		fmt.Printf("bootstrap retry exact failed=%d middle=%d completed=%d duplicates=%d newer=%t drained=true\n", len(b.want.Events), middleEvents, len(b.next.want.Events), replay, replay == 2)
	}
	return nil
}

func (b *rawBootstrap) verifyFirst(ctx context.Context, rootReady bool) error {
	local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
	return awaitRestore(local, "successor before predecessor", func(call context.Context) error {
		rows, err := b.next.rows(call)
		if err != nil || rows != "1|1|1" {
			return fmt.Errorf("waiting for current successor rows=%s: %v", rows, err)
		}
		got, err := fullLocalHistory(call, b.receiver.workflow, b.name, &common.WorkflowExecution{WorkflowId: b.run.WorkflowId})
		if err != nil || !proto.Equal(got, b.next.want) {
			return fmt.Errorf("successor-first current mismatch: %v", err)
		}
		if b.middle != nil {
			if err := b.middle.absent(call); err != nil {
				return err
			}
		}
		rows, err = b.rows(call)
		if rootReady {
			root, readErr := fullLocalHistory(call, b.receiver.workflow, b.name, b.run)
			if err != nil || rows != "1|0|1" || readErr != nil || !proto.Equal(root, b.want) {
				return fmt.Errorf("waiting for noncurrent root rows=%s: %v %v", rows, err, readErr)
			}
			fmt.Printf("bootstrap oldest second current=%s middle=absent root=exact\n", b.next.run.RunId)
			return nil
		}
		if err != nil || rows != "0|0|0" {
			return fmt.Errorf("predecessor already present rows=%s: %v", rows, err)
		}
		fmt.Printf("bootstrap successor-first current=%s events=%d predecessor=%s rows=%s\n", b.next.run.RunId, len(got.Events), b.run.RunId, rows)
		return nil
	})
}
