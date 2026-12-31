package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	updatepb "go.temporal.io/api/update/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/peer"
	"google.golang.org/protobuf/proto"
)

func heldCounter(ctx workflow.Context) (int, error) {
	count := 0
	if err := workflow.SetUpdateHandler(ctx, "increment", func(ctx workflow.Context) (int, error) {
		count++
		var release bool
		workflow.GetSignalChannel(ctx, "release").Receive(ctx, &release)
		return count, nil
	}); err != nil {
		return 0, err
	}
	var finish bool
	workflow.GetSignalChannel(ctx, "finish").Receive(ctx, &finish)
	return count, nil
}

func heldUpdateRetries(ctx context.Context, api wf.WorkflowServiceClient, ns, impl string) error {
	return runHeldUpdate(ctx, api, ns, impl, false, nil, nil)
}

func runHeldUpdate(ctx context.Context, api wf.WorkflowServiceClient, ns, impl string, mixed bool, replace func(context.Context) error, loss *admissionLoss) error {
	timeout := 90 * time.Second
	if replace != nil || (loss != nil && loss.history) {
		timeout = 150 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	id := uuid.NewString()
	c, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: ns})
	if err != nil {
		return err
	}
	defer c.Close()
	w := worker.New(c, id, worker.Options{DisableRegistrationAliasing: true})
	w.RegisterWorkflowWithOptions(heldCounter, workflow.RegisterOptions{Name: "HeldCounter"})
	limit := mixed && os.Getenv("EVALS_UPDATE_BYTE_LIMIT") == "true"
	if limit {
		w.RegisterWorkflowWithOptions(policyCounter, workflow.RegisterOptions{Name: "PolicyCounter"})
	}
	links := mixed && os.Getenv("EVALS_UPDATE_LINKS") == "true"
	if links {
		w.RegisterWorkflowWithOptions(linkCounter, workflow.RegisterOptions{Name: "LinkCounter"})
	}
	retryIDs := mixed && os.Getenv("EVALS_UPDATE_RETRY_IDS") == "true"
	validation := retryIDs || (mixed && os.Getenv("EVALS_UPDATE_VALIDATION") == "true")
	if validation {
		w.RegisterWorkflowWithOptions(validationCounter, workflow.RegisterOptions{Name: "ValidationCounter"})
	}
	if impl == "distinct" {
		w.RegisterWorkflowWithOptions(distinctCounter, workflow.RegisterOptions{Name: "DistinctCounter"})
	}
	started := false
	startWorker := func() error {
		err := w.Start()
		started = err == nil
		return err
	}
	defer func() {
		if started {
			w.Stop()
		}
	}()
	const accepted = enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_ACCEPTED
	const completed = enumspb.UPDATE_WORKFLOW_EXECUTION_LIFECYCLE_STAGE_COMPLETED
	const running = enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
	start := &wf.StartWorkflowExecutionRequest{
		Namespace: ns, WorkflowId: id, RequestId: uuid.NewString(),
		WorkflowType:             &commonpb.WorkflowType{Name: "HeldCounter"},
		TaskQueue:                &taskqueuepb.TaskQueue{Name: id},
		WorkflowIdConflictPolicy: enumspb.WORKFLOW_ID_CONFLICT_POLICY_FAIL,
	}
	update := &wf.UpdateWorkflowExecutionRequest{
		Namespace:         ns,
		WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: id},
		Request:           &updatepb.Request{Meta: &updatepb.Meta{UpdateId: uuid.NewString()}, Input: &updatepb.Input{Name: "increment"}},
		WaitPolicy:        &updatepb.WaitPolicy{LifecycleStage: accepted},
	}
	req := &wf.ExecuteMultiOperationRequest{Namespace: ns, Operations: []*wf.ExecuteMultiOperationRequest_Operation{
		{Operation: &wf.ExecuteMultiOperationRequest_Operation_StartWorkflow{StartWorkflow: start}},
		{Operation: &wf.ExecuteMultiOperationRequest_Operation_UpdateWorkflow{UpdateWorkflow: update}},
	}}
	addresses := []string{cluster.FrontendAddress}
	if mixed {
		addresses = append(addresses, signalRustAddress)
	}
	var clients []wf.WorkflowServiceClient
	for _, address := range addresses {
		conn, err := grpc.NewClient("passthrough:///"+address, grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithDisableRetry(), grpc.WithStatsHandler(startTimingHandler{}))
		if err != nil {
			return err
		}
		defer conn.Close()
		clients = append(clients, wf.NewWorkflowServiceClient(conn))
	}
	if mixed && os.Getenv("EVALS_SIGNAL_RETRY_IDS") == "true" {
		return signalRetryIDs(ctx, ns, impl, clients)
	}
	if mixed && impl == "distinct" {
		return distinctUpdateCreation(ctx, c, clients, addresses, req, startWorker)
	}
	creator := 0
	if mixed && impl == cluster.Rust {
		creator = 1
	}
	if mixed && os.Getenv("EVALS_UPDATE_WAITS") == "true" {
		return ordinaryUpdateWaits(ctx, c, clients[creator], clients[1-creator], start, update, impl, startWorker)
	}
	if mixed && os.Getenv("EVALS_CANCEL_UPDATE_START") == "true" {
		return cancelUpdateStart(ctx, c, clients[creator], clients[1-creator], req, impl, startWorker, loss)
	}
	if limit {
		if err := startWorker(); err != nil {
			return err
		}
		return updateByteBoundary(ctx, clients[creator], clients[1-creator], req, impl)
	}
	if links {
		if replace == nil {
			return fmt.Errorf("update links require History replacement")
		}
		return checkUpdateLinks(ctx, c, clients[creator], clients[1-creator], start, replace, impl, startWorker)
	}
	if validation {
		if err := startWorker(); err != nil {
			return err
		}
		if retryIDs {
			return checkUpdateRetryIDs(ctx, c, clients[creator], clients[1-creator], req, impl)
		}
		return validateUpdateStart(ctx, c, clients[creator], clients[1-creator], req, impl)
	}
	legacyStart := mixed && os.Getenv("EVALS_LEGACY_START_CONFLICT") == "true"
	if legacyStart {
		start.RequestId = ""
		if os.Getenv("EVALS_LEGACY_START_MAP") == "true" {
			start.RequestId = "eval-legacy-" + uuid.NewString()
		}
	}
	var initial *wf.ExecuteMultiOperationResponse
	if mixed && impl == "race" {
		initial, err = raceUpdateCreation(ctx, clients, addresses, req, startWorker)
	} else {
		if err := startWorker(); err != nil {
			return err
		}
		if mixed && (replace != nil || os.Getenv("EVALS_LOST_UPDATE_ACCEPTANCE") == "true") {
			initial, err = loseUpdateAcceptance(ctx, clients, addresses, creator, req, replace)
		} else {
			var first peer.Peer
			initial, err = clients[creator].ExecuteMultiOperation(ctx, req, grpc.Peer(&first))
			if err == nil && (first.Addr == nil || first.Addr.String() != addresses[creator]) {
				return fmt.Errorf("unexpected creator peer %v", first.Addr)
			}
		}
	}
	if err != nil || len(initial.GetResponses()) != 2 {
		return fmt.Errorf("initial acceptance: %v %v", initial, err)
	}
	s := initial.Responses[0].GetStartWorkflow()
	u := initial.Responses[1].GetUpdateWorkflow()
	run := &commonpb.WorkflowExecution{WorkflowId: id, RunId: s.GetRunId()}
	if !s.GetStarted() || run.RunId == "" || s.GetStatus() != running || u.GetStage() != accepted || u.GetOutcome() != nil ||
		u.GetUpdateRef().GetUpdateId() != update.Request.Meta.UpdateId || !proto.Equal(u.GetUpdateRef().GetWorkflowExecution(), run) {
		return fmt.Errorf("expected unfinished update: %v", initial)
	}
	createID := start.RequestId
	if legacyStart {
		createID, err = legacyStartConflict(ctx, clients, req, run)
		if err != nil {
			return err
		}
	}
	check := func(resp *wf.ExecuteMultiOperationResponse, state enumspb.WorkflowExecutionStatus) error {
		if len(resp.GetResponses()) != 2 {
			return fmt.Errorf("missing retry responses: %v", resp)
		}
		a := resp.Responses[0].GetStartWorkflow()
		b := resp.Responses[1].GetUpdateWorkflow()
		var count int
		if a.GetStarted() || a.GetRunId() != run.RunId || a.GetStatus() != state || b.GetStage() != completed ||
			!proto.Equal(b.GetLink(), u.GetLink()) ||
			!proto.Equal(b.GetUpdateRef(), u.GetUpdateRef()) ||
			converter.GetDefaultDataConverter().FromPayloads(b.GetOutcome().GetSuccess(), &count) != nil || count != 1 {
			return fmt.Errorf("inconsistent retry: %v", resp)
		}
		return nil
	}

	// Bypass the fixture's RPC pacer and disable automatic retries. Require
	// all four client sends before inspecting history and releasing the worker.
	update.WaitPolicy.LifecycleStage = completed
	const calls = 4
	type reply struct {
		resp *wf.ExecuteMultiOperationResponse
		err  error
	}
	results := make(chan reply, calls)
	var timings [calls]startTiming
	origin := time.Now()
	for i := range timings {
		timings[i].origin = origin
		go func() {
			call := context.WithValue(ctx, startTimingKey{}, &timings[i])
			index := i % len(clients)
			var remote peer.Peer
			resp, err := clients[index].ExecuteMultiOperation(call, proto.CloneOf(req), grpc.Peer(&remote))
			if err == nil && (remote.Addr == nil || remote.Addr.String() != addresses[index]) {
				err = fmt.Errorf("retry %d unexpected peer %v", i, remote.Addr)
			}
			results <- reply{resp, err}
		}()
	}
	tick := time.NewTicker(5 * time.Millisecond)
	defer tick.Stop()
	for i := range timings {
		for timings[i].rpcSent.Load() == 0 {
			select {
			case early := <-results:
				return fmt.Errorf("retry returned before all sends: %v %v", early.resp, early.err)
			case <-ctx.Done():
				return ctx.Err()
			case <-tick.C:
			}
		}
	}
	before, err := fullLocalHistory(ctx, api, ns, run)
	if err != nil {
		return err
	}
	var acceptance int64
	for _, event := range before.Events {
		if a := event.GetWorkflowExecutionUpdateAcceptedEventAttributes(); a != nil {
			if acceptance != 0 || a.ProtocolInstanceId != update.Request.Meta.UpdateId {
				return fmt.Errorf("unexpected acceptance: %v", event)
			}
			acceptance = event.EventId
		}
		if event.GetWorkflowExecutionUpdateCompletedEventAttributes() != nil {
			return fmt.Errorf("completed while held: %v", event)
		}
	}
	if acceptance == 0 {
		return fmt.Errorf("missing persisted acceptance: %v", before)
	}
	if mixed {
		other, err := fullLocalHistory(ctx, clients[1], ns, run)
		if err != nil || !proto.Equal(before, other) {
			return fmt.Errorf("held history differs across Frontends: %v %v %v", before, other, err)
		}
	}
	release := time.Since(origin).Nanoseconds()
	if err := c.SignalWorkflow(ctx, id, run.RunId, "release", true); err != nil {
		return err
	}
	var outcome *updatepb.Outcome
	for range calls {
		r := <-results
		if r.err != nil {
			return r.err
		}
		if err := check(r.resp, running); err != nil {
			return err
		}
		got := r.resp.Responses[1].GetUpdateWorkflow().Outcome
		if outcome != nil && !proto.Equal(outcome, got) {
			return fmt.Errorf("different retry outcomes: %v %v", outcome, got)
		}
		outcome = got
	}
	for i := range timings {
		if timings[i].rpcSent.Load() >= release || timings[i].rpcReply.Load() <= release {
			return fmt.Errorf("retry %d did not span release", i)
		}
	}
	if err := c.SignalWorkflow(ctx, id, run.RunId, "finish", true); err != nil {
		return err
	}
	var count int
	if err := c.GetWorkflow(ctx, id, run.RunId).Get(ctx, &count); err != nil || count != 1 {
		return fmt.Errorf("workflow count=%d: %v", count, err)
	}
	replay, err := api.ExecuteMultiOperation(ctx, req)
	if err != nil {
		return err
	}
	if err := check(replay, enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED); err != nil {
		return err
	}
	if !proto.Equal(replay.Responses[1].GetUpdateWorkflow().Outcome, outcome) {
		return fmt.Errorf("closed replay changed outcome: %v", replay)
	}
	if mixed {
		other, err := clients[1].ExecuteMultiOperation(ctx, req)
		if err != nil || !proto.Equal(replay, other) {
			return fmt.Errorf("closed replay differs across Frontends: %v %v %v", replay, other, err)
		}
	}
	h, err := fullLocalHistory(ctx, api, ns, run)
	if err != nil {
		return err
	}
	starts, accepts, finishes := 0, 0, 0
	for _, event := range h.Events {
		if event.GetWorkflowExecutionStartedEventAttributes() != nil {
			starts++
		}
		if event.GetWorkflowExecutionUpdateAcceptedEventAttributes() != nil {
			accepts++
		}
		if done := event.GetWorkflowExecutionUpdateCompletedEventAttributes(); done != nil {
			finishes++
			if done.AcceptedEventId != acceptance || done.GetMeta().GetUpdateId() != update.Request.Meta.UpdateId || !proto.Equal(done.Outcome, outcome) {
				return fmt.Errorf("wrong persisted outcome: %v", done)
			}
		}
	}
	if starts != 1 || accepts != 1 || finishes != 1 {
		return fmt.Errorf("starts=%d accepted=%d completed=%d", starts, accepts, finishes)
	}
	if mixed {
		if err := mixedSignalReadback(ctx, api, ns, run, len(h.Events)); err != nil {
			return err
		}
	}
	if err := checkCompletedWorkflowRows(ctx, api, ns, id, createID, run.RunId, len(h.Events)); err != nil {
		return err
	}
	if legacyStart {
		fmt.Printf("Legacy start creator=%s conflicts=4 completed=1 closed_replays=2\n", impl)
	}
	if mixed {
		fmt.Printf("Mixed held creator=%s go=2 rust=2 overlap=4 runs=1 accepted=1 completed=1 closed_replays=2\n", impl)
	} else {
		fmt.Printf("Held update verified frontend=%s overlap=4 runs=1 accepted=1 completed=1 closed_replay=1\n", impl)
	}
	return nil
}
