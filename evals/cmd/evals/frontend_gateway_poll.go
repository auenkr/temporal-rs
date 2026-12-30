package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http/httptrace"
	"net/url"
	"os"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/proto"
)

type gatewayPollResult struct {
	page *wf.GetWorkflowExecutionHistoryResponse
	err  error
}

type gatewayPoll <-chan gatewayPollResult

func checkFreshTiming(start time.Time, closeOnly bool) error {
	if os.Getenv("GATEWAY_HISTORY_FRESH_CLOSE") != "true" {
		return nil
	}
	// The isolated history-mutable-poll profile sets a four-second timeout.
	elapsed := time.Since(start)
	if closeOnly && (elapsed < 3*time.Second || elapsed > 7*time.Second) {
		return fmt.Errorf("fresh close-only expiry outside four-second profile: %v", elapsed)
	}
	if !closeOnly && elapsed >= 3*time.Second {
		return fmt.Errorf("fresh full history unexpectedly blocked: %v", elapsed)
	}
	return nil
}

// Start the observation window only after the request has been written.
func (r *gatewayHistoryRun) beginPoll(ctx context.Context, token []byte, closeOnly bool, mode string) (gatewayPoll, error) {
	written := make(chan struct{}, 1)
	done := make(chan gatewayPollResult, 1)
	trace := &httptrace.ClientTrace{WroteRequest: func(info httptrace.WroteRequestInfo) {
		if info.Err == nil {
			written <- struct{}{}
		}
	}}
	go func() {
		wait, cancel := context.WithTimeout(httptrace.WithClientTrace(ctx, trace), 15*time.Second)
		defer cancel()
		page, err := r.fetch(wait, token, closeOnly, mode)
		done <- gatewayPollResult{page, err}
	}()
	select {
	case <-written:
		fmt.Printf("gateway-poll written close=%t wait=%q token-sha256=%x\n", closeOnly, mode, sha256.Sum256(token))
		return done, nil
	case result := <-done:
		return nil, fmt.Errorf("poll ended before write observation: %v", result.err)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func pollsPending(full, closeOnly gatewayPoll) error {
	select {
	case result := <-full:
		return fmt.Errorf("full poll ended early: %v", result.err)
	case result := <-closeOnly:
		return fmt.Errorf("close poll ended early: %v", result.err)
	case <-time.After(200 * time.Millisecond):
		return nil
	}
}

// Stopping the original listener can interrupt an outstanding HTTP request.
// Neither that transport outcome nor a drained response counts as resumption.
func (p gatewayPoll) stopped(label string) error {
	result := <-p
	var transport *url.Error
	if errors.As(result.err, &transport) && !transport.Timeout() {
		fmt.Printf("gateway-poll old %s transport=%v\n", label, transport.Err)
		return nil
	}
	if result.err != nil {
		return result.err
	}
	if len(result.page.GetHistory().GetEvents()) != 0 || len(result.page.NextPageToken) == 0 {
		return fmt.Errorf("unexpected old %s poll result", label)
	}
	fmt.Printf("gateway-poll old %s drained-empty=true continuation=true\n", label)
	return nil
}

func (r *gatewayHistoryRun) checkOpen(ctx context.Context, sdk client.Client, events []*historypb.HistoryEvent, checkClose bool) error {
	filters := []enums.HistoryEventFilterType{enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT}
	if checkClose {
		filters = append(filters, enums.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT)
	}
	for _, filter := range filters {
		started := time.Now()
		page, err := sdk.WorkflowService().GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{
			Namespace: gatewayHistoryNamespace, Execution: &commonpb.WorkflowExecution{WorkflowId: r.id, RunId: r.run},
			HistoryEventFilterType: filter, MaximumPageSize: 100,
		})
		if err != nil {
			return err
		}
		want := events
		if filter == enums.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT {
			want = nil
		}
		got := page.GetHistory().GetEvents()
		fmt.Printf("gateway-poll open SDK filter=%s events=%d elapsed-ms=%d\n", filter, len(got), time.Since(started).Milliseconds())
		if err := checkFreshTiming(started, filter == enums.HISTORY_EVENT_FILTER_TYPE_CLOSE_EVENT); err != nil {
			return err
		}
		if len(page.NextPageToken) != 0 || len(got) != len(want) {
			return fmt.Errorf("open SDK %s got %d events, want %d", filter, len(got), len(want))
		}
		for i := range got {
			if !proto.Equal(got[i], want[i]) {
				return fmt.Errorf("open SDK event mismatch at %d", i)
			}
		}
	}
	return nil
}

// Measure fresh reads separately from the saved long polls.
func (r *gatewayHistoryRun) openHTTPControl(ctx context.Context, frontend string, prefix []*historypb.HistoryEvent) error {
	modes := []string{""}
	if os.Getenv("GATEWAY_HISTORY_FRESH_CLOSE") == "true" {
		modes = append(modes, "false")
	}
	for _, mode := range modes {
		if err := r.checkFreshHTTP(ctx, frontend, prefix, mode); err != nil {
			return err
		}
	}
	return nil
}

func (r *gatewayHistoryRun) checkFreshHTTP(ctx context.Context, frontend string, prefix []*historypb.HistoryEvent, mode string) error {
	for _, closeOnly := range []bool{false, true} {
		start := time.Now()
		page, err := r.fetch(ctx, nil, closeOnly, mode)
		if err != nil {
			return err
		}
		got := page.GetHistory().GetEvents()
		fmt.Printf("gateway-poll open HTTP frontend=%s wait=%q close=%t events=%d elapsed-ms=%d\n", frontend, mode, closeOnly, len(got), time.Since(start).Milliseconds())
		if err := checkFreshTiming(start, closeOnly); err != nil {
			return err
		}
		want := prefix
		if closeOnly {
			want = nil
		}
		if len(page.NextPageToken) != 0 || !proto.Equal(&historypb.History{Events: got}, &historypb.History{Events: want}) {
			return errors.New("open HTTP snapshot disagrees with SDK")
		}
	}
	return nil
}

func (r *gatewayHistoryRun) pollAcrossSwap(ctx context.Context, sdk client.Client, options client.Options, original, successor string, swap func(string) error) error {
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	initial, err := r.fetch(ctx, nil, false, "true")
	if err != nil {
		return err
	}
	prefix := initial.GetHistory().GetEvents()
	fullToken := initial.NextPageToken
	if len(prefix) == 0 || len(fullToken) == 0 {
		return errors.New("missing open history prefix or continuation")
	}
	if err := r.checkOpen(ctx, sdk, prefix, true); err != nil {
		return err
	}
	if err := r.openHTTPControl(ctx, original, prefix); err != nil {
		return err
	}
	start := time.Now()
	empty, err := r.fetch(ctx, nil, true, "true")
	if err != nil {
		return err
	}
	closeToken := empty.NextPageToken
	if len(empty.GetHistory().GetEvents()) != 0 || len(closeToken) == 0 || time.Since(start) < time.Second {
		return errors.New("expected close-only poll expiry with cursor")
	}
	fmt.Printf("gateway-poll %s initial=%d close-empty-ms=%d full=%x close=%x\n", original, len(prefix), time.Since(start).Milliseconds(), sha256.Sum256(fullToken), sha256.Sum256(closeToken))
	oldFull, err := r.beginPoll(ctx, fullToken, false, "true")
	if err != nil {
		return err
	}
	oldClose, err := r.beginPoll(ctx, closeToken, true, "true")
	if err != nil {
		return err
	}
	if err := pollsPending(oldFull, oldClose); err != nil {
		return err
	}
	if err := swap(successor); err != nil {
		return err
	}
	if err := errors.Join(oldFull.stopped("full"), oldClose.stopped("close")); err != nil {
		return err
	}
	peer, err := client.DialContext(ctx, options)
	if err != nil {
		return err
	}
	defer peer.Close()
	if err := r.checkOpen(ctx, peer, prefix, true); err != nil {
		return err
	}
	if err := r.openHTTPControl(ctx, successor, prefix); err != nil {
		return err
	}
	var deadlineTokens []deadlineCursor
	if os.Getenv("GATEWAY_HISTORY_DEADLINES") == "true" {
		deadlineTokens, err = r.deadlineChecks(ctx, options, successor, prefix, fullToken, closeToken)
		if err != nil {
			return err
		}
	}
	if os.Getenv("GATEWAY_HISTORY_SHORT") == "true" {
		saved, err := r.shortHistory(ctx, prefix, fullToken, closeToken)
		if err != nil {
			return err
		}
		deadlineTokens = append(deadlineTokens, saved...)
		if err := gatewayQueryExpiry(ctx, peer, successor); err != nil {
			return err
		}
		if os.Getenv("GATEWAY_QUERY_STALL") == "true" {
			if err := stalledGatewayQuery(ctx, peer, options, successor, nil); err != nil {
				return err
			}
		}
	}
	full, err := r.beginPoll(ctx, fullToken, false, "true")
	if err != nil {
		return err
	}
	closing, err := r.beginPoll(ctx, closeToken, true, "true")
	if err != nil {
		return err
	}
	var omitted, explicit gatewayPoll
	if os.Getenv("GATEWAY_HISTORY_FRESH_CLOSE") == "true" {
		omitted, err = r.beginPoll(ctx, nil, true, "")
		if err != nil {
			return err
		}
		explicit, err = r.beginPoll(ctx, nil, true, "false")
		if err != nil {
			return err
		}
	}
	if err := pollsPending(full, closing); err != nil {
		return err
	}
	signal := func(i int) error {
		return peer.SignalWorkflow(ctx, r.id, r.run, fmt.Sprintf("signal-%d", i), i)
	}
	if err := signal(0); err != nil {
		return err
	}
	wake := <-full
	if wake.err != nil {
		return wake.err
	}
	first := wake.page.GetHistory().GetEvents()
	if len(first) != 1 || first[0].GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != "signal-0" || len(wake.page.NextPageToken) == 0 {
		return errors.New("first signal did not wake full poll with continuation")
	}
	for i := 1; i < 7; i++ {
		if err := signal(i); err != nil {
			return err
		}
	}
	more, err := r.fetch(ctx, wake.page.NextPageToken, false, "true")
	if err != nil {
		return err
	}
	if len(more.GetHistory().GetEvents()) != 6 || len(more.NextPageToken) == 0 {
		return errors.New("expected six more signals and a live cursor")
	}
	open := append(append(prefix, first...), more.History.Events...)
	// Even without WaitNewEvent, a fresh close-only query on this open run
	// waits for EndEventID. Keep that control outside the active HTTP poll.
	if err := r.checkOpen(ctx, peer, open, false); err != nil {
		return err
	}
	last, err := r.beginPoll(ctx, more.NextPageToken, false, "true")
	if err != nil {
		return err
	}
	if err := pollsPending(last, closing); err != nil {
		return err
	}
	if omitted != nil {
		if err := pollsPending(omitted, explicit); err != nil {
			return fmt.Errorf("fresh close-only reads before termination: %w", err)
		}
	}
	fmt.Printf("gateway-poll %s-to-%s open-sdk=%d signal-wake=1 resumed=6 close-pending=true\n", original, successor, len(open))
	termination := time.Now()
	if err := peer.TerminateWorkflow(ctx, r.id, r.run, "gateway poll fixture"); err != nil {
		return err
	}
	end, closed := <-last, <-closing
	if err := errors.Join(end.err, closed.err); err != nil {
		return err
	}
	if omitted != nil {
		a, b := <-omitted, <-explicit
		if err := errors.Join(a.err, b.err); err != nil {
			return err
		}
		for _, response := range []*wf.GetWorkflowExecutionHistoryResponse{a.page, b.page} {
			if len(response.NextPageToken) != 0 || !proto.Equal(response.History, closed.page.History) {
				return errors.New("fresh close-only response differs from saved close poll")
			}
		}
		fmt.Printf("gateway-fresh frontend=%s omitted=1 false=1 terminal=true wake-ms=%d\n", successor, time.Since(termination).Milliseconds())
	}
	if err := r.checkSDK(ctx, peer); err != nil {
		return err
	}
	if len(r.events) != len(open)+1 {
		return errors.New("unexpected final SDK history length")
	}
	for i := range open {
		if !proto.Equal(open[i], r.events[i]) {
			return fmt.Errorf("open history changed at offset %d", i)
		}
	}
	for _, page := range []*wf.GetWorkflowExecutionHistoryResponse{end.page, closed.page} {
		events := page.GetHistory().GetEvents()
		if len(page.NextPageToken) != 0 || len(events) != 1 || !proto.Equal(events[0], r.events[len(open)]) {
			return errors.New("terminal poll did not return only the SDK termination")
		}
	}
	for _, closeOnly := range []bool{false, true} {
		token, want := fullToken, r.events[len(prefix):]
		if closeOnly {
			token, want = closeToken, r.events[len(open):]
		}
		replay, err := r.fetch(ctx, token, closeOnly, "true")
		if err != nil {
			return err
		}
		if len(replay.NextPageToken) != 0 || !proto.Equal(replay.History, &historypb.History{Events: want}) {
			return fmt.Errorf("prior cursor replay after closure failed close=%t", closeOnly)
		}
	}
	for _, saved := range deadlineTokens {
		if err := r.verifyDeadlineCursor(ctx, saved, len(prefix)); err != nil {
			return err
		}
	}
	fmt.Printf("gateway-poll %s-to-%s run=%s SDK-equal=%d poll-terminal=1 close-only=1 replay=%d,1\n", original, successor, r.run, len(r.events), len(r.events)-len(prefix))
	return swap(original)
}
