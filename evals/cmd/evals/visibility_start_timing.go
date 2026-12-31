package main

import (
	"context"
	"fmt"
	"net/http/httptrace"
	"sync/atomic"
	"time"

	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc/stats"
)

type startTimingKey struct{}
type startTimingHandler struct{}

type startTiming struct {
	origin              time.Time
	httpReady, rpcReady chan struct{}
	httpSent, httpReply atomic.Int64
	rpcSent, rpcReply   atomic.Int64
}

func (t *startTiming) mark(event *atomic.Int64) {
	event.CompareAndSwap(0, time.Since(t.origin).Nanoseconds())
}

func (startTimingHandler) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

func (startTimingHandler) HandleConn(context.Context, stats.ConnStats) {}

func (startTimingHandler) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}

func (startTimingHandler) HandleRPC(ctx context.Context, event stats.RPCStats) {
	t, _ := ctx.Value(startTimingKey{}).(*startTiming)
	if t == nil {
		return
	}
	switch event.(type) {
	case *stats.OutPayload:
		t.mark(&t.rpcSent)
	case *stats.InHeader, *stats.InPayload:
		t.mark(&t.rpcReply)
	}
}

// The HTTP client waits for the paced gRPC call, and the gRPC client waits
// for a connected HTTP socket. Measure the actual client events separately.
func (s *standaloneTargets) raceWorkerAck(ctx context.Context, api wf.WorkflowServiceClient, ns, kind string, ack *wf.RespondNexusTaskCompletedRequest) error {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	t := &startTiming{origin: time.Now(), httpReady: make(chan struct{}, 1), rpcReady: make(chan struct{})}
	trace := &httptrace.ClientTrace{
		GotConn: func(httptrace.GotConnInfo) {
			select {
			case t.httpReady <- struct{}{}:
			case <-ctx.Done():
				return
			}
			select {
			case <-t.rpcReady:
			case <-ctx.Done():
			}
		},
		WroteRequest:         func(httptrace.WroteRequestInfo) { t.mark(&t.httpSent) },
		GotFirstResponseByte: func() { t.mark(&t.httpReply) },
	}
	done := make(chan error, 1)
	go func() {
		done <- s.deliverCallback(httptrace.WithClientTrace(ctx, trace), ns, false)
	}()
	_, err := api.RespondNexusTaskCompleted(context.WithValue(ctx, startTimingKey{}, t), ack)
	if err != nil {
		cancel()
	}
	if callbackErr := <-done; err != nil || callbackErr != nil {
		return fmt.Errorf("concurrent %s acknowledgment: %v, callback: %v", kind, err, callbackErr)
	}
	hs, hr := t.httpSent.Load(), t.httpReply.Load()
	gs, gr := t.rpcSent.Load(), t.rpcReply.Load()
	if hs <= 0 || gs <= 0 || hr <= hs || gr <= gs {
		return fmt.Errorf("missing or invalid client timings: HTTP %d..%d gRPC %d..%d", hs, hr, gs, gr)
	}
	fmt.Printf("Nexus %s timing failed=%t HTTP_ns=%d..%d gRPC_ns=%d..%d client_overlap=%t\n",
		kind, s.failedNexus, hs, hr, gs, gr, hs < gr && gs < hr)
	return nil
}
