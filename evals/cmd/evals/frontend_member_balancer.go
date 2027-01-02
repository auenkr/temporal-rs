package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"sync/atomic"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	admin "go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/protobuf/proto"
)

// One downstream HTTP/2 connection, per-RPC round robin over two fixed
// loopback targets. Probe before dispatch and never replay an application RPC.
type memberBalancer struct {
	conn   *grpc.ClientConn
	routed [2]atomic.Int64
	start  *wf.StartWorkflowExecutionRequest
	run    string
	next   atomic.Uint64
	loss   atomic.Pointer[memberLoss]
	sdk    atomic.Pointer[sdkLoss]
	addr   string
}

func newMemberBalancer(ns string) (*memberBalancer, func(), error) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return nil, nil, err
	}
	b := &memberBalancer{start: smokeStartRequest(ns), addr: listener.Addr().String()}
	b.start.WorkflowExecutionTimeout.Seconds = 300
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	transport := &http.Transport{Protocols: protocols}
	targets := []string{cluster.FrontendAddress, signalRustAddress}
	server := &http.Server{Protocols: protocols, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		first := int((b.next.Add(1) - 1) % 2)
		for offset := range targets {
			i := (first + offset) % 2
			if !memberListenerServing(r.Context(), targets[i]) {
				continue
			}
			proxy := httputil.NewSingleHostReverseProxy(&url.URL{Scheme: "http", Host: targets[i]})
			proxy.Transport = transport
			if f := b.sdk.Load(); f != nil && r.URL.Path == f.path {
				b.routed[i].Add(1)
				f.forward(w, r, i, proxy)
				return
			}
			if fault := b.loss.Swap(nil); fault != nil {
				fault.interrupt(w, r, i, proxy, &b.routed[i])
				return
			}
			b.routed[i].Add(1)
			proxy.ServeHTTP(w, r)
			return
		}
		http.Error(w, "no healthy fixture frontend", http.StatusServiceUnavailable)
	})}
	go server.Serve(listener)
	closeAll := func() {
		if b.conn != nil {
			b.conn.Close()
		}
		server.Close()
		transport.CloseIdleConnections()
	}
	b.conn, err = grpc.NewClient("passthrough:///"+listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		closeAll()
		return nil, nil, err
	}
	return b, closeAll, nil
}

func memberListenerServing(ctx context.Context, address string) bool {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	conn, err := grpc.NewClient("passthrough:///"+address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return false
	}
	defer conn.Close()
	res, err := health.NewHealthClient(conn).Check(ctx, &health.HealthCheckRequest{Service: "temporal.api.workflowservice.v1.WorkflowService"})
	return err == nil && res.GetStatus() == health.HealthCheckResponse_SERVING
}

func (b *memberBalancer) counts() [2]int64 {
	return [2]int64{b.routed[0].Load(), b.routed[1].Load()}
}

func (b *memberBalancer) replay(ctx context.Context, only int) error {
	before := b.counts()
	api := wf.NewWorkflowServiceClient(b.conn)
	for range 2 {
		start, err := api.StartWorkflowExecution(ctx, b.start)
		if err != nil || start.GetRunId() == "" || b.run != "" && b.run != start.GetRunId() {
			return fmt.Errorf("balanced start expected %q got %v: %v", b.run, start, err)
		}
		b.run = start.RunId
	}
	want := [2]int64{1, 1}
	if only >= 0 {
		want[only], want[1-only] = 2, 0
	}
	after := b.counts()
	if after[0]-before[0] != want[0] || after[1]-before[1] != want[1] {
		return fmt.Errorf("balanced starts %v -> %v expected delta %v", before, after, want)
	}
	fmt.Printf("Balanced starts routes=%v run=%s request=%s\n", want, b.run, b.start.RequestId)
	return frontendHostReads(ctx, b.start.Namespace, admin.NewAdminServiceClient(b.conn))
}

func (b *memberBalancer) finish(ctx context.Context) error {
	api := wf.NewWorkflowServiceClient(b.conn)
	run, history, err := workflowSmokeRequest(ctx, api, api, b.start.Namespace, 7243, b.start)
	if err != nil || run.GetRunId() != b.run {
		return fmt.Errorf("balanced completion %v: %v", run, err)
	}
	for range 2 {
		res, err := api.GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{Namespace: b.start.Namespace, Execution: run})
		if err != nil || !proto.Equal(history, res.GetHistory()) || len(res.GetNextPageToken()) != 0 {
			return fmt.Errorf("balanced history mismatch: %v", err)
		}
	}
	ns, err := api.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: b.start.Namespace})
	if err != nil {
		return err
	}
	db, err := memberFixtureDB()
	if err != nil {
		return err
	}
	defer db.Close()
	id, rid := uuid.MustParse(ns.GetNamespaceInfo().GetId()), uuid.MustParse(b.run)
	var total, completed int
	query := memberSQL(`SELECT count(*),sum(CASE WHEN e.run_id=? AND e.next_event_id=6
		AND c.run_id=e.run_id AND c.create_request_id=? AND c.status=? THEN 1 ELSE 0 END)
		FROM executions e LEFT JOIN current_executions c USING (shard_id,namespace_id,workflow_id)
		WHERE e.namespace_id=? AND e.workflow_id=?`)
	err = db.QueryRowContext(ctx, query, rid[:], b.start.RequestId, int32(enums.WORKFLOW_EXECUTION_STATUS_COMPLETED), id[:], b.start.WorkflowId).Scan(&total, &completed)
	if err != nil || total != 1 || completed != 1 {
		return fmt.Errorf("balanced workflow rows=%d completed=%d: %v", total, completed, err)
	}
	fmt.Printf("Balanced workflow verified run=%s rows=%d routes=%v\n", b.run, total, b.counts())
	return nil
}
