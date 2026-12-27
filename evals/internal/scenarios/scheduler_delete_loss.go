package scenarios

import (
	"context"
	"fmt"
	"net"
	"sync/atomic"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// The proxy owns the client-facing socket only. Never disrupt the real Frontend.
type deleteProxy struct {
	workflowservice.UnimplementedWorkflowServiceServer
	upstream workflowservice.WorkflowServiceClient
	verify   func(context.Context) error
	socket   chan net.Conn
	calls    atomic.Int32
	cut      atomic.Bool
}

func (p *deleteProxy) DeleteSchedule(ctx context.Context, req *workflowservice.DeleteScheduleRequest) (*workflowservice.DeleteScheduleResponse, error) {
	if p.calls.Add(1) != 1 {
		return nil, status.Error(codes.Internal, "unexpected duplicate proxy call")
	}
	if _, err := p.upstream.DeleteSchedule(ctx, req); err != nil {
		return nil, err
	}
	if err := p.verify(ctx); err != nil {
		return nil, err
	}
	fmt.Println("delete-loss upstream=OK committed=true")
	conn := <-p.socket
	p.cut.Store(true)
	_ = conn.Close()
	return nil, status.Error(codes.Internal, "reply escaped closed socket")
}

func schedulerDeleteLoss(ctx context.Context, namespace, ns, id, seed string, next time.Time, recorded func(context.Context, int) error) error {
	check := func(ctx context.Context) error {
		run, root, err := schedulerRoot(ctx, ns, id, true)
		if err != nil || run != seed || !root.GetClosed() {
			return fmt.Errorf("delete closure run=%s closed=%t err=%v", run, root.GetClosed(), err)
		}
		return recorded(ctx, 1)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	defer listener.Close()
	up, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer up.Close()
	proxy := &deleteProxy{upstream: workflowservice.NewWorkflowServiceClient(up), verify: check, socket: make(chan net.Conn, 1)}
	server := grpc.NewServer()
	workflowservice.RegisterWorkflowServiceServer(server, proxy)
	go server.Serve(listener)
	defer server.Stop()
	client, err := grpc.NewClient("passthrough:///"+listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry(), grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
		conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", addr)
		if err == nil {
			proxy.socket <- conn
		}
		return conn, err
	}))
	if err != nil {
		return err
	}
	defer client.Close()
	req := &workflowservice.DeleteScheduleRequest{Namespace: namespace, ScheduleId: id, Identity: "evals-delete-loss"}
	before, cancel := context.WithDeadline(ctx, next)
	defer cancel()
	_, lost := workflowservice.NewWorkflowServiceClient(client).DeleteSchedule(before, req)
	if !proxy.cut.Load() || proxy.calls.Load() != 1 || status.Code(lost) != codes.Unavailable {
		return fmt.Errorf("delete fault cut=%v calls=%d result=%v", proxy.cut.Load(), proxy.calls.Load(), lost)
	}
	if err := check(before); err != nil {
		return err
	}
	// A distinct observation of replay semantics, never a recovery of the first result.
	_, replay := proxy.upstream.DeleteSchedule(before, req)
	fmt.Printf("delete-loss client=%s replay=%s detail=%v\n", status.Code(lost), status.Code(replay), replay)
	if err := check(before); err != nil {
		return err
	}
	if !time.Now().Before(next) {
		return fmt.Errorf("missed next tick")
	}
	time.Sleep(time.Until(next.Add(3 * time.Second)))
	if err := check(ctx); err != nil {
		return err
	}
	fmt.Printf("delete-loss seed=%s next=%s closed=true actions=1 targets=1\n", seed, next)
	missing := "missing-" + id
	checkAbsent := func() error {
		run, root, err := schedulerRoot(ctx, ns, missing, true)
		if err != nil || run != "" || root != nil {
			return fmt.Errorf("expected missing schedule run=%s err=%v", run, err)
		}
		return schedulerTargetCount(ctx, ns, missing, 0)
	}
	if err := checkAbsent(); err != nil {
		return err
	}
	_, absent := proxy.upstream.DeleteSchedule(ctx, &workflowservice.DeleteScheduleRequest{Namespace: namespace, ScheduleId: missing, Identity: req.Identity})
	fmt.Printf("delete-loss missing=%s detail=%v\n", status.Code(absent), absent)
	if status.Code(absent) != codes.NotFound || status.Code(replay) != codes.NotFound {
		return fmt.Errorf("unexpected public status replay=%v missing=%v", replay, absent)
	}
	if err := checkAbsent(); err != nil {
		return err
	}
	return nil
}
