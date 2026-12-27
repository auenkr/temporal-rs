package scenarios

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	history "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

type drainedPin struct {
	revision  int64
	delivered bool
	attempts  int
	outcome   string
}

var faultPins = []drainedPin{
	{17, false, 2, "Unavailable"},
	{17, true, 2, "OK"},
	{17, false, 0, ""},
	{16, false, 0, ""},
	{18, true, 2, "OK"},
	{18, false, 0, ""},
	{19, false, 1, "InvalidArgument"},
	{20, false, 1, "PermissionDenied"},
	{21, false, 1, "Canceled"},
	{22, false, 1, "DeadlineExceeded"},
	{23, false, 1, "DeadlineExceeded"},
	{24, true, 1, "CallerCanceled"},
	{25, true, 1, "OK"},
}

type signalProxy struct {
	history.UnimplementedHistoryServiceServer
	net.Listener
	connections sync.Map
	client      history.HistoryServiceClient
	pins        []drainedPin
	changes     *receiverChanges
	namespace   string
	mu          sync.Mutex
	attempts    int
	failure     error
}

func (proxy *signalProxy) Accept() (net.Conn, error) {
	conn, err := proxy.Listener.Accept()
	if err == nil {
		proxy.connections.Store(conn.RemoteAddr().String(), conn)
	}
	return conn, err
}

func (proxy *signalProxy) SignalWorkflowExecution(ctx context.Context, request *history.SignalWorkflowExecutionRequest) (*history.SignalWorkflowExecutionResponse, error) {
	proxy.mu.Lock()
	defer proxy.mu.Unlock()
	proxy.attempts++
	remaining := proxy.attempts
	var revision int64
	for _, pin := range proxy.pins {
		remaining -= pin.attempts
		if remaining <= 0 {
			revision = pin.revision
			break
		}
	}
	want := uuid.NewSHA1(uuid.Nil, []byte(fmt.Sprintf("reactivation-signal:%d", revision))).String()
	signal := request.GetSignalRequest()
	if revision == 0 || request.GetNamespaceId() != proxy.namespace || signal.GetWorkflowExecution().GetWorkflowId() != "temporal-sys-worker-deployment-version:fleet:member" || signal.GetRequestId() != want || signal.GetSignalName() != "reactivate-version" || signal.GetIdentity() != "history-service" || signal.GetInput() != nil {
		proxy.failure = fmt.Errorf("unexpected outbound attempt %d: %v", proxy.attempts, request)
		return nil, proxy.failure
	}
	if proxy.changes != nil {
		response, err := proxy.changeReceiver(ctx, request, revision)
		if err != nil && !(revision == 33 && proxy.attempts == 6 && status.Code(err) == codes.NotFound) {
			proxy.failure = err
		}
		return response, err
	}
	if revision >= 19 && revision <= 22 {
		code := []codes.Code{codes.InvalidArgument, codes.PermissionDenied, codes.Canceled, codes.DeadlineExceeded}[revision-19]
		fmt.Printf("TRANSPORT attempt=%d revision=%d status=%s\n", proxy.attempts, revision, code)
		return nil, status.Error(code, "terminal reactivation probe")
	}
	var response *history.SignalWorkflowExecutionResponse
	forward := proxy.attempts == 3 || proxy.attempts == 4 || proxy.attempts == 6 || revision >= 24
	drop := proxy.attempts <= 3 || proxy.attempts == 5
	if forward {
		var err error
		response, err = proxy.client.SignalWorkflowExecution(ctx, request)
		if err != nil {
			proxy.failure = fmt.Errorf("forward %d: %w", proxy.attempts, err)
			return nil, proxy.failure
		}
	}
	if revision == 23 || revision == 24 {
		if revision == 23 {
			deadline, ok := ctx.Deadline()
			if !ok || time.Until(deadline) > time.Second {
				proxy.failure = fmt.Errorf("client did not propagate the short deadline: %v", deadline)
				return nil, proxy.failure
			}
		}
		select {
		case <-ctx.Done():
			if revision == 24 && ctx.Err() != context.Canceled {
				proxy.failure = fmt.Errorf("expected caller cancellation, got %v", ctx.Err())
				return nil, proxy.failure
			}
			fmt.Printf("TRANSPORT attempt=%d revision=%d forwarded=%t caller-stopped=true\n", proxy.attempts, revision, response != nil)
			return nil, status.FromContextError(ctx.Err()).Err()
		case <-time.After(3 * time.Second):
			proxy.failure = fmt.Errorf("revision %d: client did not stop the call", revision)
			return nil, proxy.failure
		}
	}
	if drop {
		if err := proxy.disconnect(ctx); err != nil {
			proxy.failure = err
			return nil, err
		}
	}
	fmt.Printf("TRANSPORT attempt=%d revision=%d forwarded=%t dropped=%t\n", proxy.attempts, revision, response != nil, drop)
	return &history.SignalWorkflowExecutionResponse{}, nil
}

func (proxy *signalProxy) disconnect(ctx context.Context) error {
	remote, ok := peer.FromContext(ctx)
	if !ok || remote.Addr == nil {
		return fmt.Errorf("missing sender address")
	}
	conn, ok := proxy.connections.LoadAndDelete(remote.Addr.String())
	if !ok {
		return fmt.Errorf("unknown sender %s", remote.Addr)
	}
	return conn.(net.Conn).Close()
}

func startSignalProxy(ctx context.Context, namespace string, env *Env, receiver *common.WorkflowExecution) (*signalProxy, func(), error) {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("HISTORY_PEERS") == "" {
		return nil, nil, fmt.Errorf("signal faults require a disposable Actions run")
	}
	conn, err := historyConn(ctx)
	if err != nil {
		return nil, nil, err
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		conn.Close()
		return nil, nil, err
	}
	proxy := &signalProxy{Listener: listener, client: history.NewHistoryServiceClient(conn), namespace: namespace, pins: faultPins}
	if os.Getenv("OPTIONS_RUN_CHANGE") == "true" {
		proxy.pins = []drainedPin{{31, true, 2, "OK"}, {32, true, 2, "OK"}, {33, false, 2, "NotFound"}, {34, true, 2, "OK"}}
		proxy.changes = &receiverChanges{env: env, runs: []*common.WorkflowExecution{receiver}}
	}
	server := grpc.NewServer()
	history.RegisterHistoryServiceServer(server, proxy)
	if err := os.WriteFile(filepath.Join(os.Getenv("HISTORY_PEERS"), "address"), []byte(listener.Addr().String()), 0600); err != nil {
		listener.Close()
		conn.Close()
		return nil, nil, err
	}
	go server.Serve(proxy)
	return proxy, func() {
		server.Stop()
		conn.Close()
	}, nil
}

func (proxy *signalProxy) verify(ctx context.Context, index int) error {
	count := 0
	want := ""
	for _, pin := range proxy.pins[:index+1] {
		count += pin.attempts
		if pin.attempts > 0 {
			want += fmt.Sprintf("%d %s\n", pin.revision, pin.outcome)
		}
	}
	return eventually(ctx, 10*time.Second, func() error {
		proxy.mu.Lock()
		defer proxy.mu.Unlock()
		if proxy.failure != nil {
			return proxy.failure
		}
		actual, err := os.ReadFile(filepath.Join(os.Getenv("HISTORY_PEERS"), "sender.txt"))
		if err != nil || string(actual) != want || proxy.attempts != count {
			return fmt.Errorf("pin %d: %d sends, receipts %q, want %q: %v", index, proxy.attempts, actual, want, err)
		}
		return nil
	})
}
