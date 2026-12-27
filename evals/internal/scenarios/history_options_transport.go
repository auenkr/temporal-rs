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
	history "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/peer"
)

type signalProxy struct {
	history.UnimplementedHistoryServiceServer
	net.Listener
	connections sync.Map
	client      history.HistoryServiceClient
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
	revision := 17
	if proxy.attempts > 4 {
		revision = 18
	}
	want := uuid.NewSHA1(uuid.Nil, []byte(fmt.Sprintf("reactivation-signal:%d", revision))).String()
	signal := request.GetSignalRequest()
	if proxy.attempts > 6 || request.GetNamespaceId() != proxy.namespace || signal.GetWorkflowExecution().GetWorkflowId() != "temporal-sys-worker-deployment-version:fleet:member" || signal.GetRequestId() != want || signal.GetSignalName() != "reactivate-version" || signal.GetIdentity() != "history-service" || signal.GetInput() != nil {
		proxy.failure = fmt.Errorf("unexpected outbound attempt %d: %v", proxy.attempts, request)
		return nil, proxy.failure
	}
	var response *history.SignalWorkflowExecutionResponse
	forward := proxy.attempts == 3 || proxy.attempts == 4 || proxy.attempts == 6
	drop := proxy.attempts != 4 && proxy.attempts != 6
	if forward {
		var err error
		response, err = proxy.client.SignalWorkflowExecution(ctx, request)
		if err != nil {
			proxy.failure = fmt.Errorf("forward %d: %w", proxy.attempts, err)
			return nil, proxy.failure
		}
	}
	if drop {
		remote, ok := peer.FromContext(ctx)
		if !ok || remote.Addr == nil {
			proxy.failure = fmt.Errorf("missing sender address")
			return nil, proxy.failure
		}
		conn, ok := proxy.connections.LoadAndDelete(remote.Addr.String())
		if !ok {
			proxy.failure = fmt.Errorf("unknown sender %s", remote.Addr)
			return nil, proxy.failure
		}
		if err := conn.(net.Conn).Close(); err != nil {
			proxy.failure = err
			return nil, err
		}
	}
	fmt.Printf("TRANSPORT attempt=%d revision=%d forwarded=%t dropped=%t\n", proxy.attempts, revision, response != nil, drop)
	return &history.SignalWorkflowExecutionResponse{}, nil
}

func startSignalProxy(ctx context.Context, namespace string) (*signalProxy, func(), error) {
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
	proxy := &signalProxy{Listener: listener, client: history.NewHistoryServiceClient(conn), namespace: namespace}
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
	receipts := []string{"17 error\n", "17 ok\n", "18 ok\n"}
	count := []int{1, 2, 2, 2, 3, 3}[index]
	want := ""
	for _, receipt := range receipts[:count] {
		want += receipt
	}
	return eventually(ctx, 10*time.Second, func() error {
		proxy.mu.Lock()
		defer proxy.mu.Unlock()
		if proxy.failure != nil {
			return proxy.failure
		}
		actual, err := os.ReadFile(filepath.Join(os.Getenv("HISTORY_PEERS"), "sender.txt"))
		if err != nil || string(actual) != want || proxy.attempts != 2*count {
			return fmt.Errorf("pin %d: %d sends, receipts %q, want %q: %v", index, proxy.attempts, actual, want, err)
		}
		return nil
	})
}
