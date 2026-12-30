package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	server "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// This dedicated loopback service forwards each incoming attempt once. The
// first successful response is discarded by closing its downstream TCP socket.
type childRelay struct {
	historyservice.UnimplementedHistoryServiceServer
	net.Listener
	connections sync.Map
	upstream    historyservice.HistoryServiceClient
	child       *common.WorkflowExecution
	base        *common.WorkflowExecution
	committed   chan struct{}
	cut         chan struct{}
	retried     chan struct{}
	failures    chan error
	mu          sync.Mutex
	first       *historyservice.RecordChildExecutionCompletedRequest
	remote      string
	calls       int
}

func (r *childRelay) Accept() (net.Conn, error) {
	conn, err := r.Listener.Accept()
	if err == nil {
		r.connections.Store(conn.RemoteAddr().String(), conn)
	}
	return conn, err
}

func (r *childRelay) RecordChildExecutionCompleted(ctx context.Context, req *historyservice.RecordChildExecutionCompletedRequest) (*historyservice.RecordChildExecutionCompletedResponse, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	fail := func(reason string) (*historyservice.RecordChildExecutionCompletedResponse, error) {
		select {
		case r.failures <- fmt.Errorf("relay: %s", reason):
		default:
		}
		return nil, status.Error(codes.Internal, reason)
	}
	p, ok := peer.FromContext(ctx)
	if !ok || !proto.Equal(req.ChildExecution, r.child) || !proto.Equal(req.ParentExecution, r.base) || req.ParentInitiatedId != 5 || req.ChildFirstExecutionRunId != r.child.RunId {
		return fail(fmt.Sprintf("unexpected child notification %v", req))
	}
	addr := p.Addr.String()
	socket, ok := r.connections.Load(addr)
	if !ok {
		return fail("unknown sender connection")
	}
	r.calls++
	if r.calls == 1 {
		r.first, r.remote = req, addr
	} else if r.calls != 2 || addr == r.remote || !proto.Equal(req, r.first) {
		return fail(fmt.Sprintf("unexpected retry attempt=%d peer=%s", r.calls, addr))
	}
	resp, err := r.upstream.RecordChildExecutionCompleted(ctx, req)
	fmt.Printf("child relay run=%s attempt=%d peer=%s upstream=%s\n", r.child.RunId, r.calls, addr, status.Code(err))
	if r.calls == 1 {
		if err != nil {
			return fail(err.Error())
		}
		close(r.committed)
		select {
		case <-ctx.Done():
			return fail("sender left before socket cut")
		case <-r.cut:
		}
		if err := socket.(net.Conn).Close(); err != nil {
			return fail(err.Error())
		}
		fmt.Printf("child response TCP cut run=%s peer=%s\n", r.child.RunId, addr)
	} else {
		if status.Code(err) != codes.NotFound {
			return fail(fmt.Sprintf("retry result %v", err))
		}
		close(r.retried)
	}
	return resp, err
}

func startChildRelay() (*childRelay, func(), error) {
	listener, err := net.Listen("tcp", "127.0.0.1:18989")
	if err != nil {
		return nil, nil, err
	}
	conn, err := grpc.NewClient("passthrough:///127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		listener.Close()
		return nil, nil, err
	}
	r := &childRelay{Listener: listener, upstream: historyservice.NewHistoryServiceClient(conn), failures: make(chan error, 1)}
	s := grpc.NewServer()
	historyservice.RegisterHistoryServiceServer(s, r)
	go s.Serve(r)
	return r, func() { s.Stop(); conn.Close() }, nil
}

func (r *childRelay) arm(base, child *common.WorkflowExecution) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.base, r.child = base, child
	r.committed, r.cut, r.retried = make(chan struct{}), make(chan struct{}), make(chan struct{})
	r.calls, r.first, r.remote = 0, nil, ""
}

func (r *childRelay) wait(ctx context.Context, signal chan struct{}) error {
	select {
	case err := <-r.failures:
		return err
	case <-signal:
		return nil
	case <-time.After(45 * time.Second):
		return fmt.Errorf("child relay timed out after 45s")
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *childRelay) pendingTask(ctx context.Context, db *workerCluster) (int64, error) {
	if err := r.wait(ctx, r.committed); err != nil {
		return 0, err
	}
	key := uuid.MustParse(r.child.RunId)
	rows, err := db.sql(ctx, fmt.Sprintf(`SELECT encode(t.data,'hex') FROM transfer_tasks t JOIN executions e USING (shard_id)
WHERE e.run_id=decode('%x','hex') AND position(convert_to('%s','UTF8') IN t.data)>0`, key[:], key.String()))
	if err != nil {
		return 0, err
	}
	var id int64
	for _, raw := range strings.Fields(rows) {
		var task persistence.TransferTaskInfo
		data, err := hex.DecodeString(raw)
		if err != nil || proto.Unmarshal(data, &task) != nil {
			return 0, fmt.Errorf("invalid child task")
		}
		if task.TaskType == server.TASK_TYPE_TRANSFER_CLOSE_EXECUTION && task.RunId == r.child.RunId && task.WorkflowId == r.child.WorkflowId {
			if id != 0 {
				return 0, fmt.Errorf("multiple close tasks before loss")
			}
			id = task.TaskId
		}
	}
	if id <= 0 {
		return 0, fmt.Errorf("no durable close task before loss")
	}
	return id, nil
}

func (r *childRelay) verify(pid int, taskID int64) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	select {
	case err := <-r.failures:
		return err
	default:
	}
	path := filepath.Join(os.Getenv("RESULTS"), "child-net", fmt.Sprintf("%s.%d.%d", r.child.RunId, pid, taskID))
	raw, err := os.ReadFile(path)
	lines := strings.Split(strings.TrimSpace(string(raw)), "\n")
	if err != nil || r.calls != 2 || !validChildSender(lines) {
		return fmt.Errorf("sender pid=%d task=%d answers=%q calls=%d: %v", pid, taskID, raw, r.calls, err)
	}
	fmt.Printf("child network verified pid=%d task=%d calls=%d senderResults=%d sender=%q\n", pid, taskID, r.calls, len(lines), raw)
	return nil
}

// A sender can observe a canceled transport operation between the dropped
// response and reconnect without delivering another RPC to the relay.
func validChildSender(lines []string) bool {
	if len(lines) == 2 && lines[0] == "*serviceerror.Unavailable error reading from server: EOF" {
		return strings.HasPrefix(lines[1], "*serviceerror.NotFound ")
	}
	if len(lines) != 2 && len(lines) != 3 {
		return false
	}
	return lines[0] == `Err(Status { code: Unavailable, message: "transport error", source: None })` &&
		(len(lines) == 2 || lines[1] == `Err(Status { code: Unavailable, message: "operation was canceled", source: None })`) &&
		strings.HasPrefix(lines[len(lines)-1], "Err(Status { code: NotFound,")
}
