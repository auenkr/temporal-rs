//go:build migrationpoll

package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	hs "go.temporal.io/server/api/historyservice/v1"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/service/worker/migration"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const disabledMessage = "The cluster has global namespace disabled. The operation is not supported."
const missingMessage = "GetReplicationStatus response for shard 2 does not contains remote cluster lag-missing"

type lagReader struct {
	hs.UnimplementedHistoryServiceServer
	mu              sync.Mutex
	local           hs.HistoryServiceClient
	namespace, mode string
	calls           []string
	firstPoll       time.Time
	elapsed         time.Duration
	disabled        bool
}

// One method on loopback. The first disabled case reads the actual local
// History guard. All ack levels are synthetic and never enter persistence.
func (l *lagReader) GetReplicationStatus(ctx context.Context, r *hs.GetReplicationStatusRequest) (*hs.GetReplicationStatusResponse, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	caller := headers.GetCallerInfo(ctx)
	if len(r.RemoteClusters) != 1 || caller.CallerName != l.namespace || caller.CallerType != "api" {
		return nil, status.Errorf(codes.InvalidArgument, "unexpected status request %v caller %v", r, caller)
	}
	key := r.RemoteClusters[0]
	l.calls = append(l.calls, key)
	if l.mode == "disabled" && len(l.calls) == 1 {
		_, err := l.local.GetReplicationStatus(ctx, r)
		l.disabled = status.Code(err) == codes.Unavailable && status.Convert(err).Message() == disabledMessage
		if !l.disabled {
			return nil, status.Errorf(codes.Internal, "unexpected local result %v", err)
		}
		return nil, err
	}
	shard := func(id int32, max, ack int64) *hs.ShardReplicationStatus {
		return &hs.ShardReplicationStatus{ShardId: id, MaxReplicationTaskId: max, RemoteClusters: map[string]*hs.ShardReplicationStatusPerCluster{key: {AckedTaskId: ack}}}
	}
	if key == "active" || key == "lag-source" {
		if l.mode == "recovered" {
			return &hs.GetReplicationStatusResponse{Shards: []*hs.ShardReplicationStatus{shard(1, 100, 95), shard(2, 100, 90), {ShardId: 3}}}, nil
		}
		return &hs.GetReplicationStatusResponse{Shards: []*hs.ShardReplicationStatus{shard(1, 100, 80), shard(2, 100, 90), {ShardId: 3}}}, nil
	}
	if l.firstPoll.IsZero() {
		l.firstPoll = time.Now()
	}
	l.elapsed = time.Since(l.firstPoll)
	// Shard 1 reaches its frozen target despite local lag. Shard 2 is
	// caught up to the local maximum. Shard 3 has no target acknowledgement.
	a, b := shard(1, 120, 80), shard(2, 60, 60)
	// The first retry sample satisfies the old snapshot only.
	if l.mode == "recovered" && len(l.calls) == 6 {
		a.RemoteClusters[key].AckedTaskId = 95
	}
	if l.mode == "hold" || (l.mode == "sharded-ready" && len(l.calls) < 8) {
		a.RemoteClusters[key].AckedTaskId = 79
	}
	if l.mode == "heartbeat" && len(l.calls) < 13 {
		a.RemoteClusters[key].AckedTaskId = 79
	}
	if l.mode == "missing" {
		a.RemoteClusters[key].AckedTaskId = 79
		b.RemoteClusters = nil
	}
	return &hs.GetReplicationStatusResponse{Shards: []*hs.ShardReplicationStatus{shard(3, 100, 1), a, b}}, nil
}

func startLagReader(t *testing.T) (*lagReader, hs.HistoryServiceClient, string) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	dial := func(addr string, opts ...grpc.DialOption) hs.HistoryServiceClient {
		conn, err := grpc.NewClient(addr, append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))...)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		return hs.NewHistoryServiceClient(conn)
	}
	l := &lagReader{local: dial("127.0.0.1:7234")}
	server := grpc.NewServer()
	hs.RegisterHistoryServiceServer(server, l)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	return l, dialLagReader(t, listener.Addr().String()), fmt.Sprint(listener.Addr().(*net.TCPAddr).Port)
}

func dialLagReader(t *testing.T, addr string) hs.HistoryServiceClient {
	t.Helper()
	// Mirror the normal outgoing caller headers and service error conversion.
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, resp any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		caller := headers.GetCallerInfo(ctx)
		ctx = metadata.AppendToOutgoingContext(ctx, "caller-name", caller.CallerName, "caller-type", caller.CallerType)
		if err := invoke(ctx, method, req, resp, cc, opts...); err != nil {
			return serviceerror.FromStatus(status.Convert(err))
		}
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return hs.NewHistoryServiceClient(conn)
}

func checkLagReads(t *testing.T, ctx context.Context, cli client.Client, kind, owner, dir, ns string, l *lagReader) {
	t.Helper()
	for _, mode := range []string{"ready", "heartbeat", "missing", "disabled"} {
		l.mu.Lock()
		l.mode, l.namespace, l.calls, l.firstPoll, l.elapsed, l.disabled = mode, ns, nil, time.Time{}, 0, false
		l.mu.Unlock()
		params := migration.CatchUpParams{Namespace: ns, CatchupCluster: "lag-" + mode, TargetCluster: "lag-source"}
		want := []string{"lag-source"}
		polls := 1
		if mode == "heartbeat" {
			params.TargetCluster = ""
			want[0] = "active"
			polls = 12
		}
		if mode == "disabled" {
			want = append(want, "lag-source")
		}
		for range polls {
			want = append(want, params.CatchupCluster)
		}
		run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: primitives.DefaultWorkerTaskQueue, WorkflowExecutionTimeout: 2 * time.Hour}, "catchup", params)
		if err != nil {
			t.Fatal(err)
		}
		wait, cancel := context.WithTimeout(ctx, 40*time.Second)
		err = run.Get(wait, nil)
		cancel()
		l.mu.Lock()
		got, elapsed, disabled := slices.Clone(l.calls), l.elapsed, l.disabled
		l.mu.Unlock()
		t.Logf("lag mode=%s owner=%s calls=%v elapsed=%s disabled=%t err=%v", mode, owner, got, elapsed, disabled, err)
		it := cli.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		h := &history.History{}
		for it.HasNext() {
			e, readErr := it.Next()
			if readErr != nil {
				t.Fatal(readErr)
			}
			h.Events = append(h.Events, e)
		}
		raw, marshalErr := proto.Marshal(h)
		if marshalErr != nil {
			t.Fatal(marshalErr)
		}
		if err := os.WriteFile(filepath.Join(dir, kind+"-lag-"+mode+".pb"), raw, 0600); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got, want) || disabled != (mode == "disabled") || elapsed < time.Duration(polls-1)*time.Second || (err != nil) != (mode == "missing") {
			t.Fatalf("unexpected lag result want %v got %v err=%v", want, got, err)
		}
		checkCatchup(t, h, owner, run, params)
		t.Logf("verified lag owner=%s mode=%s run=%s", owner, mode, run.GetRunID())
	}
}
