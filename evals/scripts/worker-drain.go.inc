package worker

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	sdkworker "go.temporal.io/sdk/worker"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/membership"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/service/worker/scanner"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	pb "google.golang.org/grpc/health/grpc_health_v1"
)

type drainProbe struct {
	sdkworker.Worker
	entered, release chan struct{}
}

func (p *drainProbe) Stop() { close(p.entered); <-p.release }

type drainVisibility struct {
	manager.VisibilityManager
	closed chan struct{}
}

func (v *drainVisibility) Close() { close(v.closed) }

func TestWorkerDrainOracle(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := listener.Addr().String()
	probe := &drainProbe{entered: make(chan struct{}), release: make(chan struct{})}
	visibility := &drainVisibility{closed: make(chan struct{})}
	logger := log.NewNoopLogger()
	wm := &workerManager{workers: []sdkworker.Worker{probe}, logger: logger}
	wm.status.Store(common.DaemonStatusStarted)
	s := &Service{logger: logger, hostInfo: membership.NewHostInfoFromAddress(addr), scanner: scanner.EvalIdleScanner(), workerManager: wm, perNamespaceWorkerManager: &PerNamespaceWorkerManager{}, visibilityManager: visibility, server: grpc.NewServer(), healthServer: health.NewServer()}
	pb.RegisterHealthServer(s.server, s.healthServer)
	s.healthServer.SetServingStatus(ServiceName, pb.HealthCheckResponse_SERVING)
	defer s.server.Stop()
	go s.server.Serve(listener)
	dial := func() pb.HealthClient {
		c, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		require.NoError(t, err)
		t.Cleanup(func() { c.Close() })
		return pb.NewHealthClient(c)
	}
	req := &pb.HealthCheckRequest{Service: ServiceName}
	streamCtx, stopWatch := context.WithCancel(ctx)
	defer stopWatch()
	watch, err := dial().Watch(streamCtx, req)
	require.NoError(t, err)
	first, err := watch.Recv()
	require.NoError(t, err)
	require.Equal(t, pb.HealthCheckResponse_SERVING, first.Status)
	done := make(chan struct{})
	go func() { s.Stop(); close(done) }()
	select {
	case <-probe.entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	second, err := watch.Recv()
	require.NoError(t, err)
	require.Equal(t, pb.HealthCheckResponse_NOT_SERVING, second.Status)
	time.Sleep(2200 * time.Millisecond)
	select {
	case <-visibility.closed:
		t.Fatal("closed before worker stopped")
	case <-done:
		t.Fatal("early shutdown")
	default:
	}
	third, err := dial().Check(ctx, req)
	require.NoError(t, err)
	require.Equal(t, pb.HealthCheckResponse_NOT_SERVING, third.Status)
	stopWatch()
	close(probe.release)
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	select {
	case <-visibility.closed:
	default:
		t.Fatal("visibility still open")
	}
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if conn != nil {
		conn.Close()
	}
	require.Error(t, err)
	b, err := json.Marshal([]string{first.Status.String(), second.Status.String(), third.Status.String(), "closed"})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("DRAIN_RESULTS"), "go.json"), b, 0600))
}

func TestDrainProcess(t *testing.T) {
	for k, v := range map[string]string{"GITHUB_ACTIONS": "true", "DBNAME": "temporal_drain", "VISIBILITY_DBNAME": "temporal_visibility_drain", "POSTGRES_SEEDS": "127.0.0.1", "DB_PORT": "5432", "TEMPORAL_WORKER_GLOBAL_EVAL_NAMESPACE": "evals-drain"} {
		require.Equal(t, v, os.Getenv(k))
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	path := filepath.Join(os.Getenv("DRAIN_RESULTS"), "process.log")
	out, err := os.Create(path)
	require.NoError(t, err)
	defer out.Close()
	cmd := exec.CommandContext(ctx, os.Getenv("RUST_SERVER"), "--allow-no-auth", "start", "--service", "worker")
	cmd.Stdout = out
	cmd.Stderr = out
	require.NoError(t, cmd.Start())
	defer func() {
		if cmd.ProcessState == nil {
			cancel()
			_ = cmd.Wait()
		}
	}()
	conn, err := grpc.NewClient("127.0.0.1:7239", grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	watch, err := pb.NewHealthClient(conn).Watch(ctx, &pb.HealthCheckRequest{Service: ServiceName}, grpc.WaitForReady(true))
	require.NoError(t, err)
	first, err := watch.Recv()
	require.NoError(t, err)
	require.Equal(t, pb.HealthCheckResponse_SERVING, first.Status)
	require.NoError(t, cmd.Process.Signal(syscall.SIGTERM))
	second, err := watch.Recv()
	require.NoError(t, err)
	require.Equal(t, pb.HealthCheckResponse_NOT_SERVING, second.Status)
	require.NoError(t, conn.Close())
	require.NoError(t, cmd.Wait())
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Contains(t, string(data), "worker stopped")
	require.NotContains(t, string(data), "Failed to stop service")
	require.NotContains(t, string(data), "a part of the worker failed")
	t.Log("scoped process served, reported NOT_SERVING on SIGTERM and exited cleanly")
}
