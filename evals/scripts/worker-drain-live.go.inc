package worker

import (
	sdkworker "go.temporal.io/sdk/worker"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/membership"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/service/worker/scanner"
	"google.golang.org/grpc"
	"net"
	"sync"

	"google.golang.org/grpc/health"
	pb "google.golang.org/grpc/health/grpc_health_v1"
)

type drainVisibility struct {
	manager.VisibilityManager
	closed chan struct{}
}

func (v *drainVisibility) Close() { close(v.closed) }

// Wrap the already-running scoped SDK worker with pinned Service.Stop.
// No stock Worker.Start or additional SDK pollers.
func EvalLiveDrain(probe sdkworker.Worker) (string, func(), error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", nil, err
	}
	addr := listener.Addr().String()
	visibility := &drainVisibility{closed: make(chan struct{})}
	logger := log.NewNoopLogger()
	wm := &workerManager{workers: []sdkworker.Worker{probe}, logger: logger}
	wm.status.Store(common.DaemonStatusStarted)
	s := &Service{logger: logger, hostInfo: membership.NewHostInfoFromAddress(addr), scanner: scanner.EvalIdleScanner(), workerManager: wm, perNamespaceWorkerManager: &PerNamespaceWorkerManager{}, visibilityManager: visibility, server: grpc.NewServer(), healthServer: health.NewServer()}
	pb.RegisterHealthServer(s.server, s.healthServer)
	s.healthServer.SetServingStatus(ServiceName, pb.HealthCheckResponse_SERVING)

	go s.server.Serve(listener)
	return addr, sync.OnceFunc(s.Stop), nil
}
