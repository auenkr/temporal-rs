package cluster

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

type shutdownProbe struct {
	dir, window string
	conn        *grpc.ClientConn
	signal      int64
	notServing  int64
	lastOK      int64
	unavailable int64
	err         error
}

func newShutdownProbe(dir, window string) (*shutdownProbe, error) {
	conn, err := grpc.NewClient(health["matching"].address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	probe := &shutdownProbe{dir: dir, window: window, conn: conn}
	if err := probe.check(); err != nil || probe.notServing != 0 {
		conn.Close()
		return nil, fmt.Errorf("Matching not serving before SIGTERM: %v", err)
	}
	return probe, nil
}

func (probe *shutdownProbe) check() error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	start := time.Now().UnixNano()
	response, err := healthpb.NewHealthClient(probe.conn).Check(ctx, &healthpb.HealthCheckRequest{Service: health["matching"].name})
	if err != nil {
		return err
	}
	probe.lastOK = start
	if response.GetStatus() != healthpb.HealthCheckResponse_SERVING && probe.notServing == 0 {
		probe.notServing = time.Now().UnixNano()
	}
	return nil
}

func (probe *shutdownProbe) observe() {
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if err := probe.check(); err != nil {
			if status.Code(err) == codes.Unavailable {
				probe.unavailable = time.Now().UnixNano()
			} else {
				probe.err = err
			}
			return
		}
		time.Sleep(time.Millisecond)
	}
	probe.err = fmt.Errorf("Matching still accepts health RPCs five seconds after SIGTERM")
}

func (probe *shutdownProbe) write(exit time.Time) error {
	if probe.err != nil {
		return probe.err
	}
	file, err := os.OpenFile(filepath.Join(probe.dir, "shutdown.tsv"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer file.Close()
	_, err = fmt.Fprintf(file, "%s\t%d\t%d\t%d\t%d\t%d\n", probe.window, probe.signal, probe.notServing, probe.lastOK, probe.unavailable, exit.UnixNano())
	return err
}
