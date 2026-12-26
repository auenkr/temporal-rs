package scenarios

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

func recordArrival(id, run, state string) error {
	dir := os.Getenv("MATCHING_TRACE_DIR")
	if dir == "" {
		return nil
	}
	file, err := os.OpenFile(filepath.Join(dir, "arrivals.tsv"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer file.Close()
	_, err = fmt.Fprintf(file, "%d\t%s\t%s\t%s\n", time.Now().UnixNano(), id, run, state)
	return err
}

func drainArrivals(ctx context.Context, peer *cluster.Cluster, address string, polls []evictionPoll, submit func(string) error) ([]evictionPoll, error) {
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	service := health.NewHealthClient(conn)
	request := &health.HealthCheckRequest{Service: "temporal.api.workflowservice.v1.MatchingService"}
	watch, err := service.Watch(ctx, request)
	if err != nil {
		return nil, err
	}
	first, err := watch.Recv()
	if err != nil || first.GetStatus() != health.HealthCheckResponse_SERVING {
		return nil, fmt.Errorf("initial peer health %v: %v", first, err)
	}
	if err := recordArrival("phase", address, "signal"); err != nil {
		return nil, err
	}
	pid := peer.PIDs()["matching"]
	stopped := make(chan error, 1)
	go func() { stopped <- peer.StopService("matching") }()
	var more []evictionPoll
	during := func() error {
		update, err := watch.Recv()
		if err != nil || update.GetStatus() != health.HealthCheckResponse_NOT_SERVING {
			return fmt.Errorf("peer drain health %v: %v", update, err)
		}
		if err := recordArrival("phase", address, "draining"); err != nil {
			return err
		}
		for _, old := range polls {
			poll := evictionPoll{probe: old.probe, id: uuid.NewString(), worker: uuid.NewString()}
			poll.result, err = poll.probe.start(ctx, poll.id, poll.worker)
			if err != nil {
				return fmt.Errorf("register %s during drain: %w", poll.probe.kind, err)
			}
			more = append(more, poll)
		}
		for range 8 {
			if err := submit("during"); err != nil {
				return err
			}
		}
		last, err := service.Check(ctx, request)
		if err != nil || last.GetStatus() != health.HealthCheckResponse_NOT_SERVING {
			return fmt.Errorf("missed drain interval: %v %v", last, err)
		}
		if err := eventually(ctx, 6*time.Second, func() error {
			_, err := service.Check(ctx, request)
			return equal("peer no longer accepting RPCs", status.Code(err), codes.Unavailable)
		}); err != nil {
			return err
		}
		if err := recordArrival("phase", address, "closed"); err != nil {
			return err
		}
		for _, poll := range more {
			if err := poll.probe.poll(ctx, poll.id, poll.worker); status.Code(err) != codes.Unavailable {
				return fmt.Errorf("%s on closed listener: %v", poll.probe.kind, err)
			}
		}
		for range 8 {
			if err := submit("closed"); err != nil {
				return err
			}
		}
		if _, err := os.Stat(fmt.Sprintf("/proc/%d/exe", pid)); err != nil {
			return fmt.Errorf("peer exited before late arrivals finished: %w", err)
		}
		return nil
	}()
	if err := <-stopped; err != nil {
		return nil, err
	}
	if during != nil {
		return nil, during
	}
	if err := recordArrival("phase", address, "exited"); err != nil {
		return nil, err
	}
	for _, poll := range more {
		if err := poll.probe.poll(ctx, poll.id, poll.worker); status.Code(err) != codes.Unavailable {
			return nil, fmt.Errorf("%s stale destination after exit: %v", poll.probe.kind, err)
		}
	}
	return more, nil
}
