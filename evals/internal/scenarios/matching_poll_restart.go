package scenarios

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

func MatchingPollRestart() Scenario {
	return Scenario{Name: "matching_poll_restart", Run: func(ctx context.Context, env *Env) error {
		ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: env.Namespace})
		if err != nil {
			return err
		}
		for _, mode := range []string{"SIGTERM", "SIGTERM-watch", "SIGKILL"} {
			if err := restartWithPolls(ctx, env, ns.GetNamespaceInfo().GetId(), mode); err != nil {
				return fmt.Errorf("%s: %w", mode, err)
			}
		}
		return nil
	}}
}

func restartWithPolls(ctx context.Context, env *Env, ns, mode string) error {
	conn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	bounded, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	var watch grpc.ServerStreamingClient[health.HealthCheckResponse]
	if mode == "SIGTERM-watch" {
		watch, err = health.NewHealthClient(conn).Watch(bounded, &health.HealthCheckRequest{Service: "temporal.api.workflowservice.v1.MatchingService"})
		if err != nil {
			return err
		}
		first, err := watch.Recv()
		if err != nil || first.GetStatus() != health.HealthCheckResponse_SERVING {
			return fmt.Errorf("initial health %v: %v", first, err)
		}
	}
	results := make(map[enums.TaskQueueType]<-chan error)
	for _, kind := range []enums.TaskQueueType{enums.TASK_QUEUE_TYPE_WORKFLOW, enums.TASK_QUEUE_TYPE_ACTIVITY, enums.TASK_QUEUE_TYPE_NEXUS} {
		probe := pollProbe{
			service: matching.NewMatchingServiceClient(conn), namespace: env.Namespace, ns: ns,
			queue: &tq.TaskQueue{Name: "restart-" + uuid.NewString(), Kind: enums.TASK_QUEUE_KIND_NORMAL}, kind: kind,
		}
		result, err := probe.start(bounded, uuid.NewString(), uuid.NewString())
		if err != nil {
			return fmt.Errorf("register %s: %w", kind, err)
		}
		results[kind] = result
	}
	for kind, result := range results {
		select {
		case err := <-result:
			return fmt.Errorf("%s ended before shutdown: %v", kind, err)
		default:
		}
	}
	previous := env.Cluster.PIDs()["matching"]
	start := time.Now()
	want := codes.OK
	if mode == "SIGKILL" {
		want = codes.Unavailable
		err = env.Cluster.CrashService("matching")
	} else {
		err = env.Cluster.StopService("matching")
	}
	if err != nil {
		return err
	}
	elapsed := time.Since(start)
	var failures []error
	for kind, result := range results {
		err := awaitEmptyPoll(result)
		fmt.Printf("%s %s pid=%d stopped in %s poll=%v\n", mode, kind, previous, elapsed, status.Code(err))
		if status.Code(err) != want {
			failures = append(failures, fmt.Errorf("%s want %s: %v", kind, want, err))
		}
	}
	if watch != nil {
		final, err := watch.Recv()
		if err != nil || final.GetStatus() != health.HealthCheckResponse_NOT_SERVING || elapsed < 1700*time.Millisecond || elapsed > 10*time.Second {
			failures = append(failures, fmt.Errorf("health during forced drain %v after %s: %v", final, elapsed, err))
		}
		if _, err := watch.Recv(); err == nil || status.Code(err) == codes.DeadlineExceeded {
			failures = append(failures, fmt.Errorf("health stream not forced closed: %v", err))
		}
	}
	if err := env.Cluster.StartService(ctx, "matching"); err != nil {
		return errors.Join(append(failures, err)...)
	}
	if current := env.Cluster.PIDs()["matching"]; current <= 0 || current == previous {
		return fmt.Errorf("Matching pid %d was not replaced", previous)
	}
	return errors.Join(failures...)
}
