package cluster

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/common/primitives"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type shutdownProbe struct {
	dir, window string
	conn        *grpc.ClientConn
	signal      int64
	notServing  int64
	lastOK      int64
	unavailable int64
	err         error
	queue       *tq.TaskQueue
}

func newShutdownProbe(dir, window string) (*shutdownProbe, error) {
	address := health["matching"].address
	if window == "matching_eviction" {
		address = "127.0.0.1:7335"
	}
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	probe := &shutdownProbe{dir: dir, window: window, conn: conn}
	if window != "matching_eviction" && os.Getenv("MATCHING_SHUTDOWN_CONTROL") == "true" {
		probe.queue = &tq.TaskQueue{Name: "shutdown-" + uuid.NewString(), Kind: enums.TASK_QUEUE_KIND_NORMAL}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		for _, kind := range shutdownKinds {
			_, err := matching.NewMatchingServiceClient(conn).DescribeTaskQueue(ctx, &matching.DescribeTaskQueueRequest{
				NamespaceId: primitives.SystemNamespaceID,
				DescRequest: &wf.DescribeTaskQueueRequest{Namespace: primitives.SystemLocalNamespace, TaskQueue: probe.queue, TaskQueueType: kind},
			})
			if err != nil {
				conn.Close()
				return nil, err
			}
		}
	}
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
	if probe.queue != nil {
		modes := []codes.Code{codes.OK, codes.DeadlineExceeded, codes.Canceled}
		finished := make(chan error, len(shutdownKinds)*len(modes))
		for _, kind := range shutdownKinds {
			for _, mode := range modes {
				go func() {
					time.Sleep(20 * time.Millisecond)
					finished <- probe.poll(kind, mode)
				}()
			}
		}
		defer func() {
			for range cap(finished) {
				if err := <-finished; err != nil && probe.err == nil {
					probe.err = err
				}
			}
		}()
	}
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

var shutdownKinds = []enums.TaskQueueType{enums.TASK_QUEUE_TYPE_WORKFLOW, enums.TASK_QUEUE_TYPE_ACTIVITY, enums.TASK_QUEUE_TYPE_NEXUS}

func (probe *shutdownProbe) poll(kind enums.TaskQueueType, mode codes.Code) error {
	timeout := 10 * time.Second
	if mode == codes.DeadlineExceeded {
		timeout = 8 * time.Millisecond
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if mode == codes.Canceled {
		timer := time.AfterFunc(8*time.Millisecond, cancel)
		defer timer.Stop()
	}
	client := matching.NewMatchingServiceClient(probe.conn)
	const ns, name = primitives.SystemNamespaceID, primitives.SystemLocalNamespace
	id := uuid.NewString()
	var response proto.Message
	var err error
	start := time.Now()
	switch kind {
	case enums.TASK_QUEUE_TYPE_WORKFLOW:
		response, err = client.PollWorkflowTaskQueue(ctx, &matching.PollWorkflowTaskQueueRequest{
			NamespaceId: ns, PollerId: id,
			PollRequest: &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: probe.queue, Identity: id},
		})
	case enums.TASK_QUEUE_TYPE_ACTIVITY:
		response, err = client.PollActivityTaskQueue(ctx, &matching.PollActivityTaskQueueRequest{
			NamespaceId: ns, PollerId: id,
			PollRequest: &wf.PollActivityTaskQueueRequest{Namespace: name, TaskQueue: probe.queue, Identity: id},
		})
	case enums.TASK_QUEUE_TYPE_NEXUS:
		response, err = client.PollNexusTaskQueue(ctx, &matching.PollNexusTaskQueueRequest{
			NamespaceId: ns, PollerId: id,
			Request: &wf.PollNexusTaskQueueRequest{Namespace: name, TaskQueue: probe.queue, Identity: id},
		})
	}
	fmt.Printf("shutdown control %s %s mode=%s start=%s duration=%s size=%d err=%v\n", probe.window, kind, mode, start.Sub(time.Unix(0, probe.signal)), time.Since(start), proto.Size(response), err)
	// The deadline buffer must yield an empty reply. Explicit cancellation can win.
	if mode == codes.Canceled && status.Code(err) == mode && ctx.Err() == context.Canceled && proto.Size(response) == 0 {
		return nil
	}
	if err != nil || proto.Size(response) != 0 {
		return fmt.Errorf("expected empty %s shutdown poll: %v, %v", kind, response, err)
	}
	return nil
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
