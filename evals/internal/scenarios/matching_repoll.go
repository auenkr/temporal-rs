package scenarios

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	enums "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

type repollWorker struct {
	identity, queue string
	sdk             client.Client
	worker          worker.Worker
	mu              sync.Mutex
	rows            []string
}

func (probe *repollWorker) intercept(ctx context.Context, method string, req, reply any, conn *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
	start := time.Now().UnixNano()
	err := invoke(ctx, method, req, reply, conn, opts...)
	end := time.Now().UnixNano()
	var kind, identity string
	switch request := req.(type) {
	case *wf.PollActivityTaskQueueRequest:
		kind, identity = "activity", request.Identity
	case *wf.PollWorkflowTaskQueueRequest:
		kind, identity = "workflow", request.Identity
		if request.GetTaskQueue().GetKind() == enums.TASK_QUEUE_KIND_STICKY {
			kind = "sticky"
		}
	default:
		return err
	}
	token := reply.(interface{ GetTaskToken() []byte }).GetTaskToken()
	probe.mu.Lock()
	probe.rows = append(probe.rows, fmt.Sprintf("%s\t%s\t%d\t%d\t%s\t%t\n", identity, kind, start, end, status.Code(err), len(token) != 0))
	probe.mu.Unlock()
	return err
}

func (probe *repollWorker) stop() {
	probe.worker.Stop()
	probe.sdk.Close()
	probe.mu.Lock()
	defer probe.mu.Unlock()
	file, err := os.Create(filepath.Join(os.Getenv("MATCHING_TRACE_DIR"), probe.identity+".tsv"))
	if err != nil {
		panic(err)
	}
	for _, row := range probe.rows {
		if _, err := file.WriteString(row); err != nil {
			panic(err)
		}
	}
	if err := file.Close(); err != nil {
		panic(err)
	}
}

func (probe *repollWorker) deliver(ctx context.Context, phase string) error {
	ctx, cancel := context.WithTimeout(ctx, 100*time.Second)
	defer cancel()
	value := probe.identity + "-" + phase
	run, err := probe.sdk.ExecuteWorkflow(ctx, client.StartWorkflowOptions{TaskQueue: probe.queue}, activityWorkflow, value)
	if err != nil {
		return fmt.Errorf("start %s: %w", value, err)
	}
	var got string
	if err := run.Get(ctx, &got); err != nil {
		return fmt.Errorf("result %s: %w", value, err)
	}
	return equal("SDK delivery", got, value)
}

func (e *Env) startRepoll(ctx context.Context, index int, route func(string, int, enums.TaskQueueType) (string, error), peer string) (*repollWorker, error) {
	if os.Getenv("MATCHING_TRACE_DIR") == "" {
		return nil, fmt.Errorf("SDK repoll requires matching_trace")
	}
	probe := &repollWorker{identity: fmt.Sprintf("repoll-%02d", index)}
	for candidate := 0; candidate < 512 && probe.queue == ""; candidate++ {
		queue := fmt.Sprintf("%s-%d", probe.identity, candidate)
		for part := 0; part < 4; part++ {
			owner, err := route(queue, part, enums.TASK_QUEUE_TYPE_ACTIVITY)
			if err != nil {
				return nil, err
			}
			if owner != peer {
				break
			}
			if part == 3 {
				probe.queue = queue
			}
		}
	}
	if probe.queue == "" {
		return nil, fmt.Errorf("no activity queue entirely owned by %s", peer)
	}
	sdk, err := client.DialContext(ctx, client.Options{
		HostPort: cluster.FrontendAddress, Namespace: e.Namespace, Identity: probe.identity,
		ConnectionOptions: client.ConnectionOptions{DialOptions: []grpc.DialOption{grpc.WithChainUnaryInterceptor(probe.intercept)}},
	})
	if err != nil {
		return nil, err
	}
	probe.sdk = sdk
	probe.worker = worker.New(sdk, probe.queue, worker.Options{Identity: probe.identity, MaxConcurrentActivityTaskPollers: 1, MaxConcurrentWorkflowTaskPollers: 2, DisableEagerActivities: true})
	register(probe.worker)
	if err := probe.worker.Start(); err != nil {
		sdk.Close()
		return nil, err
	}
	if err := probe.deliver(ctx, "peer"); err != nil {
		probe.stop()
		return nil, err
	}
	return probe, nil
}
