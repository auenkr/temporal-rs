package scenarios

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	workerpb "go.temporal.io/api/worker/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

// MatchingHeartbeat uses raw clients so the public result is visible before SDK retries.
func MatchingHeartbeat(ctx context.Context, e *Env) error {
	dir := os.Getenv("MATCHING_TRACE_DIR")
	if dir == "" {
		return fmt.Errorf("matching_heartbeat requires matching_trace")
	}
	log, err := os.OpenFile(dir+"/heartbeat-public.tsv", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer log.Close()
	watchdog := time.AfterFunc(150*time.Second, func() { panic("heartbeat comparison exceeded 150 seconds") })
	defer watchdog.Stop()
	conn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	front, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer front.Close()
	public := wf.NewWorkflowServiceClient(front)
	direct := matching.NewMatchingServiceClient(conn)
	ns, err := public.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: e.Namespace})
	if err != nil {
		return err
	}
	id := ns.GetNamespaceInfo().GetId()
	key := uuid.NewString()
	request := func(phase string) *wf.RecordWorkerHeartbeatRequest {
		return &wf.RecordWorkerHeartbeatRequest{Namespace: e.Namespace, WorkerHeartbeat: []*workerpb.WorkerHeartbeat{{
			WorkerInstanceKey: key, WorkerIdentity: "heartbeat-control", TaskQueue: phase,
		}}}
	}
	record := func(c context.Context, phase string, viaFrontend bool, opts ...grpc.CallOption) error {
		if viaFrontend {
			_, err := public.RecordWorkerHeartbeat(c, request(phase), opts...)
			return err
		}
		_, err := direct.RecordWorkerHeartbeat(c, &matching.RecordWorkerHeartbeatRequest{NamespaceId: id, HeartbeartRequest: request(phase)}, opts...)
		return err
	}
	check := func(phase string) error {
		r, err := direct.DescribeWorker(ctx, &matching.DescribeWorkerRequest{NamespaceId: id, Request: &wf.DescribeWorkerRequest{Namespace: e.Namespace, WorkerInstanceKey: key}}, grpc.WaitForReady(true))
		if phase == "missing" {
			return equal("registry after restart", status.Code(err), codes.NotFound)
		}
		if err != nil {
			return err
		}
		h := r.GetWorkerInfo().GetWorkerHeartbeat()
		if h.GetWorkerInstanceKey() != key || h.GetWorkerIdentity() != "heartbeat-control" || h.GetTaskQueue() != phase {
			return fmt.Errorf("registry did not retain %s", phase)
		}
		return nil
	}
	probe := func(c context.Context, phase string, public bool, want codes.Code) error {
		fmt.Printf("heartbeat starting %s public=%t\n", phase, public)
		code := status.Code(record(c, phase, public))
		if _, err := fmt.Fprintf(log, "%s\t%t\t%s\n", phase, public, code); err != nil {
			return err
		}
		return equal(phase, code, want)
	}
	for _, mode := range []string{"term", "kill"} {
		if err := probe(ctx, "steady-direct", false, codes.OK); err != nil {
			return err
		}
		if err := check("steady-direct"); err != nil {
			return err
		}
		if err := probe(ctx, "steady-public", true, codes.OK); err != nil {
			return err
		}
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		for _, via := range []bool{false, true} {
			if err := probe(canceled, "pre-cancel", via, codes.Canceled); err != nil {
				return err
			}
		}
		if err := check("steady-public"); err != nil {
			return err
		}
		pid := e.Cluster.PIDs()["matching"]
		if mode == "term" {
			if err := heartbeatDrain(ctx, e, conn, func() error {
				if err := probe(ctx, "drain", false, codes.OK); err != nil {
					return err
				}
				return check("drain")
			}); err != nil {
				return err
			}
		} else if err := e.Cluster.CrashService("matching"); err != nil {
			return err
		}
		if err := probe(ctx, mode+"-offline", false, codes.Unavailable); err != nil {
			return err
		}
		// Hold the listener down until a queued wait-for-ready call is canceled.
		queued, stop := context.WithCancel(ctx)
		timer := time.AfterFunc(150*time.Millisecond, stop)
		err := record(queued, "queued-cancel", false, grpc.WaitForReady(true))
		timer.Stop()
		stop()
		if status.Code(err) != codes.Canceled {
			return fmt.Errorf("queued heartbeat: %v", err)
		}
		bounded, finish := context.WithTimeout(ctx, 2*time.Second)
		code := status.Code(record(bounded, mode+"-public-offline", true))
		finish()
		if _, err := fmt.Fprintf(log, "%s-public-offline\ttrue\t%s\n", mode, code); err != nil {
			return err
		}
		if code != codes.Unavailable && code != codes.DeadlineExceeded {
			return fmt.Errorf("public heartbeat offline: %s", code)
		}
		if err := e.Cluster.StartService(ctx, "matching"); err != nil {
			return err
		}
		if e.Cluster.PIDs()["matching"] == pid {
			return fmt.Errorf("matching PID unchanged")
		}
		if err := check("missing"); err != nil {
			return err
		}
		if err := eventually(ctx, 30*time.Second, func() error {
			return probe(ctx, mode+"-recovered", true, codes.OK)
		}); err != nil {
			return err
		}
		if err := check(mode + "-recovered"); err != nil {
			return err
		}
	}
	return nil
}

func heartbeatDrain(ctx context.Context, e *Env, conn *grpc.ClientConn, probe func() error) error {
	watchCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	svc := health.NewHealthClient(conn)
	req := &health.HealthCheckRequest{Service: "temporal.api.workflowservice.v1.MatchingService"}
	watch, err := svc.Watch(watchCtx, req)
	if err != nil {
		return err
	}
	first, err := watch.Recv()
	if err != nil || first.GetStatus() != health.HealthCheckResponse_SERVING {
		return fmt.Errorf("initial Matching health: %v %v", first, err)
	}
	done := make(chan error, 1)
	go func() { done <- e.Cluster.StopService("matching") }()
	update, err := watch.Recv()
	if err != nil || update.GetStatus() != health.HealthCheckResponse_NOT_SERVING {
		err = fmt.Errorf("draining Matching health: %v %v", update, err)
	} else if err = probe(); err == nil {
		last, healthErr := svc.Check(watchCtx, req)
		if healthErr != nil || last.GetStatus() != health.HealthCheckResponse_NOT_SERVING {
			err = fmt.Errorf("missed drain interval: %v %v", last, healthErr)
		}
	}
	cancel()
	if stopErr := <-done; stopErr != nil {
		return stopErr
	}
	return err
}

// Observe the application worker's public RPC independently of Frontend's
// internal retry loop. Do not log request contents or change the result.
func heartbeatSDKTrace(dir string) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if method != "/temporal.api.workflowservice.v1.WorkflowService/RecordWorkerHeartbeat" {
			return invoke(ctx, method, req, reply, cc, opts...)
		}
		window, err := os.ReadFile(dir + "/window")
		if err != nil {
			return invoke(ctx, method, req, reply, cc, opts...)
		}
		phase, _ := os.ReadFile(dir + "/heartbeat-phase")
		err = invoke(ctx, method, req, reply, cc, opts...)
		f, openErr := os.OpenFile(dir+"/heartbeat-sdk.tsv", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
		if openErr != nil {
			panic(openErr)
		}
		if _, writeErr := fmt.Fprintf(f, "%s\t%s\t%s\n", window, phase, status.Code(err)); writeErr != nil {
			panic(writeErr)
		}
		if closeErr := f.Close(); closeErr != nil {
			panic(closeErr)
		}
		return err
	}
}
