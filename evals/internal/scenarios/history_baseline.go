package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/client"
	enums "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type historyWindow struct{}

func historyConn(ctx context.Context, extra ...grpc.DialOption) (*grpc.ClientConn, error) {
	opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	if trace, ok := ctx.Value(historyWindow{}).(*json.Encoder); ok {
		var traceMu sync.Mutex
		opts = append(opts, grpc.WithDisableRetry(), grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			var p peer.Peer
			ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
			defer cancel()
			err := invoke(ctx, method, req, reply, cc, append(opts, grpc.Peer(&p))...)
			if p.Addr == nil || p.Addr.String() != "127.0.0.1:7234" {
				return fmt.Errorf("%s unexpected History peer %v: %w", method, p.Addr, err)
			}
			traceMu.Lock()
			defer traceMu.Unlock()
			if e := trace.Encode(map[string]string{"method": method, "peer": p.Addr.String(), "code": status.Code(err).String(), "message": status.Convert(err).Message()}); e != nil {
				return e
			}
			return err
		}))
	}
	return grpc.NewClient("passthrough:///127.0.0.1:7234", append(opts, extra...)...)
}

func historyBaseline(ctx context.Context, env *Env, impl, ns string, run client.WorkflowRun, result string, taskCheck *taskReadback) error {
	dir := filepath.Join(os.Getenv("RESULTS"), "history-baseline", impl)
	if os.Getenv("LEGACY_DLQ_CONFIG") != "" {
		dir = filepath.Join(os.Getenv("RESULTS"), "history-dlq", impl)
	}
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}
	proof := func(phase string) error {
		pids, err := json.Marshal(env.Cluster.PIDs())
		if err != nil {
			return err
		}
		cmd := exec.CommandContext(ctx, "python3", "scripts/history-baseline.py", phase, impl, string(pids))
		cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
		return cmd.Run()
	}
	if err := proof("before"); err != nil {
		return err
	}
	f, err := os.Create(filepath.Join(dir, "calls.jsonl"))
	if err != nil {
		return err
	}
	defer f.Close()
	ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(f))
	before, err := inspectRun(ctx, ns, run)
	if err != nil {
		return err
	}
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	h := historyservice.NewHistoryServiceClient(conn)
	execution := &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}
	if err := pollWithoutForward(ctx, h, ns, execution); err != nil {
		return err
	}
	state, err := h.GetMutableState(ctx, &historyservice.GetMutableStateRequest{NamespaceId: ns, Execution: execution})
	if err != nil || !proto.Equal(state.GetExecution(), execution) || state.GetNextEventId() != before.next || before.next != 6 {
		return fmt.Errorf("%s mutable state disagrees with execution: %v", impl, err)
	}
	desc, err := h.DescribeMutableState(ctx, &historyservice.DescribeMutableStateRequest{NamespaceId: ns, Execution: execution})
	if err != nil || desc.GetDatabaseMutableState().GetNextEventId() != before.next {
		return fmt.Errorf("%s persisted mutable state mismatch: %v", impl, err)
	}
	if err := checkRemoteMethods(ctx, h, ns, run, desc.GetDatabaseMutableState()); err != nil {
		return fmt.Errorf("%s remote method: %w", impl, err)
	}
	_, err = h.GetMutableState(ctx, &historyservice.GetMutableStateRequest{Execution: execution})
	if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "Namespace not set on request." {
		return fmt.Errorf("%s missing namespace: %v", impl, err)
	}
	health, err := h.DeepHealthCheck(ctx, &historyservice.DeepHealthCheckRequest{})
	if err != nil {
		return fmt.Errorf("%s deep health: %w", impl, err)
	}
	if err := verifyHistoryHealth(health); err != nil {
		return fmt.Errorf("%s deep health: %w", impl, err)
	}
	if err := json.NewEncoder(f).Encode(map[string]any{"health": health}); err != nil {
		return err
	}
	if os.Getenv("LEGACY_DLQ_CONFIG") == "" {
		if err := taskCheck.exercise(ctx, h, before.shard, ns, execution); err != nil {
			return fmt.Errorf("%s task administration: %w", impl, err)
		}
		if err := historyMultiOperation(ctx, env, h, ns); err != nil {
			return fmt.Errorf("%s multi-operation: %w", impl, err)
		}
		if err := updateWithStart(ctx, env); err != nil {
			return fmt.Errorf("%s public multi-operation: %w", impl, err)
		}
		if err := rawHistoryV1(ctx, h, ns, execution, state, before); err != nil {
			return err
		}
	}
	if os.Getenv("EVALS_SCENARIO") == "history_handoff" {
		if os.Getenv("LEGACY_DLQ_CONFIG") == "" {
			if err := signalWithStartProbe(ctx, env, true); err != nil {
				return fmt.Errorf("%s direct signals: %w", impl, err)
			}
			if err := directSystemNexus(ctx, env, ns, h); err != nil {
				return fmt.Errorf("%s direct system Nexus: %w", impl, err)
			}
			if err := sessionProbe(ctx, env, impl, true); err != nil {
				return fmt.Errorf("%s direct session: %w", impl, err)
			}
			if err := baselineWorkflowTasks(ctx, env, ns, h); err != nil {
				return fmt.Errorf("%s direct workflow tasks: %w", impl, err)
			}
			if err := baselineActivityValidity(ctx, env, ns, h); err != nil {
				return fmt.Errorf("%s direct activity validity: %w", impl, err)
			}
			if err := baselineActivities(ctx, env, ns, h); err != nil {
				return fmt.Errorf("%s direct activities: %w", impl, err)
			}
			if err := historyVerifyChild(ctx, env); err != nil {
				return fmt.Errorf("%s direct child completion: %w", impl, err)
			}
			if err := baselineWorkflowControls(ctx, env, ns); err != nil {
				return fmt.Errorf("%s direct workflow controls: %w", impl, err)
			}
			if err := historyDeleteProbe(ctx, env, true); err != nil {
				return fmt.Errorf("%s direct deletion: %w", impl, err)
			}
		}
		if err := legacyDLQ(ctx, h, before.shard, env.Namespace, ns, execution); err != nil {
			return err
		}
	}
	if os.Getenv("LEGACY_DLQ_CONFIG") != "" {
		if err := legacyActivity(ctx, h, env, ns); err != nil {
			return err
		}
	} else {
		if err := historyRepair(ctx, env, h, ns, run); err != nil {
			return fmt.Errorf("%s repair: %w", impl, err)
		}
		before, err = inspectRun(ctx, ns, run)
		if err != nil {
			return err
		}
		if err := historySync(ctx, env, h, ns, before.shard); err != nil {
			return fmt.Errorf("%s history sync: %w", impl, err)
		}
	}
	if err := reread(ctx, env.Namespace, ns, run, impl, before, result); err != nil {
		return err
	}
	after, err := inspectRun(ctx, ns, run)
	if err != nil || after.epoch <= before.epoch || after.shard != before.shard || after.next != before.next || after.nodeBytes != before.nodeBytes {
		return fmt.Errorf("%s shard reacquisition failed: %v", impl, err)
	}
	if err := json.NewEncoder(f).Encode(map[string]any{"shard": before.shard, "range_before": before.epoch, "range_after": after.epoch, "next": after.next, "run": run.GetRunID()}); err != nil {
		return err
	}
	return proof("after")
}

func verifyHistoryHealth(h *historyservice.DeepHealthCheckResponse) error {
	unhealthy := os.Getenv("HISTORY_UNHEALTHY") == "true"
	want := enums.HEALTH_STATE_SERVING
	latency, ratio := 500.0, 0.9
	if unhealthy {
		want = enums.HEALTH_STATE_NOT_SERVING
		latency, ratio = -1, -0.25
	}
	if h.State != want || h.UnenforcedState != want {
		return fmt.Errorf("aggregate state mismatch: %v", h)
	}
	type expected struct {
		kind      string
		threshold float64
		enforced  bool
	}
	checks := []expected{{"grpc_health", 0, true}, {"rpc_latency", latency, true}, {"rpc_error_ratio", 0.9, true}}
	if unhealthy {
		checks = append(checks, expected{"rpc_latency_overall_P99.00", 60000, false}, expected{"rpc_error_ratio_overall", -0.5, false}, expected{"rpc_latency_group_reads_P95.00", 60000, true}, expected{"rpc_error_ratio_group_reads", 1, true})
	}
	checks = append(checks, expected{"persistence_latency", 500, true}, expected{"persistence_error_ratio", ratio, true})
	if len(h.Checks) != len(checks) || h.Checks[0].Message != "historyservice gRPC health check: SERVING" {
		return fmt.Errorf("unexpected checks: %v", h)
	}
	for i, spec := range checks {
		c := h.Checks[i]
		state := enums.HEALTH_STATE_SERVING
		if c.Value > spec.threshold {
			state = enums.HEALTH_STATE_NOT_SERVING
		}
		if c.CheckType != spec.kind || c.Threshold != spec.threshold || c.Enforced != spec.enforced || c.State != state || c.Message == "" || c.Value < 0 || math.IsNaN(c.Value) || math.IsInf(c.Value, 0) {
			return fmt.Errorf("check %d mismatch: %v", i, c)
		}
	}
	return nil
}

func checkRemoteMethods(ctx context.Context, history historyservice.HistoryServiceClient, ns string, run client.WorkflowRun, before *persistencepb.WorkflowMutableState) error {
	ref := &persistencepb.StateMachineRef{Path: []*persistencepb.StateMachineKey{{Type: "nexusoperations.Operation", Id: "1"}}}
	for _, request := range []*historyservice.InvokeStateMachineMethodRequest{
		{NamespaceId: ns, WorkflowId: run.GetID(), RunId: run.GetRunID(), MethodName: "Complete", Ref: ref, Input: []byte{0xff}},
		{NamespaceId: ns, WorkflowId: run.GetID(), RunId: run.GetRunID()},
		{NamespaceId: ns, WorkflowId: run.GetID() + "-missing", MethodName: "missing.method"},
	} {
		result, err := history.InvokeStateMachineMethod(ctx, request)
		want := "executor for remote method " + request.MethodName + ": not registered"
		if result != nil || status.Code(err) != codes.Unknown || status.Convert(err).Message() != want {
			return fmt.Errorf("expected Unknown %q, got %v", want, err)
		}
	}
	after, err := history.DescribeMutableState(ctx, &historyservice.DescribeMutableStateRequest{
		NamespaceId: ns, Execution: &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()},
	})
	if err != nil || !proto.Equal(before, after.GetDatabaseMutableState()) {
		return fmt.Errorf("database mutable state changed after rejected invocations: %v", err)
	}
	return nil
}
