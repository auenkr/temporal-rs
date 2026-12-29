package scenarios

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	commonnexus "go.temporal.io/server/common/nexus"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

// Only the independent Go History callback executor submits this operation.
type automaticCallback struct {
	history  *senderHistory
	op       inboundOperation
	sender   client.Client
	worker   worker.Worker
	workflow string
	run      string
	log      string
	prefix   string
	due      time.Time
}

func automaticResult(workflow.Context) (string, error) {
	return "standalone result", nil
}

func (a *automaticCallback) close() {
	if a.worker != nil {
		a.worker.Stop()
	}
	if a.sender != nil {
		a.sender.Close()
	}
	if a.op.receiver != nil {
		a.op.receiver.server.Close()
	}
}

func (a *automaticCallback) prepare(ctx context.Context, env *Env, ns string) error {
	if _, err := cluster.NexusClientTLS(); err != nil {
		return err
	}
	a.log = filepath.Join(os.Getenv("RUNNER_TEMP"), "nexus-history-tls", "responses")
	raw, err := os.ReadFile(a.log)
	if err != nil {
		return err
	}
	a.prefix = string(raw)
	a.sender, err = client.DialContext(ctx, client.Options{HostPort: "127.0.0.2:7233", Namespace: "temporal-system"})
	if err != nil {
		return fmt.Errorf("independent sender: %w", err)
	}
	a.workflow = "sender-" + uuid.NewString()
	w := worker.New(a.sender, a.workflow, worker.Options{})
	w.RegisterWorkflow(automaticResult)
	if err := w.Start(); err != nil {
		return err
	}
	a.worker = w
	op := &a.op
	op.wire, op.state = "succeeded", enums.NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED
	url := callbackFrontend() + "/namespaces/" + env.Namespace + "/nexus/callback"
	op.receiver, err = startNexusLoopback(ctx, env, url, false)
	if err != nil {
		return err
	}
	op.want, err = standaloneCapture(ctx, env, op.state, &op.token, nil, true, op.receiver.id, op.receiver.tokens)
	if err != nil {
		return err
	}
	op.key.ns, op.key.id, op.key.run, err = commonnexus.CompletionTarget(op.want.Completion)
	if err != nil || op.key.ns != ns || op.key.id != op.receiver.id || op.key.run == "" || op.token == "" {
		return fmt.Errorf("automatic callback target mismatch: %v", err)
	}
	op.snapshot, err = op.key.read(ctx)
	if err != nil || op.snapshot.Version != 3 || op.snapshot.transition.TransitionCount != 2 {
		return fmt.Errorf("automatic initial SQL: %v", err)
	}
	return nil
}

// Read-only observation. Temporal owns scheduling, serialization and delivery.
func (a *automaticCallback) observe(ctx context.Context, want enums.CallbackState, attempt int32) error {
	return eventually(ctx, 35*time.Second, func() error {
		stored, err := a.stored(ctx, attempt)
		if err != nil {
			return err
		}
		desc, err := a.sender.DescribeWorkflowExecution(ctx, a.workflow, a.run)
		if err != nil {
			return err
		}
		if len(desc.Callbacks) != 1 {
			return fmt.Errorf("sender SQL matched but Describe callbacks=%d", len(desc.Callbacks))
		}
		cb := desc.Callbacks[0]
		if cb.State != want || cb.Attempt != attempt {
			return fmt.Errorf("sender state=%s attempt=%d", cb.State, cb.Attempt)
		}
		if err := compareSenderState(stored, cb); err != nil {
			return err
		}
		fmt.Printf("Sender SQL and Describe state=%s attempt=%d equal=true\n", cb.State, attempt)
		if attempt == 1 {
			if cb.LastAttemptFailure == nil || cb.NextAttemptScheduleTime == nil {
				return fmt.Errorf("missing persisted backoff")
			}
			a.due = cb.NextAttemptScheduleTime.AsTime()
		} else if cb.LastAttemptFailure != nil || cb.NextAttemptScheduleTime != nil || cb.LastAttemptCompleteTime.AsTime().Before(a.due) {
			return fmt.Errorf("invalid terminal sender state")
		}
		return nil
	})
}

func (a *automaticCallback) responses(success bool) error {
	want := a.prefix + "503 retryHeaders=0\n"
	if success {
		want += "200 retryHeaders=0\n"
	}
	raw, err := os.ReadFile(a.log)
	if err != nil || string(raw) != want {
		return fmt.Errorf("unexpected sender responses %q: %v", raw, err)
	}
	return nil
}

func (a *automaticCallback) start(ctx context.Context, env *Env) error {
	if env.Cluster.PIDs()["history"] != 0 {
		return fmt.Errorf("target History still running")
	}
	if err := a.startWorkflow(ctx, a.op.receiver.callback); err != nil {
		return err
	}
	if err := a.observe(ctx, enums.CALLBACK_STATE_BACKING_OFF, 1); err != nil {
		return err
	}
	if err := a.responses(false); err != nil {
		return err
	}
	if env.Cluster.PIDs()["history"] != 0 || !time.Now().Before(a.due) {
		return fmt.Errorf("missed sender backoff window")
	}
	if err := a.op.unchanged(ctx); err != nil {
		return err
	}
	fmt.Println("Native sender stopped http=503 retryHeaders=0 attempt=1 backingOff=true sql=unchanged")
	if a.history != nil {
		return a.replaceSender(ctx, env)
	}
	return nil
}

func (a *automaticCallback) recovered(ctx context.Context, env *Env) error {
	if !time.Now().Before(a.due) {
		return fmt.Errorf("successor missed scheduled retry")
	}
	if err := a.op.unchanged(ctx); err != nil {
		return err
	}
	if err := a.observe(ctx, enums.CALLBACK_STATE_SUCCEEDED, 2); err != nil {
		return err
	}
	if err := a.responses(true); err != nil {
		return err
	}
	row, err := a.op.key.read(ctx)
	if err != nil || row.Version != 4 || row.transition.TransitionCount != 3 {
		return fmt.Errorf("automatic terminal SQL: %v", err)
	}
	a.op.snapshot = row
	return a.op.verify(ctx, env)
}

func (a *automaticCallback) cold(ctx context.Context, env *Env) error {
	if a.history != nil {
		if err := a.history.check(ctx); err != nil {
			return err
		}
		if _, err := a.stored(ctx, 2); err != nil {
			return err
		}
	}
	if err := a.responses(true); err != nil {
		return err
	}
	if err := a.op.verify(ctx, env); err != nil {
		return err
	}
	if err := a.op.unchanged(ctx); err != nil {
		return err
	}
	r := a.op.receiver
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.invalid != "" || r.tlsCalls != 1 || len(r.hits) != 1 || r.hits[externalPath+"capture"] != 1 {
		return fmt.Errorf("unexpected automatic operation starts")
	}
	return nil
}

func (a *automaticCallback) startWorkflow(ctx context.Context, url string) error {
	callback := &commonpb.Callback_Nexus{Url: url, Header: map[string]string{
		"temporal-callback-token": a.op.token, "nexus-operation-token": "async-token",
	}}
	start, err := a.sender.WorkflowService().StartWorkflowExecution(ctx, &wf.StartWorkflowExecutionRequest{
		Namespace:           "temporal-system",
		WorkflowId:          a.workflow,
		RequestId:           uuid.NewString(),
		WorkflowType:        &commonpb.WorkflowType{Name: "automaticResult"},
		TaskQueue:           &taskqueuepb.TaskQueue{Name: a.workflow},
		CompletionCallbacks: []*commonpb.Callback{{Variant: &commonpb.Callback_Nexus_{Nexus: callback}}},
	})
	if err != nil {
		return err
	}
	a.run = start.RunId
	return nil
}
