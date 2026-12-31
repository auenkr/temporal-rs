// Compiled into the disposable History server only. Never hold a workflow
// lease while waiting. Neither commands nor signal payloads are modified.
package api

import (
	"context"
	"fmt"
	"os"
	"sync"
	"time"

	commandpb "go.temporal.io/api/command/v1"
	"go.temporal.io/api/workflowservice/v1"
	d "go.temporal.io/server/api/deployment/v1"
	"go.temporal.io/server/common/payloads"
)

const ackParent = "temporal-sys-worker-deployment:provider"

func outgoingBuild() string {
	switch os.Getenv("DEPLOYMENT_LEGACY_SWITCH") {
	case "current", "drain-deny", "drain-refresh", "drain-direct", "drain-public-go", "drain-public-rust":
		return "current"
	}
	return "build"
}

type ackBarrier struct {
	once  sync.Once
	ready chan struct{}
}

func (b *ackBarrier) release() { b.once.Do(func() { close(b.ready) }) }
func (b *ackBarrier) wait(ctx context.Context, phase string) {
	select {
	case <-b.ready:
		fmt.Println("ack-gate passed", phase)
	case <-ctx.Done():
		fmt.Println("ack-gate failed", phase, ctx.Err())
	case <-time.After(5 * time.Second):
		fmt.Println("ack-gate failed", phase, "timeout")
	}
}

var (
	activation = ackBarrier{ready: make(chan struct{})}
	closing    = ackBarrier{ready: make(chan struct{})}
	delivered  = ackBarrier{ready: make(chan struct{})}
)

// Deferred by the signal handler, so the parent can only resume after the
// real second signal has committed to History.
func EvalAckSignal(ctx context.Context, req *workflowservice.SignalWorkflowExecutionRequest, result *error) func() {
	noop := func() {}
	if req.GetWorkflowExecution().GetWorkflowId() != ackParent || req.GetSignalName() != "propagation-complete" {
		return noop
	}
	var done d.PropagationCompletionInfo
	if payloads.Decode(req.Input, &done) != nil || done.RevisionNumber != 3 {
		return noop
	}
	switch done.BuildId {
	case "next":
		activation.wait(ctx, "next")
	case outgoingBuild():
		closing.wait(ctx, done.BuildId)
		return func() {
			if *result == nil {
				delivered.release()
			}
		}
	}
	return noop
}

func EvalAckCompletion(ctx context.Context, id string, commands []*commandpb.Command, result *error) func() {
	noop := func() {}
	if id != ackParent {
		return noop
	}
	for _, cmd := range commands {
		can := cmd.GetContinueAsNewWorkflowExecutionCommandAttributes()
		if can == nil {
			continue
		}
		var args d.WorkerDeploymentWorkflowArgs
		if payloads.Decode(can.Input, &args) != nil || args.GetState().GetRoutingConfig().GetRevisionNumber() != 3 {
			continue
		}
		pending := args.State.PropagatingRevisions
		if pending[outgoingBuild()] == nil {
			continue
		}
		if pending["next"] != nil {
			return func() {
				if *result == nil {
					activation.release()
				}
			}
		}
		if os.Getenv("DEPLOYMENT_ACK_SCHEDULE") == "collision" {
			closing.release()
			delivered.wait(ctx, "buffered")
		} else {
			return func() {
				if *result == nil {
					closing.release()
				}
			}
		}
	}
	return noop
}
