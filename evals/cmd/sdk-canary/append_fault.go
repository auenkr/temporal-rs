package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	common "go.temporal.io/api/common/v1"
	api "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"google.golang.org/protobuf/encoding/protojson"
)

func signalAttempt(ctx context.Context, c client.Client, dir, name, id, run string, step int, retry bool) error {
	input, err := converter.GetDefaultDataConverter().ToPayloads(id)
	if err != nil {
		return err
	}
	signal := fmt.Sprintf("append-%d", step)
	req := &api.SignalWorkflowExecutionRequest{
		Namespace: os.Args[1], WorkflowExecution: &common.WorkflowExecution{WorkflowId: id, RunId: run},
		SignalName: signal, Input: input, Identity: "append-fixture", RequestId: run + "-" + signal,
	}
	raw, err := protojson.Marshal(req)
	if err != nil {
		return err
	}
	base := filepath.Join(dir, name)
	if retry {
		if _, err := c.WorkflowService().SignalWorkflowExecution(ctx, req); err != nil {
			return err
		}
		return os.WriteFile(base+"-retry.json", raw, 0600)
	}
	wait := func(suffix string) error {
		return poll(ctx, func() error {
			_, err := os.Stat(base + suffix)
			return err
		})
	}
	if err := wait(".send"); err != nil {
		return err
	}
	if err := os.WriteFile(base+"-original.json", raw, 0600); err != nil {
		return err
	}
	call, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := c.WorkflowService().SignalWorkflowExecution(call, req)
		done <- err
	}()
	if err := wait(".killed"); err != nil {
		return err
	}
	cancel()
	err = <-done
	if err == nil {
		return fmt.Errorf("unexpected signal acknowledgment")
	}
	fmt.Printf("unacknowledged request %s: %v\n", req.RequestId, err)
	return write(dir, name+".ended", []string{req.RequestId, err.Error()})
}
