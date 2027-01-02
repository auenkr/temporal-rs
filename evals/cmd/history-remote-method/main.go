// Compare the pinned registry in isolation. No method is installed on a server.
package main

import (
	"context"
	"errors"
	"fmt"

	persistence "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/service/history/hsm"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type method struct{}

func (method) Name() string { return "fixture" }
func (method) DeserializeInput(data []byte) (any, error) {
	if len(data) != 1 {
		return nil, errors.New("bad input")
	}
	return data[0], nil
}
func (method) SerializeOutput(value any) ([]byte, error) {
	if value.(byte) == 2 {
		return nil, errors.New("bad output")
	}
	return []byte{0, value.(byte), 255}, nil
}

func main() {
	r := hsm.NewRegistry()
	key := definition.NewWorkflowKey("ns", "workflow", "run")
	ref := hsm.Ref{WorkflowKey: key, StateMachineRef: &persistence.StateMachineRef{MachineTransitionCount: 42}}
	calls := 0
	exec := func(_ context.Context, _ hsm.Environment, target hsm.Ref, value any) (any, error) {
		calls++
		if target.WorkflowKey != key || target.StateMachineRef.MachineTransitionCount != 42 {
			panic("wrong target")
		}
		if value.(byte) == 1 {
			return nil, status.Error(codes.Aborted, "executor stopped")
		}
		return value, nil
	}
	if err := hsm.RegisterRemoteMethod(r, method{}, exec); err != nil {
		panic(err)
	}
	if err := hsm.RegisterRemoteMethod(r, method{}, nil); !errors.Is(err, hsm.ErrDuplicateRegistration) {
		panic("duplicate accepted")
	}
	fmt.Println("remote duplicate rejected")
	for _, tc := range []struct {
		name  string
		input []byte
	}{{"Fixture", nil}, {"fixture", nil}, {"fixture", []byte{1}}, {"fixture", []byte{2}}, {"fixture", []byte{3}}} {
		out, err := r.ExecuteRemoteMethod(context.Background(), nil, ref, tc.name, tc.input)
		s := status.Convert(err)
		fmt.Printf("remote calls=%d code=%d message=%q output=%x\n", calls, s.Code(), s.Message(), out)
	}
}
