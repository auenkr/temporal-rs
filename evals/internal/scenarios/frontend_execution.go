package scenarios

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

func FrontendExecution(impl string) Scenario {
	return Scenario{Name: "frontend_execution", Run: func(ctx context.Context, env *Env) error {
		validation := executionErrors(ctx, env.Namespace, impl)
		if err := executionReset(ctx, env); err != nil {
			return errors.Join(validation, fmt.Errorf("reset: %w", err))
		}
		for _, explicit := range []bool{false, true} {
			if err := executionTerminate(ctx, env, explicit); err != nil {
				return errors.Join(validation, fmt.Errorf("terminate explicit=%t: %w", explicit, err))
			}
			if err := deleteWorkflow(ctx, env, explicit); err != nil {
				return errors.Join(validation, fmt.Errorf("delete running=%t: %w", explicit, err))
			}
		}
		return validation
	}}
}

func executionErrors(ctx context.Context, namespace, impl string) error {
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	var failures []error
	check := func(name, method string, request proto.Message) {
		err := conn.Invoke(ctx, "/temporal.api.workflowservice.v1.WorkflowService/"+method, request, &emptypb.Empty{})
		if status.Code(err) != codes.InvalidArgument {
			failures = append(failures, fmt.Errorf("%s: expected InvalidArgument, got %v", name, err))
			return
		}
		wire := status.Convert(err).Proto()
		fmt.Printf("frontend_execution %s %s %v\n", impl, name, wire)
		if strings.HasPrefix(wire.Message, "error parsing UpdateMask: proto:\u00a0") {
			wire.Message = strings.Replace(wire.Message, "proto:\u00a0", "proto: ", 1)
		}
		path := filepath.Join(os.Getenv("RESULTS"), "execution-"+name+".pb")
		if impl == "go" {
			data, err := proto.Marshal(wire)
			if err == nil {
				err = os.WriteFile(path, data, 0600)
			}
			if err != nil {
				failures = append(failures, err)
			}
			return
		}
		want := status.Convert(err).Proto()
		data, err := os.ReadFile(path)
		if err == nil {
			err = proto.Unmarshal(data, want)
		}
		if err != nil || !proto.Equal(want, wire) {
			failures = append(failures, fmt.Errorf("%s: Go %v Rust %v read %v", name, want, wire, err))
		}
	}
	bad := &common.WorkflowExecution{WorkflowId: "execution-probe", RunId: "invalid"}
	valid := &common.WorkflowExecution{WorkflowId: "execution-probe"}
	reset := &wf.ResetWorkflowExecutionRequest{Namespace: namespace, WorkflowExecution: bad}
	check("reset-id", "ResetWorkflowExecution", reset)
	reset.RequestId = strings.Repeat("é", 501)
	check("reset-length", "ResetWorkflowExecution", reset)
	reset.RequestId = "probe"
	check("reset-run", "ResetWorkflowExecution", reset)
	check("delete-run", "DeleteWorkflowExecution", &wf.DeleteWorkflowExecutionRequest{Namespace: namespace, WorkflowExecution: bad})
	check("delete-missing", "DeleteWorkflowExecution", &wf.DeleteWorkflowExecutionRequest{Namespace: namespace})
	check("terminate-run", "TerminateWorkflowExecution", &wf.TerminateWorkflowExecutionRequest{Namespace: namespace, WorkflowExecution: bad})
	check("terminate-link", "TerminateWorkflowExecution", &wf.TerminateWorkflowExecutionRequest{Namespace: namespace, WorkflowExecution: valid, Links: []*common.Link{{}}})
	options := &wf.UpdateWorkflowExecutionOptionsRequest{Namespace: namespace, WorkflowExecution: valid}
	check("no-mask", "UpdateWorkflowExecutionOptions", options)
	options.UpdateMask = &fieldmaskpb.FieldMask{Paths: []string{"priority"}}
	check("no-options", "UpdateWorkflowExecutionOptions", options)
	options.WorkflowExecutionOptions = &workflowpb.WorkflowExecutionOptions{Priority: &common.Priority{PriorityKey: -1}}
	check("priority", "UpdateWorkflowExecutionOptions", options)
	options.UpdateMask.Paths = []string{"priority.invalid"}
	check("nested-mask", "UpdateWorkflowExecutionOptions", options)
	options.UpdateMask.Paths = []string{"priority.\x00"}
	check("control-mask", "UpdateWorkflowExecutionOptions", options)
	options.UpdateMask.Paths = []string{"priority.\a\x7f"}
	check("escaped-mask", "UpdateWorkflowExecutionOptions", options)
	return errors.Join(failures...)
}

func executionReset(ctx context.Context, env *Env) error {
	queue := "frontend-reset-" + uuid.NewString()
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: queue}, "reset")
	if err != nil {
		return err
	}
	base := run.GetRunID()
	probe := resetWorkflow{env: env, id: run.GetID(), queue: queue}
	if err := probe.completeTask(ctx, base, false); err != nil {
		return err
	}
	if err := probe.signal(ctx, base, "a"); err != nil {
		return err
	}
	if _, err := probe.poll(ctx, base); err != nil {
		return err
	}
	if err := probe.signal(ctx, base, "b"); err != nil {
		return err
	}
	next, err := probe.reset(ctx, base, "frontend-reset")
	if err != nil {
		return err
	}
	again, err := probe.reset(ctx, base, "frontend-reset")
	if err != nil || next == "" || next == base || again != next {
		return fmt.Errorf("reset retry %q vs %q: %v", again, next, err)
	}
	if err := probe.wantTerminated(ctx, base); err != nil {
		return err
	}
	desc, err := env.Client.DescribeWorkflowExecution(ctx, run.GetID(), base)
	if err != nil || desc.GetWorkflowExtendedInfo().GetResetRunId() != next {
		return fmt.Errorf("reset pointer %q, want %q: %v", desc.GetWorkflowExtendedInfo().GetResetRunId(), next, err)
	}
	if err := probe.completeTask(ctx, next, true); err != nil {
		return err
	}
	return probe.wantHistory(ctx, next, base, slices.Concat(resetPrefix, completedTask, []enums.EventType{enums.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED}))
}

func executionTerminate(ctx context.Context, env *Env, explicit bool) error {
	run, err := env.start(ctx, waitWorkflow)
	if err != nil {
		return err
	}
	if err := env.waitForState(ctx, run, waiting); err != nil {
		return err
	}
	service := env.Client.WorkflowService()
	execution := &common.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}
	priority := &common.Priority{PriorityKey: 3, FairnessKey: "frontend", FairnessWeight: 2}
	response, err := service.UpdateWorkflowExecutionOptions(ctx, &wf.UpdateWorkflowExecutionOptionsRequest{
		Namespace: env.Namespace, WorkflowExecution: execution,
		WorkflowExecutionOptions: &workflowpb.WorkflowExecutionOptions{Priority: priority},
		UpdateMask:               &fieldmaskpb.FieldMask{Paths: []string{"priority"}},
	})
	if err != nil || !proto.Equal(priority, response.GetWorkflowExecutionOptions().GetPriority()) {
		return fmt.Errorf("priority update %v: %v", response, err)
	}
	request := &wf.TerminateWorkflowExecutionRequest{Namespace: env.Namespace, WorkflowExecution: execution}
	reason, identity := "terminated by user via frontend", "frontend-service"
	if explicit {
		reason, identity = "operator stop", "frontend-eval"
		request.Reason, request.Identity = reason, identity
		request.Details, err = converter.GetDefaultDataConverter().ToPayloads("termination-details")
		if err != nil {
			return err
		}
	}
	if _, err := service.TerminateWorkflowExecution(ctx, request); err != nil {
		return err
	}
	var missing *serviceerror.NotFound
	if _, err := service.TerminateWorkflowExecution(ctx, request); !errors.As(err, &missing) {
		return fmt.Errorf("repeat termination: want typed NotFound, got %v", err)
	}
	desc, err := env.Client.DescribeWorkflowExecution(ctx, run.GetID(), run.GetRunID())
	info := desc.GetWorkflowExecutionInfo()
	if err != nil || info.GetStatus() != enums.WORKFLOW_EXECUTION_STATUS_TERMINATED || !proto.Equal(info.GetPriority(), priority) {
		return fmt.Errorf("closed priority/status %v: %v", info, err)
	}
	probe := resetWorkflow{env: env, id: run.GetID()}
	events, err := probe.history(ctx, run.GetRunID())
	if err != nil || len(events) == 0 {
		return fmt.Errorf("termination history: %v", err)
	}
	last := events[len(events)-1].GetWorkflowExecutionTerminatedEventAttributes()
	if last.GetReason() != reason || last.GetIdentity() != identity || !proto.Equal(last.GetDetails(), request.Details) {
		return fmt.Errorf("unexpected termination: %v", last)
	}
	return env.wantEvents(ctx, run, enums.EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED, 1)
}
