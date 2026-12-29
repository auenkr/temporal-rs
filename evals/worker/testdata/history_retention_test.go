package history

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	common "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/adminservicemock/v1"
	enums "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/api/historyservice/v1"
	p "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/testing/protomock"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestRetentionBoundary(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctrl := gomock.NewController(t)
		admin := adminservicemock.NewMockAdminServiceClient(ctrl)
		registry := namespace.NewMockRegistry(ctrl)
		ns := namespace.NewNamespaceForTest(&p.NamespaceInfo{Id: "ns-id", Name: "fixture"},
			&p.NamespaceConfig{Retention: durationpb.New(24 * time.Hour)}, false, nil, 0)
		registry.EXPECT().GetNamespaceByID(namespace.ID("ns-id")).Return(ns, nil).Times(3)
		scan := Scavenger{adminClient: admin, registry: registry, logger: log.NewNoopLogger(),
			executionDataDurationBuffer: func() time.Duration { return 2 * time.Hour }}
		state := &p.WorkflowMutableState{
			ExecutionInfo:  &p.WorkflowExecutionInfo{NamespaceId: "ns-id", WorkflowId: "expired", LastUpdateTime: timestamppb.New(time.Now().Add(-26 * time.Hour))},
			ExecutionState: &p.WorkflowExecutionState{State: enums.WORKFLOW_EXECUTION_STATE_COMPLETED, RunId: "run-expired"},
		}
		apply := func() {
			t.Helper()
			if err := scan.cleanUpWorkflowPastRetention(t.Context(), state); err != nil {
				t.Fatal(err)
			}
		}
		apply() // Exactly at the boundary. No Admin expectation installed.
		time.Sleep(time.Nanosecond)
		req := &adminservice.DeleteWorkflowExecutionRequest{
			Namespace: "fixture", Execution: &common.WorkflowExecution{WorkflowId: "expired", RunId: "run-expired"}, Archetype: chasm.WorkflowArchetype,
		}
		admin.EXPECT().DeleteWorkflowExecution(gomock.Any(), protomock.Eq(req)).Return(nil, nil)
		apply()
		admin.EXPECT().DeleteWorkflowExecution(gomock.Any(), protomock.Eq(req)).Return(nil, serviceerror.NewNotFound("already deleted"))
		apply()
	})
}

// The suite supplies strict mocks for History, Admin, registry and storage.
func (s *ScavengerTestSuite) TestRetentionPreview() {
	dir := os.Getenv("RETENTION_DIR")
	s.Require().NotEmpty(dir)
	write := func(name string, message proto.Message) {
		data, err := proto.Marshal(message)
		s.Require().NoError(err)
		s.Require().NoError(os.WriteFile(filepath.Join(dir, name), data, 0600))
	}
	now := time.Now().UTC()
	write("now", timestamppb.New(now))
	s.scavenger.executionDataDurationBuffer = func() time.Duration { return 2 * time.Hour }
	ns := namespace.NewNamespaceForTest(&p.NamespaceInfo{Id: "ns-id", Name: "fixture"},
		&p.NamespaceConfig{Retention: durationpb.New(24 * time.Hour)}, false, nil, 0)
	for _, name := range []string{"running", "cache-only", "buffer", "expired", "missing-time", "missing-ns", "lookup-error", "admin-error"} {
		state := &p.WorkflowMutableState{
			ExecutionInfo:  &p.WorkflowExecutionInfo{NamespaceId: "ns-id", WorkflowId: name, LastUpdateTime: timestamppb.New(now.Add(-27 * time.Hour))},
			ExecutionState: &p.WorkflowExecutionState{State: enums.WORKFLOW_EXECUTION_STATE_COMPLETED, RunId: "run-" + name},
		}
		response := &historyservice.DescribeMutableStateResponse{DatabaseMutableState: state, CacheMutableState: proto.Clone(state).(*p.WorkflowMutableState)}
		switch name {
		case "running":
			state.ExecutionState.State = enums.WORKFLOW_EXECUTION_STATE_RUNNING
		case "cache-only":
			response.DatabaseMutableState = nil
		case "buffer":
			state.ExecutionInfo.LastUpdateTime = timestamppb.New(now.Add(-25 * time.Hour))
		case "missing-time":
			state.ExecutionInfo.LastUpdateTime = nil
		}
		write(name+".state", response)
		s.mockHistoryClient.EXPECT().DescribeMutableState(gomock.Any(), protomock.Eq(&historyservice.DescribeMutableStateRequest{
			NamespaceId: "ns-id", Execution: &common.WorkflowExecution{WorkflowId: name, RunId: "run-" + name}, ArchetypeId: chasm.WorkflowArchetypeID,
		})).Return(response, nil)
		fault := errors.New("fixture error")
		if name != "running" && name != "cache-only" {
			call := s.mockRegistry.EXPECT().GetNamespaceByID(namespace.ID("ns-id"))
			switch name {
			case "missing-ns":
				call.Return(nil, serviceerror.NewNamespaceNotFound("fixture"))
			case "lookup-error":
				call.Return(nil, fault)
			default:
				call.Return(ns, nil)
			}
		}
		if name == "expired" || name == "missing-time" || name == "admin-error" {
			req := &adminservice.DeleteWorkflowExecutionRequest{
				Namespace: "fixture", Execution: &common.WorkflowExecution{WorkflowId: name, RunId: "run-" + name}, Archetype: chasm.WorkflowArchetype,
			}
			write(name+".request", req)
			var failure error
			if name == "admin-error" {
				failure = fault
			}
			s.mockAdminClient.EXPECT().DeleteWorkflowExecution(gomock.Any(), protomock.Eq(req)).Return(nil, failure)
		}
		err := s.scavenger.handleTask(context.Background(), taskDetail{namespaceID: "ns-id", workflowID: name, runID: "run-" + name})
		if name == "lookup-error" {
			s.Require().ErrorIs(err, fault)
		} else {
			s.Require().NoError(err)
		}
		s.T().Logf("verified Go %s", name)
	}
}
