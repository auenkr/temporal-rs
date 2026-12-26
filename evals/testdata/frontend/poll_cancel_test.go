package frontend

import (
	"context"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/namespace"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (s *WorkflowHandlerSuite) TestMatchingCanceledWithLiveCaller() {
	const message = "UpdateTaskQueue: lockTaskQueue: context canceled"
	wh := s.getWorkflowHandler(s.newConfig())
	ctx, cancel := context.WithTimeout(s.T().Context(), 65*time.Second)
	defer cancel()
	ns := namespace.NewLocalNamespaceForTest(
		&persistencespb.NamespaceInfo{Id: s.testNamespaceID.String(), Name: "poll-test"},
		&persistencespb.NamespaceConfig{}, cluster.TestCurrentClusterName,
	)
	s.mockNamespaceCache.EXPECT().GetNamespace(namespace.Name("poll-test")).Return(ns, nil)
	s.mockMatchingClient.EXPECT().PollWorkflowTaskQueue(gomock.Any(), gomock.Any(), gomock.Any()).Return(nil, status.Error(codes.Canceled, message))
	resp, err := wh.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
		Namespace: "poll-test", TaskQueue: &taskqueuepb.TaskQueue{Name: "smoke", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
	})
	s.Require().NoError(ctx.Err())
	s.Require().Nil(resp)
	s.Require().Equal(codes.Canceled, status.Code(err))
	s.Require().Equal(message, status.Convert(err).Message())
}
