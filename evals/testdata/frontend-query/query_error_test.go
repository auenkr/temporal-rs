package frontend

import (
	"context"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	querypb "go.temporal.io/api/query/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Inject the History result independently of the caller clock.
func (s *WorkflowHandlerSuite) TestQueryHistoryErrorAtDeadline() {
	wh := s.getWorkflowHandler(s.newConfig())
	ctx, cancel := context.WithDeadline(context.Background(), time.Unix(1, 0))
	defer cancel()
	s.mockNamespaceCache.EXPECT().GetNamespaceID(s.testNamespace).Return(s.testNamespaceID, nil).Times(3)
	for _, message := range []string{"Timeout expired", "peer cancelled", "late"} {
		err := status.Error(codes.Canceled, message)
		if message == "late" {
			err = serviceerror.NewDeadlineExceeded(message)
		}
		s.mockHistoryClient.EXPECT().QueryWorkflow(gomock.Any(), gomock.Any()).Return(nil, err)
		_, got := wh.QueryWorkflow(ctx, &workflowservice.QueryWorkflowRequest{
			Namespace: s.testNamespace.String(),
			Execution: &commonpb.WorkflowExecution{WorkflowId: "workflow"},
			Query:     &querypb.WorkflowQuery{QueryType: "state"},
		})
		if message == "late" {
			s.IsType(&serviceerror.DeadlineExceeded{}, got)
			s.EqualError(got, "query timed out before a worker could process it")
		} else {
			s.Same(err, got)
		}
	}
}
