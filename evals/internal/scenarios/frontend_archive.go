package scenarios

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	namespacepb "go.temporal.io/api/namespace/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

var FrontendArchive = Scenario{Name: "frontend_archive", Once: true, Run: frontendArchive}

func frontendArchive(ctx context.Context, env *Env) error {
	root, err := os.MkdirTemp("", "frontend-archive-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(root)
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	service := wf.NewWorkflowServiceClient(conn)
	ns := "archive-" + uuid.NewString()
	register := &wf.RegisterNamespaceRequest{
		Namespace:                        ns,
		WorkflowExecutionRetentionPeriod: durationpb.New(12 * time.Second),
		HistoryArchivalState:             enumspb.ARCHIVAL_STATE_ENABLED,
		HistoryArchivalUri:               "file://" + filepath.Join(root, "history"),
		VisibilityArchivalState:          enumspb.ARCHIVAL_STATE_ENABLED,
		VisibilityArchivalUri:            "file://" + filepath.Join(root, "visibility"),
	}
	file := filepath.Join(root, "not-a-directory")
	if err := os.WriteFile(file, nil, 0600); err != nil {
		return err
	}
	for _, history := range []bool{true, false} {
		invalid := proto.Clone(register).(*wf.RegisterNamespaceRequest)
		if history {
			invalid.HistoryArchivalUri = "file://" + file
		} else {
			invalid.VisibilityArchivalUri = "file://" + file
		}
		_, err := service.RegisterNamespace(ctx, invalid)
		if status.Code(err) != codes.Unknown || status.Convert(err).Message() != "something went wrong, please retry (c94c63a1)" {
			return fmt.Errorf("register non-directory history=%t: %v", history, err)
		}
	}
	if _, err = service.RegisterNamespace(ctx, register); err != nil {
		return fmt.Errorf("register archival: %w", err)
	}
	for _, change := range []*namespacepb.NamespaceConfig{
		{HistoryArchivalUri: "file://" + root}, {VisibilityArchivalUri: "file://" + root},
	} {
		_, err = service.UpdateNamespace(ctx, &wf.UpdateNamespaceRequest{Namespace: ns, Config: change})
		if status.Code(err) != codes.InvalidArgument {
			return fmt.Errorf("archive URI mutation: %v", err)
		}
	}
	entry, err := service.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: ns})
	if err != nil || entry.GetConfig().GetHistoryArchivalUri() != register.HistoryArchivalUri || entry.GetConfig().GetVisibilityArchivalUri() != register.VisibilityArchivalUri {
		return fmt.Errorf("archive destinations changed: %v %v", entry, err)
	}
	id := uuid.NewString()
	execution := &commonpb.WorkflowExecution{WorkflowId: id}
	err = eventually(ctx, 30*time.Second, func() error {
		response, err := service.StartWorkflowExecution(ctx, &wf.StartWorkflowExecutionRequest{
			Namespace: ns, WorkflowId: id, RequestId: id,
			WorkflowType: &commonpb.WorkflowType{Name: "archive"},
			TaskQueue:    &taskqueuepb.TaskQueue{Name: "archive", Kind: enumspb.TASK_QUEUE_KIND_NORMAL},
			Memo:         &commonpb.Memo{Fields: map[string]*commonpb.Payload{"fixture": {Data: []byte("archive")}}},
		})
		execution.RunId = response.GetRunId()
		return err
	})
	if err != nil {
		return err
	}
	query := fmt.Sprintf("WorkflowId = '%s' AND (WorkflowType = 'archive' AND RunId = '%s')", id, execution.RunId)
	err = eventually(ctx, 30*time.Second, func() error {
		page, err := service.ListWorkflowExecutions(ctx, &wf.ListWorkflowExecutionsRequest{Namespace: ns, Query: query, PageSize: 1})
		if err != nil || len(page.GetExecutions()) != 1 || !proto.Equal(page.Executions[0].Execution, execution) {
			return fmt.Errorf("live list: %v %v", page, err)
		}
		count, err := service.CountWorkflowExecutions(ctx, &wf.CountWorkflowExecutionsRequest{Namespace: ns, Query: query})
		if err != nil || count.GetCount() != 1 {
			return fmt.Errorf("live count: %v %v", count, err)
		}
		return nil
	})
	if err != nil {
		return err
	}
	_, err = service.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: execution, Reason: "archive"})
	if err != nil {
		return err
	}
	read := func(archived bool) (*historypb.History, error) {
		request := &wf.GetWorkflowExecutionHistoryRequest{Namespace: ns, Execution: execution, MaximumPageSize: 1, SkipArchival: !archived}
		history := &historypb.History{}
		for range 10 {
			page, err := service.GetWorkflowExecutionHistory(ctx, request)
			if err != nil || page.GetArchived() != archived {
				return nil, fmt.Errorf("history archived=%t: %v %v", archived, page, err)
			}
			history.Events = append(history.Events, page.GetHistory().GetEvents()...)
			request.NextPageToken = page.NextPageToken
			if len(request.NextPageToken) == 0 {
				return history, nil
			}
		}
		return nil, fmt.Errorf("history pagination did not terminate")
	}
	live, err := read(false)
	if err != nil || len(live.Events) < 3 {
		return fmt.Errorf("live history: %v %v", live, err)
	}
	if err := env.wantDeleted(ctx, ns, id, execution.RunId); err != nil {
		return err
	}
	archive, err := read(true)
	if err != nil || !proto.Equal(live, archive) {
		return fmt.Errorf("archived history differs: %v %v", archive, err)
	}
	request := &wf.ListArchivedWorkflowExecutionsRequest{Namespace: ns, PageSize: 1, Query: query + " AND ExecutionStatus = 'Terminated'"}
	page, err := service.ListArchivedWorkflowExecutions(ctx, request)
	if err != nil || len(page.GetExecutions()) != 1 || len(page.NextPageToken) == 0 || !proto.Equal(page.Executions[0].Execution, execution) || string(page.Executions[0].GetMemo().GetFields()["fixture"].GetData()) != "archive" {
		return fmt.Errorf("archive list: %v %v", page, err)
	}
	request.NextPageToken = page.NextPageToken
	last, err := service.ListArchivedWorkflowExecutions(ctx, request)
	if err != nil || len(last.Executions) != 0 || len(last.NextPageToken) != 0 {
		return fmt.Errorf("archive cursor: %v %v", last, err)
	}
	request.NextPageToken = nil
	request.Query = "ExecutionStatus = 'Completed'"
	empty, err := service.ListArchivedWorkflowExecutions(ctx, request)
	if err != nil || len(empty.Executions) != 0 || len(empty.NextPageToken) != 0 {
		return fmt.Errorf("archive filter: %v %v", empty, err)
	}
	request.Query = "ExecutionStatus = 'Running'"
	if _, err := service.ListArchivedWorkflowExecutions(ctx, request); status.Code(err) != codes.InvalidArgument {
		return fmt.Errorf("invalid archive query: %v", err)
	}
	return nil
}
