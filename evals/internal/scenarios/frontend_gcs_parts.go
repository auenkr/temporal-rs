package scenarios

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/dgryski/go-farm"
	commonpb "go.temporal.io/api/common/v1"
	historypb "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

var partBoundaries = []string{
	`{"CloseFailoverVersion":0,"HighestPart":2,"CurrentPart":0,"BatchIdxOffset":1}`,
	`{"CloseFailoverVersion":0,"HighestPart":2,"CurrentPart":0,"BatchIdxOffset":2}`,
	`{"CloseFailoverVersion":0,"HighestPart":2,"CurrentPart":1,"BatchIdxOffset":0}`,
	`{"CloseFailoverVersion":0,"HighestPart":2,"CurrentPart":1,"BatchIdxOffset":1}`,
	`{"CloseFailoverVersion":0,"HighestPart":2,"CurrentPart":2,"BatchIdxOffset":0}`,
	`{"CloseFailoverVersion":0,"HighestPart":2,"CurrentPart":2,"BatchIdxOffset":1}`,
}

func checkGCSParts(ctx context.Context, service wf.WorkflowServiceClient, namespace string, execution *commonpb.WorkflowExecution, live *historypb.History) error {
	read := func(cursor string, size int32) (*wf.GetWorkflowExecutionHistoryResponse, error) {
		return service.GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{Namespace: namespace, Execution: execution, MaximumPageSize: size, NextPageToken: []byte(cursor)})
	}
	if len(live.Events) != 8 {
		return fmt.Errorf("unexpected multipart event count %d", len(live.Events))
	}
	for _, test := range []struct {
		cursor, next string
		start, end   int
	}{
		{partBoundaries[1], partBoundaries[3], 3, 5},
		{partBoundaries[2], partBoundaries[4], 4, 6},
		{partBoundaries[3], partBoundaries[5], 5, 7},
		{partBoundaries[4], "", 6, 8},
	} {
		page, err := read(test.cursor, 2)
		if err != nil || !page.GetArchived() || string(page.GetNextPageToken()) != test.next || !proto.Equal(page.GetHistory(), &historypb.History{Events: live.Events[test.start:test.end]}) {
			return fmt.Errorf("multipart resume %s: next=%s err=%v", test.cursor, page.GetNextPageToken(), err)
		}
	}
	description, err := service.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: namespace})
	if err != nil {
		return err
	}
	hash := func(value string) uint64 { return farm.Fingerprint64([]byte(value)) }
	key := fmt.Sprintf("root_with_under/history/%d%d%d_0_1.history", hash(description.NamespaceInfo.Id), hash(execution.WorkflowId), hash(execution.RunId))
	request, err := http.NewRequestWithContext(ctx, http.MethodDelete, "http://127.0.0.1:4443/storage/v1/b/archive-fixture/o/"+url.PathEscape(key), nil)
	if err != nil {
		return err
	}
	client := http.Client{Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	response, err := client.Do(request)
	if err != nil {
		return err
	}
	response.Body.Close()
	if response.StatusCode != http.StatusOK && response.StatusCode != http.StatusNoContent {
		return fmt.Errorf("delete GCS part: %s", response.Status)
	}
	for _, cursor := range []string{partBoundaries[1], partBoundaries[2]} {
		page, err := read(cursor, 2)
		if page != nil || status.Code(err) != codes.Unavailable || status.Convert(err).Message() != "storage: object doesn't exist" {
			return fmt.Errorf("missing middle part at %s: %v", cursor, err)
		}
	}
	page, err := read(partBoundaries[4], 2)
	if err != nil || !page.GetArchived() || len(page.GetNextPageToken()) != 0 || !proto.Equal(page.GetHistory(), &historypb.History{Events: live.Events[6:]}) {
		return fmt.Errorf("final part after middle deletion: %v", err)
	}
	fmt.Println("GCS parts 0/1/2: boundary and spanning reads, missing middle, final resume passed")
	return nil
}
