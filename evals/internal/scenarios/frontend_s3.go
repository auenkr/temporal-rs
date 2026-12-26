package scenarios

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

var FrontendS3 = Scenario{Name: "frontend_s3", Once: true, Run: frontendS3}
var FrontendGCS = Scenario{Name: "frontend_gcs", Once: true, Run: func(ctx context.Context, env *Env) error { return frontendCloud(ctx, env, true) }}

func frontendS3(ctx context.Context, env *Env) error {
	return frontendCloud(ctx, env, false)
}
func frontendCloud(ctx context.Context, env *Env, gcs bool) error {
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	service := wf.NewWorkflowServiceClient(conn)
	ns := "s3-" + uuid.NewString()
	register := &wf.RegisterNamespaceRequest{
		Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(15 * time.Second),
		HistoryArchivalState: enumspb.ARCHIVAL_STATE_ENABLED, HistoryArchivalUri: "s3://archive-fixture/root/history",
		VisibilityArchivalState: enumspb.ARCHIVAL_STATE_ENABLED, VisibilityArchivalUri: "s3://archive-fixture/root/visibility",
	}
	invalidURIs := map[string]string{"s3:///missing": "78caa285", "s3://absent-bucket/prefix": "4db73244"}
	payloadSize := 800000
	multipart := gcs && os.Getenv("GCS_PUBLICATION") == "multipart"
	signals := 3
	if gcs {
		register.HistoryArchivalUri = "gs://archive-fixture/root_with_under/history"
		register.VisibilityArchivalUri = "gs://archive-fixture/root_with_under/visibility"
		invalidURIs = map[string]string{"gs:///missing": "57a76856", "gs://archive-fixture": "57a76856", "gs://absent-bucket/prefix": ""}
		payloadSize = 64000
		if multipart {
			payloadSize = 800000
			signals = 5
		}
	}
	for uri, hash := range invalidURIs {
		for _, history := range []bool{true, false} {
			invalid := proto.Clone(register).(*wf.RegisterNamespaceRequest)
			if history {
				invalid.HistoryArchivalUri = uri
			} else {
				invalid.VisibilityArchivalUri = uri
			}
			_, err := service.RegisterNamespace(ctx, invalid)
			fmt.Printf("uri=%s history=%t: %v\n", uri, history, err)
			if uri == "gs://absent-bucket/prefix" && status.Code(err) == codes.NotFound && status.Convert(err).Message() == "storage: bucket doesn't exist: googleapi: Error 404: Not Found, Not Found" {
				continue
			}
			if status.Code(err) != codes.Unknown || status.Convert(err).Message() != "something went wrong, please retry ("+hash+")" {
				return fmt.Errorf("invalid archive URI: %v", err)
			}
		}
	}
	if _, err := service.RegisterNamespace(ctx, register); err != nil {
		return fmt.Errorf("register archive: %w", err)
	}
	read := func(execution *commonpb.WorkflowExecution, archived bool) (*historypb.History, error) {
		request := &wf.GetWorkflowExecutionHistoryRequest{Namespace: ns, Execution: execution, MaximumPageSize: 1, SkipArchival: !archived}
		result := &historypb.History{}
		for index := 0; index < 20; index++ {
			page, err := service.GetWorkflowExecutionHistory(ctx, request)
			if err != nil || page.GetArchived() != archived {
				return nil, fmt.Errorf("history archived=%t page %d: %v", archived, index, err)
			}
			result.Events = append(result.Events, page.History.Events...)
			request.NextPageToken = page.NextPageToken
			if len(request.NextPageToken) == 0 {
				if archived && index == 0 {
					return nil, fmt.Errorf("expected multiple Go history blobs")
				}
				return result, nil
			}
			if archived {
				expected := fmt.Sprintf(`{"CloseFailoverVersion":0,"BatchIdx":%d}`, index+1)
				if multipart {
					if index >= len(partBoundaries) {
						return nil, fmt.Errorf("extra multipart page %d", index)
					}
					expected = partBoundaries[index]
				} else if gcs {
					expected = fmt.Sprintf(`{"CloseFailoverVersion":0,"HighestPart":0,"CurrentPart":0,"BatchIdxOffset":%d}`, index+1)
				}
				if string(page.NextPageToken) != expected {
					return nil, fmt.Errorf("unexpected archive cursor: %s", page.NextPageToken)
				}
				fmt.Printf("archive history token: %s\n", page.NextPageToken)
			}
		}
		return nil, fmt.Errorf("history cursor loop")
	}
	executions := map[string]*commonpb.WorkflowExecution{}
	live := map[string]*historypb.History{}
	for index := range 2 {
		id := fmt.Sprintf("archive %d/+%s", index, uuid.NewString())
		execution := &commonpb.WorkflowExecution{WorkflowId: id}
		err := eventually(ctx, 30*time.Second, func() error {
			start, err := service.StartWorkflowExecution(ctx, &wf.StartWorkflowExecutionRequest{Namespace: ns, WorkflowId: id, RequestId: id, WorkflowType: &commonpb.WorkflowType{Name: "archive"}, TaskQueue: &taskqueuepb.TaskQueue{Name: "archive", Kind: enumspb.TASK_QUEUE_KIND_NORMAL}})
			execution.RunId = start.GetRunId()
			return err
		})
		if err != nil {
			return err
		}
		for range signals {
			_, err := service.SignalWorkflowExecution(ctx, &wf.SignalWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: execution, SignalName: "payload", RequestId: uuid.NewString(), Input: &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: bytes.Repeat([]byte("x"), payloadSize)}}}})
			if err != nil {
				return err
			}
		}
		_, err = service.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: execution, Reason: "archive"})
		if err != nil {
			return err
		}
		executions[id] = execution
		live[id], err = read(execution, false)
		if err != nil {
			return err
		}
	}
	for id, execution := range executions {
		if err := env.wantDeleted(ctx, ns, id, execution.RunId); err != nil {
			return err
		}
		archive, err := read(execution, true)
		if err != nil || !proto.Equal(archive, live[id]) {
			return fmt.Errorf("history mismatch: %v", err)
		}
		if multipart {
			if err := checkGCSParts(ctx, service, ns, execution, live[id]); err != nil {
				return err
			}
		}
		missingPart := []byte(`{"CloseFailoverVersion":0,"BatchIdx":99}`)
		if gcs {
			missingPart = []byte(`{"HighestPart":99,"CurrentPart":99}`)
		}
		for _, token := range [][]byte{nil, missingPart, []byte("bad")} {
			missing := proto.Clone(execution).(*commonpb.WorkflowExecution)
			want := codes.NotFound
			message := "requested workflow history does not exist"
			if token == nil {
				missing.RunId = uuid.NewString()
			} else if string(token) == "bad" {
				want = codes.InvalidArgument
				message = "next page token is corrupted"
			} else if gcs {
				want = codes.Unavailable
				message = "storage: object doesn't exist"
			}
			_, err := service.GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{Namespace: ns, Execution: missing, NextPageToken: token})
			if status.Code(err) != want || status.Convert(err).Message() != message {
				return fmt.Errorf("missing history token %s: %v", token, err)
			}
		}
		if gcs {
			continue
		}
		page, err := service.ListArchivedWorkflowExecutions(ctx, &wf.ListArchivedWorkflowExecutionsRequest{Namespace: ns, Query: fmt.Sprintf("WorkflowId = '%s'", id)})
		if err != nil || len(page.GetExecutions()) != 1 || !proto.Equal(page.Executions[0].Execution, execution) {
			return fmt.Errorf("ID lookup: %v", err)
		}
		info := page.Executions[0]
		for field, stamp := range map[string]time.Time{"StartTime": info.StartTime.AsTime(), "CloseTime": info.CloseTime.AsTime()} {
			query := fmt.Sprintf("WorkflowId = '%s' AND %s = '%s' AND SearchPrecision = 'Second'", id, field, stamp.Format(time.RFC3339))
			filtered, err := service.ListArchivedWorkflowExecutions(ctx, &wf.ListArchivedWorkflowExecutionsRequest{Namespace: ns, Query: query})
			if err != nil || !proto.Equal(page, filtered) {
				return fmt.Errorf("%s lookup differs: %v", field, err)
			}
		}
	}
	queries := []string{"", "WorkflowType = 'archive'"}
	if gcs {
		queries = queries[:1]
	}
	for _, query := range queries {
		request := &wf.ListArchivedWorkflowExecutionsRequest{Namespace: ns, PageSize: 1, Query: query}
		seen := map[string]bool{}
		for index := range 4 {
			page, err := service.ListArchivedWorkflowExecutions(ctx, request)
			if err != nil || len(page.GetExecutions()) > 1 {
				return fmt.Errorf("visibility page %d: %v", index, err)
			}
			for _, info := range page.Executions {
				id := info.Execution.WorkflowId
				if seen[id] || !proto.Equal(info.Execution, executions[id]) || info.HistoryLength != int64(len(live[id].Events)) {
					return fmt.Errorf("duplicate or unexpected record %s", id)
				}
				seen[id] = true
				if gcs {
					if index == 0 && string(page.NextPageToken) != `{"Offset":1}` || index == 1 && len(page.NextPageToken) != 0 {
						return fmt.Errorf("GCS cursor %s", page.NextPageToken)
					}
					for field, stamp := range map[string]time.Time{"StartTime": info.StartTime.AsTime(), "CloseTime": info.CloseTime.AsTime()} {
						query := fmt.Sprintf("%s = '%s' AND SearchPrecision = 'Second' AND WorkflowType = 'archive' AND WorkflowId = '%s' AND RunId = '%s'", field, stamp.Format(time.RFC3339), id, info.Execution.RunId)
						filtered, err := service.ListArchivedWorkflowExecutions(ctx, &wf.ListArchivedWorkflowExecutionsRequest{Namespace: ns, Query: query})
						if err != nil || len(filtered.GetExecutions()) != 1 || !proto.Equal(info, filtered.Executions[0]) {
							return fmt.Errorf("GCS %s: %v", query, err)
						}
					}
				}
			}
			request.NextPageToken = page.NextPageToken
			if len(request.NextPageToken) == 0 {
				break
			}
		}
		if len(seen) != 2 || len(request.NextPageToken) != 0 {
			return fmt.Errorf("incomplete archive pagination for %q", query)
		}
	}
	if gcs {
		stamp := time.Now().UTC().Format(time.RFC3339)
		prefix := fmt.Sprintf("CloseTime = '%s'", stamp)
		page, err := service.ListArchivedWorkflowExecutions(ctx, &wf.ListArchivedWorkflowExecutionsRequest{Namespace: ns, Query: prefix + " AND SearchPrecision = 'Day' AND WorkflowId = 'absent'"})
		if err != nil || len(page.GetExecutions()) != 0 || len(page.NextPageToken) != 0 {
			return fmt.Errorf("absent GCS workflow: %v", err)
		}
		for _, request := range []*wf.ListArchivedWorkflowExecutionsRequest{{Namespace: ns, Query: "WorkflowId = 'absent'"}, {Namespace: ns, Query: prefix}, {Namespace: ns, NextPageToken: []byte("bad")}} {
			_, err := service.ListArchivedWorkflowExecutions(ctx, request)
			if status.Code(err) != codes.InvalidArgument {
				return fmt.Errorf("GCS invalid request %v: %v", request, err)
			}
		}
		return nil
	}
	page, err := service.ListArchivedWorkflowExecutions(ctx, &wf.ListArchivedWorkflowExecutionsRequest{Namespace: ns, Query: "WorkflowId = 'absent'"})
	if err != nil || len(page.GetExecutions()) != 0 || len(page.NextPageToken) != 0 {
		return fmt.Errorf("empty S3 prefix: %v", err)
	}
	_, err = service.ListArchivedWorkflowExecutions(ctx, &wf.ListArchivedWorkflowExecutionsRequest{Namespace: ns, Query: "ExecutionStatus = 'Terminated'"})
	if status.Code(err) != codes.InvalidArgument {
		return fmt.Errorf("invalid S3 filter: %v", err)
	}
	return nil
}
