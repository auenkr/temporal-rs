package scenarios

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	command "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	op "go.temporal.io/api/operatorservice/v1"
	querypb "go.temporal.io/api/query/v1"
	"go.temporal.io/api/serviceerror"
	tq "go.temporal.io/api/taskqueue/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

var MatchingQuery = Scenario{Name: "matching_query", Run: matchingQuery}

// The poll carries the first three persistence batches. Continue with the
// worker-facing API using the opaque token returned by Matching.
func checkQueryPages(ctx context.Context, e *Env, task *ws.PollWorkflowTaskQueueResponse, alias string) error {
	events := task.GetHistory().GetEvents()
	token := task.GetNextPageToken()
	if len(events) != 5 || len(token) == 0 || events[3].GetWorkflowTaskCompletedEventAttributes() == nil {
		return fmt.Errorf("expected first five events and a continuation, got %d events, token bytes=%d", len(events), len(token))
	}
	pages := 1
	sizes := []int{len(events)}
	for len(token) > 0 {
		if pages >= 6 {
			return errors.New("query replay continuation did not terminate")
		}
		page, err := e.Client.WorkflowService().GetWorkflowExecutionHistory(ctx, &ws.GetWorkflowExecutionHistoryRequest{
			Namespace: e.Namespace, Execution: task.WorkflowExecution, NextPageToken: token, MaximumPageSize: 1, SkipArchival: true,
		})
		if err != nil {
			return err
		}
		batch := page.GetHistory().GetEvents()
		sizes = append(sizes, len(batch))
		events = append(events, batch...)
		token = page.NextPageToken
		pages++
	}
	if len(events) != 10 || events[5].GetWorkflowExecutionSignaledEventAttributes().GetSignalName() != "next" || events[8].GetWorkflowTaskCompletedEventAttributes() == nil {
		return fmt.Errorf("unexpected paginated query replay %v", events)
	}
	for i, event := range events {
		if event.EventId != int64(i+1) {
			return fmt.Errorf("query replay event %d has ID %d", i+1, event.EventId)
		}
	}
	for index, suffix := range map[int]string{4: "-first", 9: "-second"} {
		fields := events[index].GetUpsertWorkflowSearchAttributesEventAttributes().GetSearchAttributes().GetIndexedFields()
		value := fields[alias]
		var got string
		if len(fields) != 1 || string(value.GetMetadata()["type"]) != "Keyword" || converter.GetDefaultDataConverter().FromPayload(value, &got) != nil || got != task.WorkflowExecution.WorkflowId+suffix {
			return fmt.Errorf("upsert event %d expected typed %s, got %v", index+1, alias, fields)
		}
	}
	fmt.Printf("query replay namespace=%s alias=%s pages=%d sizes=%v events=10 typed upserts=5,10\n", e.Namespace, alias, pages, sizes)
	return nil
}

// Raw worker polls expose the selected queue, query token and replay history.
func matchingQuery(ctx context.Context, e *Env) error {
	if os.Getenv("MATCHING_QUERY_PAGES") != "true" {
		return queryReplay(ctx, e, "EvalsQueryKeyword", false)
	}
	return pairedKeywordNamespaces(ctx, e, func(other *Env, alias string) error {
		return queryReplay(ctx, other, alias, true)
	})
}

func pairedKeywordNamespaces(ctx context.Context, e *Env, probe func(*Env, string) error) error {
	// SQL assigns free fields in arbitrary order. Fill the keyword slots in
	// fresh namespaces so both workers must translate the very same column.
	for _, prefix := range []string{"Blue", "Green"} {
		other, err := setupNamespace(ctx, e.Cluster, "query-"+uuid.NewString(), false)
		if err != nil {
			return err
		}
		defer other.Close()
		attrs := make(map[string]enumspb.IndexedValueType)
		for i := range 10 {
			attrs[fmt.Sprintf("%sQuery%d", prefix, i)] = enumspb.INDEXED_VALUE_TYPE_KEYWORD
		}
		_, err = other.Client.OperatorService().AddSearchAttributes(ctx, &op.AddSearchAttributesRequest{Namespace: other.Namespace, SearchAttributes: attrs})
		if err != nil {
			return err
		}
		ns, err := other.Client.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: other.Namespace})
		if err != nil {
			return err
		}
		alias := ns.GetConfig().GetCustomSearchAttributeAliases()["Keyword01"]
		if !strings.HasPrefix(alias, prefix) {
			return fmt.Errorf("missing %s alias for Keyword01", prefix)
		}
		if err := probe(other, alias); err != nil {
			return fmt.Errorf("%s: %w", prefix, err)
		}
	}
	return nil
}

func queryReplay(ctx context.Context, e *Env, alias string, pages bool) error {
	svc := e.Client.WorkflowService()
	id := "query-" + uuid.NewString()
	normal := &tq.TaskQueue{Name: id, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
	sticky := &tq.TaskQueue{Name: id + "-sticky", NormalName: id, Kind: enumspb.TASK_QUEUE_KIND_STICKY}
	request := &ws.StartWorkflowExecutionRequest{Namespace: e.Namespace, WorkflowId: id, WorkflowType: &commonpb.WorkflowType{Name: "queryProbe"}, TaskQueue: normal, RequestId: uuid.NewString(), WorkflowRunTimeout: durationpb.New(time.Minute)}
	raw := os.Getenv("MATCHING_QUERY_RAW") == "true"
	var start *ws.StartWorkflowExecutionResponse
	var err error
	if raw {
		_, err = e.Client.OperatorService().AddSearchAttributes(ctx, &op.AddSearchAttributesRequest{Namespace: e.Namespace, SearchAttributes: map[string]enumspb.IndexedValueType{alias: enumspb.INDEXED_VALUE_TYPE_KEYWORD}})
		if err != nil {
			return err
		}
		value, err := converter.GetDefaultDataConverter().ToPayload(id)
		if err != nil {
			return err
		}
		request.SearchAttributes = &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{alias: value}}
		// Namespace caches may still be refreshing. Reuse the request ID.
		if err := eventually(ctx, 30*time.Second, func() error {
			start, err = svc.StartWorkflowExecution(ctx, request)
			return err
		}); err != nil {
			return err
		}
	} else {
		start, err = svc.StartWorkflowExecution(ctx, request)
	}
	if err != nil {
		return err
	}
	exec := &commonpb.WorkflowExecution{WorkflowId: id, RunId: start.RunId}
	defer e.Client.TerminateWorkflow(ctx, id, start.RunId, "query probe finished")
	if raw {
		ns, err := svc.DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: e.Namespace})
		if err != nil {
			return err
		}
		conn, err := historyConn(ctx)
		if err != nil {
			return err
		}
		defer conn.Close()
		page, err := historyservice.NewHistoryServiceClient(conn).GetWorkflowExecutionHistory(ctx, &historyservice.GetWorkflowExecutionHistoryRequest{
			NamespaceId: ns.GetNamespaceInfo().GetId(),
			Request:     &ws.GetWorkflowExecutionHistoryRequest{Namespace: e.Namespace, Execution: exec, MaximumPageSize: 100, SkipArchival: true},
		})
		if err != nil {
			return err
		}
		if len(page.GetHistory().GetEvents()) == 0 {
			return errors.New("missing internal raw history")
		}
		fields := page.History.Events[0].GetWorkflowExecutionStartedEventAttributes().GetSearchAttributes().GetIndexedFields()
		var physical string
		for key, value := range fields {
			var decoded string
			if strings.HasPrefix(key, "Keyword") && converter.GetDefaultDataConverter().FromPayload(value, &decoded) == nil && decoded == id {
				physical = key
			}
		}
		if physical == "" || fields[alias] != nil || (pages && physical != "Keyword01") {
			return fmt.Errorf("expected stored keyword field in raw history, got %v", fields)
		}
		fmt.Printf("raw query history physical=%s alias=%s\n", physical, alias)
	}
	poll := func(ctx context.Context, q *tq.TaskQueue) (*ws.PollWorkflowTaskQueueResponse, error) {
		return svc.PollWorkflowTaskQueue(ctx, &ws.PollWorkflowTaskQueueRequest{Namespace: e.Namespace, TaskQueue: q, Identity: "probe"})
	}
	task, err := poll(ctx, normal)
	if err != nil {
		return err
	}
	finish := &ws.RespondWorkflowTaskCompletedRequest{Namespace: e.Namespace, TaskToken: task.TaskToken, Identity: "probe"}
	if pages {
		upsert := func(suffix string) (*command.Command, error) {
			value, err := converter.GetDefaultDataConverter().ToPayload(id + suffix)
			if err != nil {
				return nil, err
			}
			attrs := &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{alias: value}}
			return &command.Command{
				CommandType: enumspb.COMMAND_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES,
				Attributes: &command.Command_UpsertWorkflowSearchAttributesCommandAttributes{
					UpsertWorkflowSearchAttributesCommandAttributes: &command.UpsertWorkflowSearchAttributesCommandAttributes{SearchAttributes: attrs},
				},
			}, nil
		}
		first, err := upsert("-first")
		if err != nil {
			return err
		}
		second, err := upsert("-second")
		if err != nil {
			return err
		}
		finish.Commands = []*command.Command{first}
		if _, err := svc.RespondWorkflowTaskCompleted(ctx, finish); err != nil {
			return err
		}
		if err := e.Client.SignalWorkflow(ctx, id, start.RunId, "next", nil); err != nil {
			return err
		}
		task, err = poll(ctx, normal)
		if err != nil {
			return err
		}
		if !proto.Equal(task.GetWorkflowExecution(), exec) || task.GetStartedEventId() != 8 || task.GetAttempt() != 1 {
			return fmt.Errorf("unexpected second workflow task %v", task)
		}
		finish.TaskToken = task.TaskToken
		finish.Commands = []*command.Command{second}
	}
	finish.StickyAttributes = &tq.StickyExecutionAttributes{WorkerTaskQueue: sticky, ScheduleToStartTimeout: durationpb.New(2 * time.Second)}
	_, err = svc.RespondWorkflowTaskCompleted(ctx, finish)
	if err != nil {
		return err
	}
	for _, stage := range []string{"sticky", "failed", "fallback", "normal"} {
		if err := func() error {
			ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
			defer cancel()
			q := sticky
			if stage == "fallback" || stage == "normal" {
				q = normal
			}
			type polled struct {
				task *ws.PollWorkflowTaskQueueResponse
				err  error
			}
			polls := make(chan polled, 1)
			go func() { t, err := poll(ctx, q); polls <- polled{t, err} }()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(300 * time.Millisecond):
			}
			payload := &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte(stage)}}}
			query := &querypb.WorkflowQuery{QueryType: "probe", QueryArgs: payload}
			type reply struct {
				r   *ws.QueryWorkflowResponse
				err error
			}
			replies := make(chan reply, 1)
			go func() {
				r, err := svc.QueryWorkflow(ctx, &ws.QueryWorkflowRequest{Namespace: e.Namespace, Execution: exec, Query: query})
				replies <- reply{r, err}
			}()
			var p polled
			select {
			case r := <-replies:
				return fmt.Errorf("early query response %v %v", r.r, r.err)
			case p = <-polls:
			case <-ctx.Done():
				return ctx.Err()
			}
			if p.err != nil {
				return p.err
			}
			t := p.task
			events := t.GetHistory().GetEvents()
			if !proto.Equal(t.WorkflowExecution, exec) || !proto.Equal(t.Query, query) || len(t.TaskToken) == 0 || t.GetWorkflowExecutionTaskQueue().GetName() != id || t.Attempt != 1 || t.StartedEventId != 0 || t.PreviousStartedEventId != task.StartedEventId {
				return fmt.Errorf("query task %v", t)
			}
			if pages && q == normal {
				if err := checkQueryPages(ctx, e, t, alias); err != nil {
					return err
				}
			} else if q == sticky && len(events) != 0 || q == normal && (len(events) != 4 || events[0].GetWorkflowExecutionStartedEventAttributes() == nil || events[3].GetWorkflowTaskCompletedEventAttributes() == nil) {
				return fmt.Errorf("replay %v", events)
			}
			if raw && q == normal {
				fields := events[0].GetWorkflowExecutionStartedEventAttributes().GetSearchAttributes().GetIndexedFields()
				value := fields[alias]
				var decoded string
				if len(fields) != 1 || string(value.GetMetadata()["type"]) != "Keyword" || converter.GetDefaultDataConverter().FromPayload(value, &decoded) != nil || decoded != id {
					return fmt.Errorf("query replay expected typed alias %s, got %v", alias, fields)
				}
			}
			completion := &ws.RespondQueryTaskCompletedRequest{Namespace: e.Namespace, TaskToken: t.TaskToken, CompletedType: enumspb.QUERY_RESULT_TYPE_ANSWERED, QueryResult: payload}
			if stage == "failed" {
				completion.CompletedType = enumspb.QUERY_RESULT_TYPE_FAILED
				completion.ErrorMessage = "probe rejected"
				completion.QueryResult = nil
			}
			if _, err := svc.RespondQueryTaskCompleted(ctx, completion); err != nil {
				return err
			}
			r := <-replies
			if stage == "failed" {
				var failed *serviceerror.QueryFailed
				if !errors.As(r.err, &failed) || failed.Message != "probe rejected" {
					return fmt.Errorf("failure %T %v", r.err, r.err)
				}
			} else if r.err != nil || !proto.Equal(r.r.GetQueryResult(), payload) {
				return fmt.Errorf("answer %v %v", r.r, r.err)
			}
			_, err := svc.RespondQueryTaskCompleted(ctx, completion)
			var missing *serviceerror.NotFound
			if !errors.As(err, &missing) || missing.Message != "query task not found, or already expired" {
				return fmt.Errorf("duplicate %T %v", err, err)
			}
			fmt.Printf("query stage=%s queue=%s events=%d duplicate=%q\n", stage, q.Kind, len(events), missing.Message)
			return nil
		}(); err != nil {
			return fmt.Errorf("%s: %w", stage, err)
		}
	}
	return nil
}
