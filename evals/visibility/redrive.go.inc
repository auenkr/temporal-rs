// Runner-only client for the History RPCs used by a DLQ merge.
package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	command "go.temporal.io/api/command/v1"
	api "go.temporal.io/api/common/v1"
	enum "go.temporal.io/api/enums/v1"
	operator "go.temporal.io/api/operatorservice/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	frontend "go.temporal.io/api/workflowservice/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/common/payload"
	"go.temporal.io/server/common/searchattribute/sadefs"
	"go.temporal.io/server/common/tasktoken"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"io"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	admin "go.temporal.io/server/api/adminservice/v1"
	common "go.temporal.io/server/api/common/v1"
	enums "go.temporal.io/server/api/enums/v1"
	history "go.temporal.io/server/api/historyservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func main() {
	if os.Getenv("GITHUB_ACTIONS") != "true" {
		panic("runner only")
	}
	switch os.Args[1] {
	case "attributes":
		registerAttributes(os.Args[2], os.Args[3], os.Args[4])
		return
	case "route":
		count := int64(0)
		if len(os.Args) > 4 {
			var err error
			count, err = strconv.ParseInt(os.Args[4], 10, 64)
			check(err)
		}
		route(os.Args[2], os.Args[3], count)
		return
	case "retype":
		retypeAttribute(os.Args[2], os.Args[3], os.Args[4])
		return
	case "registered":
		registered(os.Args[2], os.Args[3:])
		return
	case "operator":
		operate(os.Args[2], os.Args[3], os.Args[4:])
		return
	case "refresh":
		refresh(os.Args[2:])
		return
	case "start":
		startWorkflow(os.Args[2], os.Args[3], os.Args[4])
		return
	case "burst":
		startMany(os.Args[2], os.Args[3], os.Args[4])
		return
	case "finish", "delete", "purge", "refreshed":
		changeWorkflow(os.Args[1], os.Args[2])
		return
	case "listed":
		listed(os.Args[2:])
		return
	case "dlq", "redrive":
		visibilityDLQ(os.Args[1] == "redrive")
		return
	case "public-start":
		publicStart(os.Args[2])
		return
	case "public-redelivery":
		publicRedelivery(os.Args[2])
		return
	case "divergent":
		divergent(os.Args[2])
		return
	case "shadow":
		limit, err := strconv.Atoi(os.Args[2])
		check(err)
		shadow(time.Duration(limit) * time.Millisecond)
		return
	}
	// Queue V2 retains the last physical row even when the logical queue is empty.
	if os.Args[1] == "untrusted" {
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Second)
		defer cancel()
		for _, port := range []string{"7233", "17233"} {
			conn, err := grpc.NewClient("127.0.0.1:"+port, grpc.WithTransportCredentials(insecure.NewCredentials()))
			check(err)
			client := frontend.NewWorkflowServiceClient(conn)
			_, listErr := client.ListWorkflowExecutions(ctx, &frontend.ListWorkflowExecutionsRequest{Namespace: "local", PageSize: 10})
			_, countErr := client.CountWorkflowExecutions(ctx, &frontend.CountWorkflowExecutionsRequest{Namespace: "local"})
			conn.Close()
			for _, failure := range []error{listErr, countErr} {
				fmt.Printf("untrusted TLS port=%s error=%v\n", port, failure)
				if status.Code(failure) != codes.Unavailable && status.Code(failure) != codes.Internal {
					panic("expected TLS transport rejection")
				}
			}
		}
		return
	}
	if os.Args[1] == "dual" {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		conn, err := grpc.NewClient("127.0.0.1:7233", grpc.WithTransportCredentials(insecure.NewCredentials()))
		check(err)
		defer conn.Close()
		for {
			reply, err := health.NewHealthClient(conn).Check(ctx, &health.HealthCheckRequest{Service: "temporal.api.workflowservice.v1.WorkflowService"}, grpc.WaitForReady(true))
			check(err)
			if reply.Status == health.HealthCheckResponse_SERVING {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		client := frontend.NewWorkflowServiceClient(conn)
		query := "WorkflowId = '" + strings.Split(os.Args[2], "~")[0] + "'"
		page, err := client.ListWorkflowExecutions(ctx, &frontend.ListWorkflowExecutionsRequest{Namespace: "local", Query: query, PageSize: 10})
		check(err)
		total, err := client.CountWorkflowExecutions(ctx, &frontend.CountWorkflowExecutionsRequest{Namespace: "local", Query: query})
		check(err)
		want, err := strconv.Atoi(os.Args[3])
		check(err)
		if len(page.Executions) != want || len(page.NextPageToken) != 0 || total.Count != int64(want) {
			panic(fmt.Sprintf("want %d got %v %v", want, page, total))
		}
		if want == 1 {
			e := page.Executions[0].Execution
			if e.WorkflowId+"~"+e.RunId != os.Args[2] {
				panic(e.String())
			}
		}
		return
	}
	if os.Args[1] == "poll" {
		ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
		defer cancel()
		conn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
		check(err)
		defer conn.Close()
		client := matching.NewMatchingServiceClient(conn)
		hc, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
		check(err)
		defer hc.Close()
		h := history.NewHistoryServiceClient(hc)
		expected := map[string]bool{os.Args[2]: true, os.Args[3]: true}
		for len(expected) > 0 {
			task, err := client.PollWorkflowTaskQueue(ctx, &matching.PollWorkflowTaskQueueRequest{
				NamespaceId: "07f740a0-f6bb-4157-a30f-22063109b9e6", PollerId: "visibility-single-poller",
				PollRequest: &frontend.PollWorkflowTaskQueueRequest{Namespace: "local", Identity: "visibility-eval", TaskQueue: &tq.TaskQueue{Name: "visibility-matching-probe", Kind: enum.TASK_QUEUE_KIND_NORMAL}},
			})
			check(err)
			execution := task.GetWorkflowExecution()
			id := execution.GetWorkflowId() + "~" + execution.GetRunId()
			if !expected[id] || len(task.TaskToken) == 0 || task.StartedEventId <= 2 {
				panic(fmt.Sprintf("unexpected poll %s event=%d", id, task.StartedEventId))
			}
			fmt.Printf("Matching poll delivered %s started=%d\n", id, task.StartedEventId)
			_, err = h.RespondWorkflowTaskCompleted(ctx, &history.RespondWorkflowTaskCompletedRequest{
				NamespaceId: "07f740a0-f6bb-4157-a30f-22063109b9e6",
				CompleteRequest: &frontend.RespondWorkflowTaskCompletedRequest{Namespace: "local", Identity: "visibility-eval", TaskToken: task.TaskToken,
					Commands: []*command.Command{{CommandType: enum.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &command.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &command.CompleteWorkflowExecutionCommandAttributes{}}}},
				},
			})
			check(err)
			_, err = h.RespondWorkflowTaskCompleted(ctx, &history.RespondWorkflowTaskCompletedRequest{
				NamespaceId:     "07f740a0-f6bb-4157-a30f-22063109b9e6",
				CompleteRequest: &frontend.RespondWorkflowTaskCompletedRequest{Namespace: "local", Identity: "visibility-eval", TaskToken: task.TaskToken},
			})
			fmt.Printf("repeated completion code=%s message=%q\n", status.Code(err), status.Convert(err).Message())
			if status.Code(err) != codes.NotFound {
				panic(err)
			}
			delete(expected, id)
		}
		return
	}
	if os.Args[1] == "matching" {
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
		defer cancel()
		conn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
		check(err)
		defer conn.Close()
		for {
			reply, err := health.NewHealthClient(conn).Check(ctx, &health.HealthCheckRequest{Service: "temporal.api.workflowservice.v1.MatchingService"}, grpc.WaitForReady(true))
			check(err)
			if reply.Status == health.HealthCheckResponse_SERVING {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		_, err = matching.NewMatchingServiceClient(conn).AddWorkflowTask(ctx, &matching.AddWorkflowTaskRequest{
			NamespaceId: "07f740a0-f6bb-4157-a30f-22063109b9e6",
			Execution:   &api.WorkflowExecution{WorkflowId: os.Args[2], RunId: os.Args[3]},
			TaskQueue:   &tq.TaskQueue{Name: "visibility-matching-probe", Kind: enum.TASK_QUEUE_KIND_NORMAL}, ScheduledEventId: 2,
		})
		check(err)
		return
	}
	if os.Args[1] == "ready" {
		ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
		defer cancel()
		conn, err := grpc.NewClient("127.0.0.1:17233", grpc.WithTransportCredentials(insecure.NewCredentials()))
		check(err)
		defer conn.Close()
		for {
			reply, err := health.NewHealthClient(conn).Check(ctx, &health.HealthCheckRequest{Service: "temporal.api.workflowservice.v1.WorkflowService"}, grpc.WaitForReady(true))
			check(err)
			if reply.Status == health.HealthCheckResponse_SERVING {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	if os.Args[1] == "query" {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		conn, err := grpc.NewClient("127.0.0.1:7233", grpc.WithTransportCredentials(insecure.NewCredentials()))
		check(err)
		defer conn.Close()
		queryUpdate(ctx, frontend.NewWorkflowServiceClient(conn), os.Args[2], os.Args[3], false)
		return
	}
	if os.Args[1] == "task-type" {
		raw, err := hex.DecodeString(os.Args[2])
		check(err)
		var task persistence.VisibilityTaskInfo
		check(proto.Unmarshal(raw, &task))
		fmt.Println(int32(task.TaskType))
		return
	}
	if os.Args[1] == "depth" {
		raw, err := hex.DecodeString(os.Args[2])
		check(err)
		var q persistence.Queue
		check(proto.Unmarshal(raw, &q))
		last, err := strconv.ParseInt(os.Args[3], 10, 64)
		check(err)
		if len(q.Partitions) != 1 || q.Partitions[0] == nil {
			panic(q.String())
		}
		fmt.Println(last + 1 - q.Partitions[0].MinMessageId)
		return
	}
	expected, err := strconv.ParseInt(os.Args[1], 10, 64)
	check(err)
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	check(err)
	defer conn.Close()
	client := history.NewHistoryServiceClient(conn)
	key := &common.HistoryDLQKey{TaskCategory: 4, SourceCluster: "active", TargetCluster: "active"}
	req := &history.GetDLQTasksRequest{DlqKey: key, PageSize: 3}
	page, err := client.GetDLQTasks(ctx, req, grpc.WaitForReady(true))
	check(err)
	if path := os.Getenv("PARTIAL_PATH"); path != "" {
		var expectedTasks map[string]int64
		check(json.Unmarshal([]byte(os.Getenv("PARTIAL_TASKS")), &expectedTasks))
		start, err := strconv.Atoi(os.Getenv("PARTIAL_START"))
		check(err)
		offset := start
		beforeDelete := os.Getenv("BEFORE_DELETE") == "1"
		if beforeDelete {
			offset = 0
		}
		if len(page.DlqTasks) != 2-offset {
			panic(page.String())
		}
		var order []string
		for i, e := range page.DlqTasks {
			var t persistence.VisibilityTaskInfo
			check(proto.Unmarshal(e.Payload.Blob.Data, &t))
			id := t.WorkflowId + "~" + t.RunId
			if e.Metadata.MessageId != int64(offset+i) || e.Payload.ShardId != 1 || t.TaskType != enums.TASK_TYPE_VISIBILITY_START_EXECUTION || expectedTasks[id] != t.TaskId || t.TaskId == 0 {
				panic(page.String())
			}
			delete(expectedTasks, id)
			order = append(order, id)
		}
		last := page.DlqTasks[len(page.DlqTasks)-1]
		if start == 0 {
			raw, err := proto.Marshal(last)
			check(err)
			check(os.WriteFile(path+".pb", raw, 0600))
			names, err := json.Marshal(order)
			check(err)
			check(os.WriteFile(path+".json", names, 0600))
		} else {
			raw, err := os.ReadFile(path + ".pb")
			check(err)
			var saved common.HistoryDLQTask
			check(proto.Unmarshal(raw, &saved))
			if !proto.Equal(last, &saved) {
				panic("remaining DLQ payload changed across replacement")
			}
		}
		if beforeDelete {
			if start == 0 {
				raw, err := proto.Marshal(page)
				check(err)
				check(os.WriteFile(path+".before", raw, 0600))
			} else {
				raw, err := os.ReadFile(path + ".before")
				check(err)
				var saved history.GetDLQTasksResponse
				check(proto.Unmarshal(raw, &saved))
				for i, e := range page.DlqTasks {
					if !proto.Equal(e, saved.DlqTasks[i]) {
						panic("DLQ changed before delete")
					}
				}
			}
		}
		fmt.Printf("before merge message IDs %d..1 documents %v\n", offset, order)
		if os.Getenv("ACTIVE_JOB") == "1" {
			activeMerge(ctx, key, last.Metadata, path, start)
		} else {
			merge(ctx, key, page.DlqTasks[0].Metadata)
		}
		after, err := client.GetDLQTasks(ctx, req)
		check(err)
		if beforeDelete && start == 0 {
			if len(after.DlqTasks) != 2 {
				panic(after.String())
			}
			for i, e := range after.DlqTasks {
				if !proto.Equal(e, page.DlqTasks[i]) {
					panic(after.String())
				}
			}
		} else if len(after.DlqTasks) != 1-start || (start == 0 && !proto.Equal(after.DlqTasks[0], last)) {
			panic(after.String())
		}
		fmt.Printf("after merge remaining=%d\n", len(after.DlqTasks))
		return
	}
	if len(page.DlqTasks) != 1 {
		panic(fmt.Sprintf("expected one visibility message, got %v", page))
	}
	entry := page.DlqTasks[0]
	var task persistence.VisibilityTaskInfo
	check(proto.Unmarshal(entry.Payload.Blob.Data, &task))
	if entry.Payload.ShardId != 1 || task.TaskType != enums.TASK_TYPE_VISIBILITY_START_EXECUTION || task.TaskId != expected || task.WorkflowId != "wf" || task.RunId != os.Args[2] {
		panic(task.String())
	}
	if os.Getenv("ADMIN_MERGE") == "1" {
		merge(ctx, key, entry.Metadata)
	} else {
		_, err = client.AddTasks(ctx, &history.AddTasksRequest{ShardId: 1, Tasks: []*history.AddTasksRequest_Task{{CategoryId: 4, Blob: entry.Payload.Blob}}})
		check(err)
		deleted, err := client.DeleteDLQTasks(ctx, &history.DeleteDLQTasksRequest{DlqKey: key, InclusiveMaxTaskMetadata: entry.Metadata})
		check(err)
		if deleted.MessagesDeleted != 1 {
			panic(deleted.String())
		}
	}
	page, err = client.GetDLQTasks(ctx, req)
	check(err)
	if len(page.DlqTasks) != 0 {
		panic(page.String())
	}
	fmt.Printf("re-enqueued visibility task %d for %s and removed DLQ message %d\n", task.TaskId, task.RunId, entry.Metadata.MessageId)
}

func merge(ctx context.Context, key *common.HistoryDLQKey, last *common.HistoryDLQTaskMetadata) {
	conn, err := grpc.NewClient("127.0.0.1:7233", grpc.WithTransportCredentials(insecure.NewCredentials()))
	check(err)
	defer conn.Close()
	client := admin.NewAdminServiceClient(conn)
	result, err := client.MergeDLQTasks(ctx, &admin.MergeDLQTasksRequest{DlqKey: key, InclusiveMaxTaskMetadata: last}, grpc.WaitForReady(true))
	check(err)
	if len(result.JobToken) == 0 {
		panic("empty merge token")
	}
	for {
		job, err := client.DescribeDLQJob(ctx, &admin.DescribeDLQJobRequest{JobToken: result.JobToken})
		fmt.Printf("Admin merge job %v err=%v\n", job, err)
		if err == nil {
			switch job.OperationState {
			case enums.DLQ_OPERATION_STATE_COMPLETED:
				if !proto.Equal(job.DlqKey, key) || job.OperationType != enums.DLQ_OPERATION_TYPE_MERGE || job.MessagesProcessed != 1 || job.LastProcessedMessageId != last.MessageId || job.MaxMessageId != last.MessageId {
					panic(job.String())
				}
				return
			case enums.DLQ_OPERATION_STATE_RUNNING:
			default:
				panic(job.String())
			}
		}
		check(ctx.Err())
		time.Sleep(time.Second)
	}
}

// Submit once. Both History owners must observe the same running job at the barrier.
func activeMerge(ctx context.Context, key *common.HistoryDLQKey, last *common.HistoryDLQTaskMetadata, path string, start int) {
	conn, err := grpc.NewClient("127.0.0.1:7233", grpc.WithTransportCredentials(insecure.NewCredentials()))
	check(err)
	defer conn.Close()
	client := admin.NewAdminServiceClient(conn)
	if start == 0 {
		result, err := client.MergeDLQTasks(ctx, &admin.MergeDLQTasksRequest{DlqKey: key, InclusiveMaxTaskMetadata: last, BatchSize: 1}, grpc.WaitForReady(true))
		check(err)
		if len(result.JobToken) == 0 {
			panic("empty active job token")
		}
		check(os.WriteFile(path+".job", result.JobToken, 0600))
	}
	token, err := os.ReadFile(path + ".job")
	check(err)
	released := false
	progress := int64(1)
	if os.Getenv("BEFORE_DELETE") == "1" {
		progress = 0
	}
	for {
		check(ctx.Err())
		job, err := client.DescribeDLQJob(ctx, &admin.DescribeDLQJobRequest{JobToken: token})
		fmt.Printf("active job %x owner=%d job=%v err=%v\n", token, start, job, err)
		if err == nil {
			if !proto.Equal(job.DlqKey, key) || job.OperationType != enums.DLQ_OPERATION_TYPE_MERGE || job.MaxMessageId != 1 {
				panic(job.String())
			}
			switch job.OperationState {
			case enums.DLQ_OPERATION_STATE_RUNNING:
				if _, err := os.Stat(path + ".waiting"); err == nil && !released && job.MessagesProcessed == progress && job.LastProcessedMessageId == 0 {
					if start == 0 {
						return
					}
					if index := os.Getenv("UPDATE_INDEX"); index != "" {
						updateBeforeRetry(ctx, frontend.NewWorkflowServiceClient(conn), path, index)
					}
					check(os.WriteFile(path+".release", nil, 0600))
					released = true
				}
			case enums.DLQ_OPERATION_STATE_COMPLETED:
				if !released || job.MessagesProcessed != 2 || job.LastProcessedMessageId != 1 {
					panic(job.String())
				}
				return
			default:
				panic(job.String())
			}
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// Change the exact first execution while replay is gated. Save the real-time hit before
// allowing the worker to retry the stale visibility start task.
func updateBeforeRetry(ctx context.Context, client frontend.WorkflowServiceClient, path, index string) {
	data, err := os.ReadFile(path + ".json")
	check(err)
	var order []string
	check(json.Unmarshal(data, &order))
	wid, run, ok := strings.Cut(order[0], "~")
	if !ok {
		panic(order[0])
	}
	live := os.Getenv("LIVE_UPSERT") == "1"
	if live {
		upsert(ctx, wid, run, false)
	} else {
		_, err = client.TerminateWorkflowExecution(ctx, &frontend.TerminateWorkflowExecutionRequest{
			Namespace: "local", WorkflowExecution: &api.WorkflowExecution{WorkflowId: wid, RunId: run},
			Reason: "newer visibility state before replay", Identity: "visibility-eval",
		})
		check(err)
	}
	clearing := false
	req, err := http.NewRequestWithContext(ctx, "GET", "http://127.0.0.1:19200/"+index+"/_doc/"+order[0], nil)
	check(err)
	for {
		res, err := http.DefaultClient.Do(req)
		check(err)
		raw, err := io.ReadAll(res.Body)
		res.Body.Close()
		check(err)
		if res.StatusCode != 200 {
			panic(string(raw))
		}
		var hit struct {
			Source struct {
				ExecutionStatus       string
				TemporalChangeVersion []string
				TemporalScheduledById string
			} `json:"_source"`
		}
		check(json.Unmarshal(raw, &hit))
		if live && len(hit.Source.TemporalChangeVersion) > 0 {
			if hit.Source.ExecutionStatus != "Running" {
				panic(string(raw))
			}
			if clearing {
				if hit.Source.TemporalScheduledById != "" {
					time.Sleep(100 * time.Millisecond)
					continue
				}
				check(os.WriteFile(path+".removed.json", raw, 0600))
			} else {
				check(os.WriteFile(path+".upsert.json", raw, 0600))
				if os.Getenv("REMOVE_FIELD") == "1" {
					if hit.Source.TemporalScheduledById != "previous-schedule" {
						panic(string(raw))
					}
					queryUpdate(ctx, client, index, order[0], true)
					upsert(ctx, wid, run, true)
					clearing = true
					continue
				}
			}
			queryUpdate(ctx, client, index, order[0], false)
			return
		}
		if !live && hit.Source.ExecutionStatus == "Terminated" {
			check(os.WriteFile(path+".closed.json", raw, 0600))
			fmt.Printf("before retry %s\n", raw)
			return
		}
		check(ctx.Err())
		time.Sleep(100 * time.Millisecond)
	}
}

func upsert(ctx context.Context, wid, run string, clear bool) {
	const ns = "07f740a0-f6bb-4157-a30f-22063109b9e6"
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	check(err)
	defer conn.Close()
	h := history.NewHistoryServiceClient(conn)
	execution := &api.WorkflowExecution{WorkflowId: wid, RunId: run}
	state, err := h.DescribeMutableState(ctx, &history.DescribeMutableStateRequest{NamespaceId: ns, Execution: execution, SkipForceReload: true})
	check(err)
	info := state.DatabaseMutableState.ExecutionInfo
	task, err := h.RecordWorkflowTaskStarted(ctx, &history.RecordWorkflowTaskStartedRequest{NamespaceId: ns, WorkflowExecution: execution, ScheduledEventId: info.WorkflowTaskScheduledEventId, Stamp: info.WorkflowTaskStamp, RequestId: fmt.Sprintf("visibility-upsert-%s-%t", run, clear), PollRequest: &frontend.PollWorkflowTaskQueueRequest{Namespace: "local", Identity: "visibility-eval", TaskQueue: &tq.TaskQueue{Name: "task-queue", Kind: enum.TASK_QUEUE_KIND_NORMAL}}})
	check(err)
	token, err := tasktoken.NewSerializer().Serialize(tasktoken.NewWorkflowTaskToken(ns, wid, run, task.ScheduledEventId, task.StartedEventId, task.StartedTime, task.Attempt, task.Clock, task.Version))
	check(err)
	value, err := sadefs.EncodeValue([]string{"handoff-2", "routing-7"}, enum.INDEXED_VALUE_TYPE_KEYWORD_LIST)
	check(err)
	fields := map[string]*api.Payload{sadefs.TemporalChangeVersion: value}
	removal := os.Getenv("REMOVE_FIELD") == "1"
	if clear {
		unset, err := payload.Encode(nil)
		check(err)
		fields = map[string]*api.Payload{sadefs.TemporalScheduledById: unset}
	} else if removal {
		fields[sadefs.TemporalScheduledById] = sadefs.MustEncodeValue("previous-schedule", enum.INDEXED_VALUE_TYPE_KEYWORD)
	}
	cmd := &command.Command{CommandType: enum.COMMAND_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES, Attributes: &command.Command_UpsertWorkflowSearchAttributesCommandAttributes{UpsertWorkflowSearchAttributesCommandAttributes: &command.UpsertWorkflowSearchAttributesCommandAttributes{SearchAttributes: &api.SearchAttributes{IndexedFields: fields}}}}
	_, err = h.RespondWorkflowTaskCompleted(ctx, &history.RespondWorkflowTaskCompletedRequest{NamespaceId: ns, CompleteRequest: &frontend.RespondWorkflowTaskCompletedRequest{Namespace: "local", Identity: "visibility-eval", TaskToken: token, ForceCreateNewWorkflowTask: removal && !clear, Commands: []*command.Command{cmd}}})
	check(err)
}

func queryUpdate(ctx context.Context, client frontend.WorkflowServiceClient, index, doc string, populated bool) {
	req, err := http.NewRequestWithContext(ctx, "POST", "http://127.0.0.1:19200/"+index+"/_refresh", nil)
	check(err)
	res, err := http.DefaultClient.Do(req)
	check(err)
	res.Body.Close()
	if res.StatusCode != 200 {
		panic(res.Status)
	}
	removal := strings.Contains(index, "_lost_live_remove_")
	if removal {
		refresh, err := http.NewRequestWithContext(ctx, "POST", "http://127.0.0.1:19202/"+index+"/_refresh", nil)
		check(err)
		reply, err := http.DefaultClient.Do(refresh)
		check(err)
		reply.Body.Close()
		if reply.StatusCode != 200 {
			panic(reply.Status)
		}
	}
	queryFrontend(ctx, client, "go", doc, removal, populated)
	if removal {
		conn, err := grpc.NewClient("127.0.0.1:17233", grpc.WithTransportCredentials(insecure.NewCredentials()))
		check(err)
		defer conn.Close()
		queryFrontend(ctx, frontend.NewWorkflowServiceClient(conn), "rust", doc, true, populated)
	}
}

func queryFrontend(ctx context.Context, client frontend.WorkflowServiceClient, language, doc string, removal, populated bool) {
	cases := map[string]int{"TemporalChangeVersion = 'handoff-2'": 1, "TemporalChangeVersion = 'routing-7'": 1, "TemporalChangeVersion = 'handoff-1'": 0}
	if removal {
		exists := 0
		if populated {
			exists = 1
		}
		cases["TemporalScheduledById = 'previous-schedule'"] = exists
		cases["TemporalChangeVersion = 'handoff-2' AND TemporalScheduledById IS NULL"] = 1 - exists
	}
	// Pace each public list/count pair within the shared namespace quota.
	for filter, count := range cases {
		if removal {
			time.Sleep(300 * time.Millisecond)
		}
		query := "ExecutionStatus = 'Running' AND " + filter
		page, err := client.ListWorkflowExecutions(ctx, &frontend.ListWorkflowExecutionsRequest{Namespace: "local", Query: query, PageSize: 10})
		check(err)
		if len(page.Executions) != count || len(page.NextPageToken) != 0 {
			panic(fmt.Sprintf("%s %s expected %d got %v", language, query, count, page))
		}
		if removal {
			total, err := client.CountWorkflowExecutions(ctx, &frontend.CountWorkflowExecutionsRequest{Namespace: "local", Query: query})
			check(err)
			if total.Count != int64(count) || len(total.Groups) != 0 {
				panic(fmt.Sprintf("%s count %s: %v", language, query, total))
			}
		}
		if count == 1 {
			row := page.Executions[0]
			id := row.Execution.WorkflowId + "~" + row.Execution.RunId
			if id != doc || row.Status != enum.WORKFLOW_EXECUTION_STATUS_RUNNING {
				panic(row.String())
			}
			fields := row.GetSearchAttributes().GetIndexedFields()
			var retained []string
			check(json.Unmarshal(fields[sadefs.TemporalChangeVersion].GetData(), &retained))
			if strings.Join(retained, ",") != "handoff-2,routing-7" {
				panic(row.String())
			}
			if removal {
				old, ok := fields[sadefs.TemporalScheduledById]
				if ok != populated || (ok && string(old.Data) != `"previous-schedule"`) {
					panic(row.String())
				}
			}
		}
		fmt.Printf("query frontend=%s populated=%t %s hits=%d target=%s\n", language, populated, query, count, doc)
	}
}

// Replace the custom search attributes of one index in a stored ClusterMetadata row.
func registerAttributes(row, index, list string) {
	raw, err := hex.DecodeString(row)
	check(err)
	var metadata persistence.ClusterMetadata
	check(proto.Unmarshal(raw, &metadata))
	custom := map[string]enum.IndexedValueType{}
	for _, field := range strings.Split(list, ",") {
		name, kind, _ := strings.Cut(field, "=")
		custom[name], err = enum.IndexedValueTypeFromString(kind)
		check(err)
	}
	if metadata.IndexSearchAttributes == nil {
		metadata.IndexSearchAttributes = map[string]*persistence.IndexSearchAttributes{}
	}
	metadata.IndexSearchAttributes[index] = &persistence.IndexSearchAttributes{CustomSearchAttributes: custom}
	raw, err = proto.Marshal(&metadata)
	check(err)
	fmt.Println(hex.EncodeToString(raw))
}

// Complete one workflow task that sets EvalRoute, and EvalCount unless it is zero.
func route(doc, value string, count int64) {
	const ns = "07f740a0-f6bb-4157-a30f-22063109b9e6"
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	check(err)
	defer conn.Close()
	h := history.NewHistoryServiceClient(conn)
	wid, run, ok := strings.Cut(doc, "~")
	if !ok {
		panic(doc)
	}
	execution := &api.WorkflowExecution{WorkflowId: wid, RunId: run}
	var state *history.DescribeMutableStateResponse
	for {
		state, err = h.DescribeMutableState(ctx, &history.DescribeMutableStateRequest{NamespaceId: ns, Execution: execution, SkipForceReload: true}, grpc.WaitForReady(true))
		if status.Code(err) != codes.Unavailable {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	check(err)
	info := state.DatabaseMutableState.ExecutionInfo
	task, err := h.RecordWorkflowTaskStarted(ctx, &history.RecordWorkflowTaskStartedRequest{NamespaceId: ns, WorkflowExecution: execution, ScheduledEventId: info.WorkflowTaskScheduledEventId, Stamp: info.WorkflowTaskStamp, RequestId: "visibility-route-" + value, PollRequest: &frontend.PollWorkflowTaskQueueRequest{Namespace: "local", Identity: "visibility-eval", TaskQueue: &tq.TaskQueue{Name: "task-queue", Kind: enum.TASK_QUEUE_KIND_NORMAL}}})
	check(err)
	token, err := tasktoken.NewSerializer().Serialize(tasktoken.NewWorkflowTaskToken(ns, wid, run, task.ScheduledEventId, task.StartedEventId, task.StartedTime, task.Attempt, task.Clock, task.Version))
	check(err)
	fields := map[string]*api.Payload{"EvalRoute": sadefs.MustEncodeValue(value, enum.INDEXED_VALUE_TYPE_KEYWORD)}
	if count != 0 {
		fields["EvalCount"] = sadefs.MustEncodeValue(count, enum.INDEXED_VALUE_TYPE_INT)
	}
	cmd := &command.Command{CommandType: enum.COMMAND_TYPE_UPSERT_WORKFLOW_SEARCH_ATTRIBUTES, Attributes: &command.Command_UpsertWorkflowSearchAttributesCommandAttributes{UpsertWorkflowSearchAttributesCommandAttributes: &command.UpsertWorkflowSearchAttributesCommandAttributes{SearchAttributes: &api.SearchAttributes{IndexedFields: fields}}}}
	_, err = h.RespondWorkflowTaskCompleted(ctx, &history.RespondWorkflowTaskCompletedRequest{NamespaceId: ns, CompleteRequest: &frontend.RespondWorkflowTaskCompletedRequest{Namespace: "local", Identity: "visibility-eval", TaskToken: token, ForceCreateNewWorkflowTask: true, Commands: []*command.Command{cmd}}})
	check(err)
}

// The Frontend on its default port, once it serves.
func serving(ctx context.Context) (frontend.WorkflowServiceClient, func() error) {
	conn, err := grpc.NewClient("127.0.0.1:7233", grpc.WithTransportCredentials(insecure.NewCredentials()))
	check(err)
	for {
		reply, err := health.NewHealthClient(conn).Check(ctx, &health.HealthCheckRequest{Service: "temporal.api.workflowservice.v1.WorkflowService"}, grpc.WaitForReady(true))
		check(err)
		if reply.Status == health.HealthCheckResponse_SERVING {
			return frontend.NewWorkflowServiceClient(conn), conn.Close
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// Print what the current read store answers, including errors, for a comparison by the caller.
func divergent(value string) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	client, done := serving(ctx)
	defer done()
	for _, query := range []string{"EvalRoute = '" + value + "'", "EvalCount = 8", "EvalCount = '8'", "EvalRoute IS NULL", ""} {
		time.Sleep(300 * time.Millisecond)
		page, err := client.ListWorkflowExecutions(ctx, &frontend.ListWorkflowExecutionsRequest{Namespace: "local", Query: query, PageSize: 10})
		fmt.Printf("list %q %d hit code=%s message=%q\n", query, len(page.GetExecutions()), status.Code(err), status.Convert(err).Message())
		var rows []string
		for _, row := range page.GetExecutions() {
			line := "  " + row.Execution.WorkflowId + "~" + row.Execution.RunId
			for _, name := range []string{"EvalCount", "EvalRoute"} {
				if field, ok := row.GetSearchAttributes().GetIndexedFields()[name]; ok {
					line += fmt.Sprintf(" %s=%s type=%s", name, field.Data, field.Metadata["type"])
				}
			}
			rows = append(rows, line)
		}
		sort.Strings(rows)
		fmt.Println(strings.Join(rows, "\n"))
		time.Sleep(300 * time.Millisecond)
		total, err := client.CountWorkflowExecutions(ctx, &frontend.CountWorkflowExecutionsRequest{Namespace: "local", Query: query})
		fmt.Printf("count %q %d code=%s message=%q\n", query, total.GetCount(), status.Code(err), status.Convert(err).Message())
	}
}

// One list whose shadow copy the fixture holds. The reply must not wait for it.
func shadow(limit time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, done := serving(ctx)
	defer done()
	call := context.Background()
	if limit > 0 {
		var stop context.CancelFunc
		call, stop = context.WithTimeout(call, limit)
		defer stop()
	}
	start := time.Now()
	_, err := client.ListWorkflowExecutions(call, &frontend.ListWorkflowExecutionsRequest{Namespace: "local", Query: "ExecutionStatus = 'Running'", PageSize: 10})
	check(err)
	if elapsed := time.Since(start); elapsed > 1500*time.Millisecond {
		panic(fmt.Sprintf("the main read waited %s", elapsed))
	}
}

const localID = "07f740a0-f6bb-4157-a30f-22063109b9e6"

func dial(port string) *grpc.ClientConn {
	conn, err := grpc.NewClient("127.0.0.1:"+port, grpc.WithTransportCredentials(insecure.NewCredentials()))
	check(err)
	return conn
}

func outcome(err error) string {
	return fmt.Sprintf("code=%s message=%q", status.Code(err), status.Convert(err).Message())
}

func storedMetadata(row string) *persistence.ClusterMetadata {
	raw, err := hex.DecodeString(row)
	check(err)
	metadata := &persistence.ClusterMetadata{}
	check(proto.Unmarshal(raw, metadata))
	return metadata
}

func attributeTypes(list string) map[string]enum.IndexedValueType {
	types := map[string]enum.IndexedValueType{}
	for _, field := range strings.Split(list, ",") {
		name, kind, _ := strings.Cut(field, "=")
		value, err := enum.IndexedValueTypeFromString(kind)
		check(err)
		types[name] = value
	}
	return types
}

// Names and types in a stable order, without the preallocated fields.
func describeTypes(types map[string]enum.IndexedValueType) string {
	var names []string
	for name, kind := range types {
		if !sadefs.IsPreallocatedCSAFieldName(name, kind) {
			names = append(names, name+"="+kind.String())
		}
	}
	sort.Strings(names)
	return strings.Join(names, ",")
}

// Change some registered types of one index and leave the others alone.
func retypeAttribute(row, index, list string) {
	metadata := storedMetadata(row)
	for name, kind := range attributeTypes(list) {
		metadata.IndexSearchAttributes[index].CustomSearchAttributes[name] = kind
	}
	raw, err := proto.Marshal(metadata)
	check(err)
	fmt.Println(hex.EncodeToString(raw))
}

func registered(row string, indexes []string) {
	metadata := storedMetadata(row)
	for i, index := range indexes {
		fmt.Printf("store %d: %s\n", i, describeTypes(metadata.IndexSearchAttributes[index].GetCustomSearchAttributes()))
	}
}

// One call of the public OperatorService. Errors are output for a comparison by the caller.
func operate(action, ns string, args []string) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	_, done := serving(ctx)
	defer done()
	conn := dial("7233")
	defer conn.Close()
	client := operator.NewOperatorServiceClient(conn)
	switch action {
	case "add":
		_, err := client.AddSearchAttributes(ctx, &operator.AddSearchAttributesRequest{Namespace: ns, SearchAttributes: attributeTypes(args[0])})
		fmt.Println("add", ns, args[0], outcome(err))
	case "remove":
		_, err := client.RemoveSearchAttributes(ctx, &operator.RemoveSearchAttributesRequest{Namespace: ns, SearchAttributes: strings.Split(args[0], ",")})
		fmt.Println("remove", ns, args[0], outcome(err))
	case "list":
		reply, err := client.ListSearchAttributes(ctx, &operator.ListSearchAttributesRequest{Namespace: ns})
		fmt.Println("list", ns, outcome(err), describeTypes(reply.GetCustomAttributes()), "system", describeTypes(reply.GetSystemAttributes()))
	default:
		panic(action)
	}
}

// Backfill through the same task generation that `tdbg workflow refresh-tasks` uses.
func refresh(docs []string) {
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	conn := dial("7234")
	defer conn.Close()
	client := history.NewHistoryServiceClient(conn)
	for _, doc := range docs {
		wid, run, _ := strings.Cut(doc, "~")
		_, err := client.RefreshWorkflowTasks(ctx, &history.RefreshWorkflowTasksRequest{
			NamespaceId: localID,
			Request:     &admin.RefreshWorkflowTasksRequest{NamespaceId: localID, Execution: &api.WorkflowExecution{WorkflowId: wid, RunId: run}},
		}, grpc.WaitForReady(true))
		check(err)
	}
}

// List the messages in the visibility DLQ, and optionally enqueue and delete them.
func visibilityDLQ(redrive bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	conn := dial("7234")
	defer conn.Close()
	client := history.NewHistoryServiceClient(conn)
	key := &common.HistoryDLQKey{TaskCategory: 4, SourceCluster: "active", TargetCluster: "active"}
	page, err := client.GetDLQTasks(ctx, &history.GetDLQTasksRequest{DlqKey: key, PageSize: 10}, grpc.WaitForReady(true))
	check(err)
	if len(page.DlqTasks) == 0 {
		panic("the visibility DLQ is empty")
	}
	for _, entry := range page.DlqTasks {
		var task persistence.VisibilityTaskInfo
		check(proto.Unmarshal(entry.Payload.Blob.Data, &task))
		fmt.Printf("dlq shard=%d %s %s\n", entry.Payload.ShardId, task.TaskType, task.WorkflowId)
		if redrive {
			_, err = client.AddTasks(ctx, &history.AddTasksRequest{ShardId: entry.Payload.ShardId, Tasks: []*history.AddTasksRequest_Task{{CategoryId: 4, Blob: entry.Payload.Blob}}})
			check(err)
		}
	}
	if redrive {
		last := page.DlqTasks[len(page.DlqTasks)-1].Metadata
		deleted, err := client.DeleteDLQTasks(ctx, &history.DeleteDLQTasksRequest{DlqKey: key, InclusiveMaxTaskMetadata: last})
		check(err)
		if deleted.MessagesDeleted != int64(len(page.DlqTasks)) {
			panic(deleted.String())
		}
	}
}

// The only poller of this queue. It has one poll at a time.
func publicPoll(ctx context.Context, client frontend.WorkflowServiceClient) *frontend.PollWorkflowTaskQueueResponse {
	for {
		check(ctx.Err())
		call, cancel := context.WithTimeout(ctx, 20*time.Second)
		task, err := client.PollWorkflowTaskQueue(call, &frontend.PollWorkflowTaskQueueRequest{
			Namespace: "local", Identity: "visibility-public", TaskQueue: &tq.TaskQueue{Name: "task-queue", Kind: enum.TASK_QUEUE_KIND_NORMAL},
		})
		cancel()
		if code := status.Code(err); code == codes.Unavailable || code == codes.DeadlineExceeded {
			fmt.Fprintln(os.Stderr, "poll again:", err)
			time.Sleep(200 * time.Millisecond)
			continue
		}
		check(err)
		if len(task.TaskToken) != 0 {
			return task
		}
	}
}

func publicComplete(ctx context.Context, client frontend.WorkflowServiceClient, token []byte) error {
	for {
		_, err := client.RespondWorkflowTaskCompleted(ctx, &frontend.RespondWorkflowTaskCompletedRequest{
			Namespace: "local", Identity: "visibility-public", TaskToken: token,
			Commands: []*command.Command{{CommandType: enum.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, Attributes: &command.Command_CompleteWorkflowExecutionCommandAttributes{CompleteWorkflowExecutionCommandAttributes: &command.CompleteWorkflowExecutionCommandAttributes{}}}},
		})
		// The Frontend may hear of a new History host after Matching does.
		if status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "Not enough hosts") || ctx.Err() != nil {
			return err
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// Poll every first workflow task. Complete all but that of `wf`, whose token is kept in a file.
func publicStart(path string) {
	ctx, cancel := context.WithTimeout(context.Background(), 75*time.Second)
	defer cancel()
	client, done := serving(ctx)
	defer done()
	var lines []string
	for seen := map[string]bool{}; len(seen) < 3; {
		task := publicPoll(ctx, client)
		id := task.WorkflowExecution.WorkflowId
		if seen[id] || task.Attempt != 1 {
			panic(fmt.Sprintf("unexpected delivery of %s attempt %d", id, task.Attempt))
		}
		seen[id] = true
		lines = append(lines, fmt.Sprintf("%s attempt=%d started=%d events=%d", id, task.Attempt, task.StartedEventId, len(task.History.GetEvents())))
		if id == "wf" {
			check(os.WriteFile(path, task.TaskToken, 0600))
			continue
		}
		lines = append(lines, id+" completed "+outcome(publicComplete(ctx, client, task.TaskToken)))
		lines = append(lines, id+" repeated "+outcome(publicComplete(ctx, client, task.TaskToken)))
	}
	sort.Strings(lines)
	fmt.Println(strings.Join(lines, "\n"))
}

// The kept token expires while the owner is replaced. The next owner delivers the task again.
func publicRedelivery(path string) {
	ctx, cancel := context.WithTimeout(context.Background(), 75*time.Second)
	defer cancel()
	client, done := serving(ctx)
	defer done()
	expired, err := os.ReadFile(path)
	check(err)
	task := publicPoll(ctx, client)
	fmt.Printf("%s redelivered attempt=%d\n", task.WorkflowExecution.WorkflowId, task.Attempt)
	fmt.Println("expired token", outcome(publicComplete(ctx, client, expired)))
	fmt.Println("current token", outcome(publicComplete(ctx, client, task.TaskToken)))
	fmt.Println("repeated token", outcome(publicComplete(ctx, client, task.TaskToken)))
	events, err := client.GetWorkflowExecutionHistory(ctx, &frontend.GetWorkflowExecutionHistoryRequest{Namespace: "local", Execution: task.WorkflowExecution})
	check(err)
	for _, event := range events.History.Events {
		fmt.Println(event.EventId, event.EventType)
	}
}

// Start a workflow with both custom attributes and print its document ID.
func startWorkflow(id, value, count string) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	client, done := serving(ctx)
	defer done()
	number, err := strconv.ParseInt(count, 10, 64)
	check(err)
	request := &frontend.StartWorkflowExecutionRequest{
		Namespace: "local", WorkflowId: id, WorkflowType: &api.WorkflowType{Name: "visibility-eval"},
		TaskQueue: &tq.TaskQueue{Name: "task-queue", Kind: enum.TASK_QUEUE_KIND_NORMAL},
		Identity:  "visibility-eval", RequestId: "visibility-start-" + id + "-" + value,
		SearchAttributes: &api.SearchAttributes{IndexedFields: map[string]*api.Payload{
			"EvalRoute": sadefs.MustEncodeValue(value, enum.INDEXED_VALUE_TYPE_KEYWORD),
			"EvalCount": sadefs.MustEncodeValue(number, enum.INDEXED_VALUE_TYPE_INT),
		}},
	}
	reply, err := client.StartWorkflowExecution(ctx, request)
	// The Frontend hears of a new History host a moment after it serves. The request ID stays the same.
	for status.Code(err) == codes.Unavailable && ctx.Err() == nil {
		time.Sleep(200 * time.Millisecond)
		reply, err = client.StartWorkflowExecution(ctx, request)
	}
	check(err)
	fmt.Println(id + "~" + reply.RunId)
}

// Start the workflows prefix-from to prefix-(to-1).
func startMany(prefix, from, to string) {
	first, err := strconv.Atoi(from)
	check(err)
	last, err := strconv.Atoi(to)
	check(err)
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Second)
	defer cancel()
	client, done := serving(ctx)
	defer done()
	numbers, failures := make(chan int), make(chan error, 32)
	for range cap(failures) {
		go func() {
			var failure error
			for n := range numbers {
				id := fmt.Sprintf("%s-%d", prefix, n)
				for failure == nil {
					_, err := client.StartWorkflowExecution(ctx, &frontend.StartWorkflowExecutionRequest{
						Namespace: "local", WorkflowId: id, WorkflowType: &api.WorkflowType{Name: "visibility-eval"},
						TaskQueue: &tq.TaskQueue{Name: "task-queue", Kind: enum.TASK_QUEUE_KIND_NORMAL},
						Identity:  "visibility-eval", RequestId: "visibility-start-" + id,
					})
					if code := status.Code(err); code != codes.Unavailable && code != codes.ResourceExhausted {
						failure = err
						break
					}
					time.Sleep(200 * time.Millisecond)
				}
			}
			failures <- failure
		}()
	}
	for n := first; n < last; n++ {
		numbers <- n
	}
	close(numbers)
	for range cap(failures) {
		check(<-failures)
	}
}

// Terminate or delete one workflow through the public API, delete it with all its records through the
// AdminService, or try to refresh its tasks.
func changeWorkflow(action, doc string) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	client, done := serving(ctx)
	defer done()
	wid, run, _ := strings.Cut(doc, "~")
	execution := &api.WorkflowExecution{WorkflowId: wid, RunId: run}
	conn := dial("7233")
	defer conn.Close()
	operators := admin.NewAdminServiceClient(conn)
	switch action {
	case "finish":
		_, err := client.TerminateWorkflowExecution(ctx, &frontend.TerminateWorkflowExecutionRequest{Namespace: "local", WorkflowExecution: execution, Reason: "closed by the fixture", Identity: "visibility-eval"})
		check(err)
	case "delete":
		_, err := client.DeleteWorkflowExecution(ctx, &frontend.DeleteWorkflowExecutionRequest{Namespace: "local", WorkflowExecution: execution})
		check(err)
	case "purge":
		reply, err := operators.DeleteWorkflowExecution(ctx, &admin.DeleteWorkflowExecutionRequest{Namespace: "local", Execution: execution})
		check(err)
		fmt.Printf("purge %s warnings=%d\n", wid, len(reply.Warnings))
	case "refreshed":
		_, err := operators.RefreshWorkflowTasks(ctx, &admin.RefreshWorkflowTasksRequest{NamespaceId: localID, Execution: execution})
		fmt.Printf("refresh %s code=%s\n", wid, status.Code(err))
	}
}

// What the current read store answers for some workflow IDs.
func listed(ids []string) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	client, done := serving(ctx)
	defer done()
	query := "WorkflowId IN ('" + strings.Join(ids, "', '") + "')"
	page, err := client.ListWorkflowExecutions(ctx, &frontend.ListWorkflowExecutionsRequest{Namespace: "local", Query: query, PageSize: 50})
	check(err)
	var rows []string
	for _, row := range page.Executions {
		fields := row.GetSearchAttributes().GetIndexedFields()
		rows = append(rows, fmt.Sprintf("%s %s closed=%t events=%d route=%s count=%s", row.Execution.WorkflowId, row.Status, row.CloseTime != nil, row.HistoryLength, fields["EvalRoute"].GetData(), fields["EvalCount"].GetData()))
	}
	sort.Strings(rows)
	for _, state := range []string{"Running", "Terminated"} {
		time.Sleep(300 * time.Millisecond)
		total, err := client.CountWorkflowExecutions(ctx, &frontend.CountWorkflowExecutionsRequest{Namespace: "local", Query: query + " AND ExecutionStatus = '" + state + "'"})
		check(err)
		rows = append(rows, fmt.Sprintf("%s=%d", state, total.Count))
	}
	fmt.Println(strings.Join(rows, "\n"))
}
