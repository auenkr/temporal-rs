// Overlaid into the eval command, next to dlq_test.go.
package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	commonspb "go.temporal.io/server/api/common/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/service/history/tasks"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Timer rows contain generated workflow IDs. Match the entire field before
// serialization so a prefix cannot rename another workflow or alter other fields.
func dlqWrittenTimer(info *persistencespb.TimerTaskInfo, first, second string) (string, error) {
	switch info.WorkflowId {
	case first:
		info.WorkflowId = "FIRST"
	case second:
		info.WorkflowId = "SECOND"
	default:
		return "", fmt.Errorf("unexpected persisted timer workflow %q", info.WorkflowId)
	}
	info.TaskId = 0
	return "written: " + dlqText(info), nil
}

func testDLQTimerIdentity(t *testing.T) {
	const short, long = "source-target-1", "source-target-11"
	// Reproduce the old answer 46 discrepancy without relying on random shard keys.
	if got := strings.NewReplacer(short, "FIRST", long, "SECOND").Replace(long); got != "FIRST1" {
		t.Fatalf("expected the prefix collision, got %q", got)
	}
	for _, ids := range [][2]string{{short, long}, {long, short}} {
		render := func(id string, event int64) string {
			t.Helper()
			row := &persistencespb.TimerTaskInfo{WorkflowId: id, EventId: event, TaskId: 123, RunId: long, NamespaceId: short}
			got, err := dlqWrittenTimer(row, ids[0], ids[1])
			if err != nil {
				t.Fatal(err)
			}
			return got
		}
		for i, role := range []string{"FIRST", "SECOND"} {
			want := &persistencespb.TimerTaskInfo{WorkflowId: role, EventId: 2, RunId: long, NamespaceId: short}
			if got := render(ids[i], 2); got != "written: "+dlqText(want) {
				t.Fatalf("wrong timer for %q: %s", ids[i], got)
			}
		}
		if render(ids[0], 2) == render(ids[1], 2) || render(ids[0], 2) == render(ids[0], 3) {
			t.Fatal("workflow or event mismatch was hidden")
		}
		for _, unknown := range []string{"", long + "1", "FIRST"} {
			if _, err := dlqWrittenTimer(&persistencespb.TimerTaskInfo{WorkflowId: unknown}, ids[0], ids[1]); err == nil {
				t.Fatalf("accepted unknown workflow %q", unknown)
			}
		}
	}
}

// The DLQ calls of History in Go and in Rust, against queues that only this test uses. The timers in
// them belong to workflows that do not exist, and are not due before the test is over.
func TestDLQHistory(t *testing.T) {
	t.Run("timer-identity", testDLQTimerIdentity)
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Minute)
	defer cancel()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	serverEnv, err := serverEnvironment()
	must(err)
	impl := map[string]string{}
	for _, service := range cluster.Services {
		impl[service] = cluster.Go
	}
	c, err := cluster.Start(ctx, cluster.Config{
		Binaries: map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")},
		Impl:     impl, Env: serverEnv, LogDir: t.TempDir(),
	})
	must(err)
	defer c.Kill()
	env, err := scenarios.Setup(ctx, c)
	must(err)
	defer env.Close()
	ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
	must(err)
	namespaceID := ns.NamespaceInfo.Id
	manager := dlqManager(t)
	serializer := serialization.NewSerializer()

	const shards = 4
	const timer = int32(tasks.CategoryIDTimer)
	due := time.Now().Add(24 * time.Hour).UTC().Truncate(time.Second)
	runID, unknownNamespace := uuid.NewString(), uuid.NewString()
	newTimer := func(namespace, workflow string, event int) *tasks.UserTimerTask {
		return &tasks.UserTimerTask{
			WorkflowKey:         definition.NewWorkflowKey(namespace, workflow, runID),
			VisibilityTimestamp: due, TaskID: int64(100 + event), EventID: int64(event),
		}
	}
	key := func(queueType int, source string) persistence.QueueKey {
		return persistence.QueueKey{
			QueueType: persistence.QueueV2Type(queueType), Category: tasks.CategoryTimer, SourceCluster: source, TargetCluster: "active",
		}
	}
	const dlqType = int(persistence.QueueTypeHistoryDLQ)
	create := func(key persistence.QueueKey) {
		t.Helper()
		_, err := manager.CreateQueue(ctx, &persistence.CreateQueueRequest{QueueKey: key})
		must(err)
	}
	enqueue := func(key persistence.QueueKey, from, to int) {
		t.Helper()
		for i := from; i < to; i++ {
			added, err := manager.EnqueueTask(ctx, &persistence.EnqueueTaskRequest{
				QueueType: key.QueueType, SourceCluster: key.SourceCluster, TargetCluster: key.TargetCluster, SourceShardID: 1 + i%shards,
				Task: newTimer(namespaceID, "dlq-history", i),
			})
			must(err)
			// Also after everything was deleted.
			if added.Metadata.ID != int64(i) {
				t.Fatalf("message %d has ID %d", i, added.Metadata.ID)
			}
		}
	}

	// Go continues with the queue and the token that Rust leaves, and the other way round.
	handoff := "m7-dlq-" + uuid.NewString()[:8]
	create(key(dlqType, handoff))
	enqueue(key(dlqType, handoff), 0, 6)
	var handoffToken []byte
	continueHandoff := func(h historyservice.HistoryServiceClient, side string, deleteTo int64, wantIDs []int64) {
		t.Helper()
		dlqKey := &commonspb.HistoryDLQKey{TaskCategory: timer, SourceCluster: handoff, TargetCluster: "active"}
		page, err := h.GetDLQTasks(ctx, &historyservice.GetDLQTasksRequest{DlqKey: dlqKey, PageSize: 2, NextPageToken: handoffToken})
		must(err)
		var ids []int64
		for _, task := range page.DlqTasks {
			ids = append(ids, task.Metadata.MessageId)
		}
		if !slices.Equal(ids, wantIDs) {
			t.Errorf("%s continues with messages %v, not %v", side, ids, wantIDs)
		}
		handoffToken = page.NextPageToken
		deleted, err := h.DeleteDLQTasks(ctx, &historyservice.DeleteDLQTasksRequest{
			DlqKey: dlqKey, InclusiveMaxTaskMetadata: &commonspb.HistoryDLQTaskMetadata{MessageId: deleteTo},
		})
		must(err)
		if deleted.MessagesDeleted != 2 {
			t.Errorf("%s deleted %d messages up to %d, not 2", side, deleted.MessagesDeleted, deleteTo)
		}
	}

	script := func(h historyservice.HistoryServiceClient, side string, listType int) []string {
		ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		defer cancel()
		source := "m7-dlq-" + uuid.NewString()[:8]
		target := func(shard int32, skip string) string {
			for i := 0; ; i++ {
				id := source + "-target-" + strconv.Itoa(i)
				if id != skip && common.WorkflowIDToHistoryShard(namespaceID, id, shards) == shard {
					return id
				}
			}
		}
		first := target(1, "")
		second := target(1, first)
		elsewhere := target(2, "")
		archival := key(dlqType, source)
		archival.Category = tasks.CategoryArchival
		names := strings.NewReplacer(
			key(dlqType, source).GetQueueName(), "QUEUE", key(dlqType, source+"-missing").GetQueueName(), "MISSING",
			archival.GetQueueName(), "ARCHIVAL", source, "SOURCE",
		)
		var out []string
		// A cut keeps the message of an error only up to and including that text, because the rest comes
		// from the protobuf library.
		record := func(name string, want codes.Code, response proto.Message, err error, cut ...string) {
			t.Helper()
			text := ""
			if err == nil {
				text = dlqText(response)
			} else {
				s := status.Convert(err)
				text = s.Message()
				for _, at := range cut {
					if i := strings.Index(text, at); at != "" && i >= 0 {
						text = text[:i+len(at)]
					}
				}
				for _, detail := range s.Proto().GetDetails() {
					text += " " + detail.TypeUrl
				}
			}
			if code := status.Code(err); code != want {
				t.Errorf("%s %s: %s %s, want %s", side, name, code, text, want)
			}
			out = append(out, names.Replace(fmt.Sprintf("%s: %s %s", name, status.Code(err), text)))
		}
		dlqKey := func(category int32, source string) *commonspb.HistoryDLQKey {
			return &commonspb.HistoryDLQKey{TaskCategory: category, SourceCluster: source, TargetCluster: "active"}
		}
		get := func(name string, want codes.Code, key *commonspb.HistoryDLQKey, size int32, token []byte, cut ...string) []byte {
			t.Helper()
			page, err := h.GetDLQTasks(ctx, &historyservice.GetDLQTasksRequest{DlqKey: key, PageSize: size, NextPageToken: token})
			record("get "+name, want, page, err, cut...)
			return page.GetNextPageToken()
		}
		remove := func(name string, want codes.Code, key *commonspb.HistoryDLQKey, to int64) {
			t.Helper()
			response, err := h.DeleteDLQTasks(ctx, &historyservice.DeleteDLQTasksRequest{
				DlqKey: key, InclusiveMaxTaskMetadata: &commonspb.HistoryDLQTaskMetadata{MessageId: to},
			})
			record("delete "+name, want, response, err)
		}

		// A queue that is read, emptied and filled again.
		own := dlqKey(timer, source)
		create(key(dlqType, source))
		get("a queue that never had a message", codes.OK, own, 2, nil)
		enqueue(key(dlqType, source), 0, 5)
		get("unknown category", codes.InvalidArgument, dlqKey(99, source), 0, nil)
		// The category is known although the cluster has no archival.
		get("archival", codes.Unavailable, dlqKey(int32(tasks.CategoryIDArchival), source), 1, nil)
		get("no page size", codes.InvalidArgument, own, 0, nil)
		get("negative page size", codes.InvalidArgument, own, -1, nil)
		get("missing queue", codes.Unavailable, dlqKey(timer, source+"-missing"), 1, nil)
		get("bad token", codes.Unavailable, own, 1, []byte{0, 0xff}, "invalid next-page token for reading queue messages")
		token := get("page 1", codes.OK, own, 2, nil)
		token = get("page 2", codes.OK, own, 2, token)
		token = get("page 3", codes.OK, own, 2, token)
		get("page 4", codes.OK, own, 2, token)
		get("all", codes.OK, own, 100, nil)

		remove("unknown category", codes.InvalidArgument, dlqKey(99, source), 1)
		response, err := h.DeleteDLQTasks(ctx, &historyservice.DeleteDLQTasksRequest{DlqKey: own})
		record("delete without a message", codes.InvalidArgument, response, err)
		remove("missing queue", codes.NotFound, dlqKey(timer, source+"-missing"), 1)
		remove("negative", codes.Unknown, own, -1)
		remove("some", codes.OK, own, 2)
		remove("the same again", codes.OK, own, 2)
		get("the rest", codes.OK, own, 100, nil)
		remove("more than there is", codes.OK, own, 100)
		get("an empty queue", codes.OK, own, 100, nil)
		remove("from an empty queue", codes.OK, own, 100)
		enqueue(key(dlqType, source), 5, 7)
		get("a queue filled again", codes.OK, own, 100, nil)
		remove("after filling again", codes.OK, own, 5)
		get("the last one", codes.OK, own, 100, nil)

		// Queues of a type that nothing else uses.
		for i, count := range []int{3, 0, 1} {
			create(key(listType, fmt.Sprintf("list-%d", i)))
			enqueue(key(listType, fmt.Sprintf("list-%d", i)), 0, count)
		}
		_, err = manager.DeleteTasks(ctx, &persistence.DeleteTasksRequest{
			QueueKey: key(listType, "list-0"), InclusiveMaxMessageMetadata: persistence.MessageMetadata{ID: 0},
		})
		must(err)
		list := func(name string, want codes.Code, queueType int, size int32, token []byte) *historyservice.ListQueuesResponse {
			t.Helper()
			response, err := h.ListQueues(ctx, &historyservice.ListQueuesRequest{QueueType: int32(queueType), PageSize: size, NextPageToken: token})
			record("list "+name, want, response, err)
			return response
		}
		list("no page size", codes.InvalidArgument, listType, 0, nil)
		list("negative page size", codes.InvalidArgument, listType, -1, nil)
		list("bad token", codes.InvalidArgument, listType, 1, []byte{0, 0xff})
		list("negative offset", codes.InvalidArgument, listType, 1, persistence.GetNextPageTokenForListQueues(-1))
		list("unknown type", codes.OK, listType+100, 1, nil)
		token = list("page 1", codes.OK, listType, 2, nil).GetNextPageToken()
		token = list("page 2", codes.OK, listType, 2, token).GetNextPageToken()
		list("page 3", codes.OK, listType, 2, token)
		found := false
		for token := []byte(nil); ; {
			page, err := h.ListQueues(ctx, &historyservice.ListQueuesRequest{QueueType: int32(dlqType), PageSize: 1, NextPageToken: token})
			must(err)
			for _, queue := range page.Queues {
				if queue.QueueName == key(dlqType, source).GetQueueName() {
					found = true
					record("list the DLQ", codes.OK, queue, nil)
				}
			}
			if token = page.NextPageToken; len(token) == 0 {
				break
			}
		}
		if !found {
			t.Errorf("%s does not list the DLQ", side)
		}

		// Tasks for a shard.
		task := func(task tasks.Task) *historyservice.AddTasksRequest_Task {
			t.Helper()
			blob, err := serializer.SerializeTask(task)
			must(err)
			return &historyservice.AddTasksRequest_Task{CategoryId: int32(task.GetCategory().ID()), Blob: blob}
		}
		add := func(name string, want codes.Code, shard int32, cut string, added ...*historyservice.AddTasksRequest_Task) {
			t.Helper()
			response, err := h.AddTasks(ctx, &historyservice.AddTasksRequest{ShardId: shard, Tasks: added})
			record("add "+name, want, response, err, cut)
		}
		good := task(newTimer(namespaceID, first, 1))
		add("nothing", codes.InvalidArgument, 1, "")
		add("too many", codes.InvalidArgument, 1, "", slices.Repeat([]*historyservice.AddTasksRequest_Task{good}, 1001)...)
		add("unknown category", codes.InvalidArgument, 1, "", good, &historyservice.AddTasksRequest_Task{CategoryId: 99})
		add("no blob", codes.InvalidArgument, 1, "", good, &historyservice.AddTasksRequest_Task{CategoryId: timer})
		add("another shard's", codes.InvalidArgument, 1, "", good, task(newTimer(namespaceID, elsewhere, 1)))
		add("garbage", codes.DataLoss, 1, "error deserializing using Proto3 encoding", good, &historyservice.AddTasksRequest_Task{
			CategoryId: timer, Blob: &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: []byte{0xff}},
		})
		add("unknown encoding", codes.Unknown, 1, "", good, &historyservice.AddTasksRequest_Task{
			CategoryId: timer, Blob: &commonpb.DataBlob{Data: good.Blob.Data},
		})
		add("shard out of range", codes.InvalidArgument, shards+1, "", good)
		stray := newTimer(unknownNamespace, first, 1)
		add("unknown namespace", codes.NotFound, common.WorkflowIDToHistoryShard(unknownNamespace, first, shards), "", task(stray))
		if timers := dlqTimers(ctx, t, source); len(timers) != 0 {
			t.Errorf("%s added %d tasks of refused requests", side, len(timers))
		}
		add("two workflows'", codes.OK, 1, "", good, task(newTimer(namespaceID, second, 2)), task(newTimer(namespaceID, first, 3)))
		t.Logf("%s timer targets first=%q second=%q", side, first, second)
		var written []string
		for _, row := range dlqTimers(ctx, t, source) {
			data, err := hex.DecodeString(row)
			must(err)
			info := &persistencespb.TimerTaskInfo{}
			must(proto.Unmarshal(data, info))
			// The shard gives every task a new ID.
			if info.TaskId < 1<<20 {
				t.Errorf("%s kept the task ID %d", side, info.TaskId)
			}
			line, err := dlqWrittenTimer(info, first, second)
			must(err)
			written = append(written, line)
		}
		if len(written) != 3 {
			t.Errorf("%s wrote %d tasks, not 3", side, len(written))
		}
		slices.Sort(written)
		return append(out, written...)
	}

	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	must(err)
	defer conn.Close()
	h := historyservice.NewHistoryServiceClient(conn)
	goLines := script(h, cluster.Go, 7001)
	continueHandoff(h, cluster.Go, 1, []int64{0, 1})
	must(c.SwapHistory(ctx, cluster.Rust))
	rustLines := script(h, cluster.Rust, 7002)
	continueHandoff(h, cluster.Rust, 3, []int64{2, 3})
	must(c.SwapHistory(ctx, cluster.Go))
	continueHandoff(h, cluster.Go, 5, []int64{4, 5})

	for i := range max(len(goLines), len(rustLines)) {
		var g, r string
		if i < len(goLines) {
			g = goLines[i]
		}
		if i < len(rustLines) {
			r = rustLines[i]
		}
		if g != r {
			t.Errorf("answer %d differs\nGo:   %s\nRust: %s", i, g, r)
		} else {
			t.Logf("the same: %.600s", g)
		}
	}
}
