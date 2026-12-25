// Overlaid into the eval command, next to dlq_test.go.
package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	commonspb "go.temporal.io/server/api/common/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/primitives"
	"go.temporal.io/server/service/history/tasks"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// The DLQ jobs of AdminService on a Frontend in Go and in Rust. The system Worker of Go runs them. The
// queues have a target cluster that only this test uses. Their source is this cluster, because that is
// where a merge sends the tasks. The timers belong to workflows that do not exist, and are not due
// before the test is over.
func TestDLQJobs(t *testing.T) {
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
	if history := os.Getenv("DLQ_HISTORY"); history != "" {
		impl["history"] = history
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
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	must(err)
	defer conn.Close()
	admin := adminservice.NewAdminServiceClient(conn)
	system := workflowservice.NewWorkflowServiceClient(conn)

	const source = "active"
	const timer = int32(tasks.CategoryIDTimer)
	due := time.Now().Add(24 * time.Hour).UTC().Truncate(time.Second)
	seed := func(target string, count int) *commonspb.HistoryDLQKey {
		t.Helper()
		_, err := manager.CreateQueue(ctx, &persistence.CreateQueueRequest{QueueKey: persistence.QueueKey{
			QueueType: persistence.QueueTypeHistoryDLQ, Category: tasks.CategoryTimer, SourceCluster: source, TargetCluster: target,
		}})
		must(err)
		for i := range count {
			// History refuses tasks of a workflow that is on another shard.
			workflow := fmt.Sprintf("%s-%d", target, i)
			_, err := manager.EnqueueTask(ctx, &persistence.EnqueueTaskRequest{
				QueueType: persistence.QueueTypeHistoryDLQ, SourceCluster: source, TargetCluster: target,
				SourceShardID: int(common.WorkflowIDToHistoryShard(namespaceID, workflow, 4)),
				Task: &tasks.UserTimerTask{
					WorkflowKey:         definition.NewWorkflowKey(namespaceID, workflow, uuid.NewString()),
					VisibilityTimestamp: due, TaskID: int64(100 + i), EventID: int64(i),
				},
			})
			must(err)
		}
		return &commonspb.HistoryDLQKey{TaskCategory: timer, SourceCluster: source, TargetCluster: target}
	}
	last := func(id int64) *commonspb.HistoryDLQTaskMetadata {
		return &commonspb.HistoryDLQTaskMetadata{MessageId: id}
	}
	// await describes a job until it is as wanted. The worker needs time to come back after a swap.
	await := func(token []byte, done func(*adminservice.DescribeDLQJobResponse) bool) *adminservice.DescribeDLQJobResponse {
		t.Helper()
		deadline := time.Now().Add(90 * time.Second)
		for {
			callCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
			job, err := admin.DescribeDLQJob(callCtx, &adminservice.DescribeDLQJobRequest{JobToken: token})
			cancel()
			if err == nil && done(job) {
				return job
			}
			if time.Now().After(deadline) {
				t.Fatalf("the job is not as expected: %v, %v", job, err)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	closed := func(job *adminservice.DescribeDLQJobResponse) bool {
		return job.OperationState != enumsspb.DLQ_OPERATION_STATE_RUNNING
	}

	// Jobs that one Frontend started, with what it said about them.
	type finished struct {
		name  string
		token []byte
		job   *adminservice.DescribeDLQJobResponse
	}
	script := func(side string) ([]string, []finished) {
		var out []string
		var jobs []finished
		prefix := "m7-jobs-" + uuid.NewString()[:8]
		names := []string{}
		record := func(name, text string) {
			out = append(out, strings.NewReplacer(append(names, prefix, "PREFIX")...).Replace(name+": "+text))
		}
		// The rest of the message for a bad token comes from the protobuf library.
		refused := func(name string, want codes.Code, err error) {
			t.Helper()
			s := status.Convert(err)
			if s.Code() != want {
				t.Errorf("%s %s: %v, want %s", side, name, err, want)
			}
			text := s.Message()
			if cut := "Invalid DLQ job token."; strings.HasPrefix(text, cut) {
				text = cut
			}
			for _, detail := range s.Proto().GetDetails() {
				text += " " + detail.TypeUrl
			}
			record(name, s.Code().String()+" "+text)
		}
		newToken := func(workflowID, runID string) []byte {
			token, err := proto.Marshal(&adminservice.DLQJobToken{WorkflowId: workflowID, RunId: runID})
			must(err)
			return token
		}
		execution := func(token []byte) *commonpb.WorkflowExecution {
			t.Helper()
			job := &adminservice.DLQJobToken{}
			must(proto.Unmarshal(token, job))
			return &commonpb.WorkflowExecution{WorkflowId: job.WorkflowId, RunId: job.RunId}
		}
		// The first and the last event tell how the workflow was started and stopped.
		events := func(name string, token []byte) {
			t.Helper()
			run := execution(token)
			history, err := system.GetWorkflowExecutionHistory(ctx, &workflowservice.GetWorkflowExecutionHistoryRequest{
				Namespace: primitives.SystemLocalNamespace, Execution: run,
			})
			must(err)
			all := history.History.Events
			started := all[0].GetWorkflowExecutionStartedEventAttributes()
			input := dlqPayloads(started.Input)
			if started.WorkflowId != run.WorkflowId {
				t.Errorf("%s %s: started as %q, not %q", side, name, started.WorkflowId, run.WorkflowId)
			}
			// It ends in a hash of the cluster names.
			started.WorkflowId = ""
			started.Input, started.Identity, started.OriginalExecutionRunId, started.FirstExecutionRunId = nil, "", "", ""
			names = append(names, run.RunId, "RUN")
			record(name+" workflow ID", run.WorkflowId[:strings.LastIndex(run.WorkflowId, "_")])
			record(name+" input", input)
			record(name+" start", dlqText(started))
			end := all[len(all)-1]
			if terminated := end.GetWorkflowExecutionTerminatedEventAttributes(); terminated != nil {
				terminated.Identity = ""
				record(name+" end", dlqText(terminated))
			} else {
				record(name+" end", end.EventType.String())
			}
		}
		left := func(key *commonspb.HistoryDLQKey) []int64 {
			t.Helper()
			page, err := admin.GetDLQTasks(ctx, &adminservice.GetDLQTasksRequest{DlqKey: key, PageSize: 1000})
			must(err)
			ids := []int64{}
			for _, task := range page.DlqTasks {
				ids = append(ids, task.Metadata.MessageId)
			}
			return ids
		}
		finish := func(name string, key *commonspb.HistoryDLQKey, token []byte, want enumsspb.DLQOperationState) {
			t.Helper()
			job := await(token, closed)
			if job.OperationState != want {
				t.Errorf("%s %s: state %s, want %s", side, name, job.OperationState, want)
			}
			if job.StartTime == nil || job.EndTime == nil || job.EndTime.AsTime().Before(job.StartTime.AsTime()) {
				t.Errorf("%s %s: from %v to %v", side, name, job.StartTime, job.EndTime)
			}
			jobs = append(jobs, finished{name, token, job})
			stable := proto.Clone(job).(*adminservice.DescribeDLQJobResponse)
			stable.StartTime, stable.EndTime = nil, nil
			record(name+" job", dlqText(stable))
			// The job itself has timers too, but no hyphen after the name of the cluster.
			record(name+" rest", fmt.Sprint(left(key), len(dlqTimers(ctx, t, key.TargetCluster+"-"))))
			events(name, token)
			canceled, err := admin.CancelDLQJob(ctx, &adminservice.CancelDLQJobRequest{JobToken: token, Reason: "late"})
			must(err)
			if canceled.Canceled {
				t.Errorf("%s %s: canceled after its end", side, name)
			}
		}

		for _, key := range []*commonspb.HistoryDLQKey{{TargetCluster: "t"}, {SourceCluster: "s"}} {
			_, err := admin.PurgeDLQTasks(ctx, &adminservice.PurgeDLQTasksRequest{DlqKey: key, InclusiveMaxTaskMetadata: last(1)})
			refused("purge without a cluster", codes.InvalidArgument, err)
			_, err = admin.MergeDLQTasks(ctx, &adminservice.MergeDLQTasksRequest{DlqKey: key, InclusiveMaxTaskMetadata: last(1)})
			refused("merge without a cluster", codes.InvalidArgument, err)
		}
		for _, bad := range []struct {
			name  string
			token []byte
			want  codes.Code
		}{
			{"a bad token", []byte{0xff}, codes.InvalidArgument},
			{"no token", nil, codes.InvalidArgument},
			{"a bad run ID", newToken("m7-missing", "x"), codes.InvalidArgument},
			{"a missing job", newToken("m7-missing", "2f1c7b0e-5b5e-4f0c-9d0f-0c1f4a3f7e11"), codes.NotFound},
		} {
			_, err := admin.DescribeDLQJob(ctx, &adminservice.DescribeDLQJobRequest{JobToken: bad.token})
			refused("describe "+bad.name, bad.want, err)
			_, err = admin.CancelDLQJob(ctx, &adminservice.CancelDLQJobRequest{JobToken: bad.token})
			refused("cancel "+bad.name, bad.want, err)
		}

		key := seed(prefix+"-purge", 5)
		purge, err := admin.PurgeDLQTasks(ctx, &adminservice.PurgeDLQTasksRequest{DlqKey: key, InclusiveMaxTaskMetadata: last(2)})
		must(err)
		finish("purge", key, purge.JobToken, enumsspb.DLQ_OPERATION_STATE_COMPLETED)

		merge := func(key *commonspb.HistoryDLQKey, to int64, batch int32) []byte {
			t.Helper()
			merge, err := admin.MergeDLQTasks(ctx, &adminservice.MergeDLQTasksRequest{DlqKey: key, InclusiveMaxTaskMetadata: last(to), BatchSize: batch})
			must(err)
			return merge.JobToken
		}
		key = seed(prefix+"-merge", 5)
		finish("merge", key, merge(key, 3, 2), enumsspb.DLQ_OPERATION_STATE_COMPLETED)
		// The same queue again, now with the default batch size.
		finish("merge again", key, merge(key, 100, 0), enumsspb.DLQ_OPERATION_STATE_COMPLETED)
		key = seed(prefix+"-refused", 1)
		finish("merge with a bad batch size", key, merge(key, 0, -1), enumsspb.DLQ_OPERATION_STATE_FAILED)

		// A job that takes long enough to be found running. Each message is a batch.
		const many = 300
		key = seed(prefix+"-cancel", many)
		token := merge(key, many, 1)
		running := await(token, func(job *adminservice.DescribeDLQJobResponse) bool { return job.MessagesProcessed > 0 })
		if running.OperationState != enumsspb.DLQ_OPERATION_STATE_RUNNING || running.EndTime != nil {
			t.Errorf("%s: the long job is not running: %v", side, running)
		}
		// There is one job for each queue, so this does not start another one.
		purge, err = admin.PurgeDLQTasks(ctx, &adminservice.PurgeDLQTasksRequest{DlqKey: key, InclusiveMaxTaskMetadata: last(many)})
		must(err)
		if !bytes.Equal(purge.JobToken, token) {
			t.Errorf("%s: the purge is %v, not the merge that runs, %v", side, execution(purge.JobToken), execution(token))
		}
		canceled, err := admin.CancelDLQJob(ctx, &adminservice.CancelDLQJobRequest{JobToken: token, Reason: "enough of " + prefix})
		must(err)
		if !canceled.Canceled {
			t.Errorf("%s: the long job was not canceled", side)
		}
		job := await(token, closed)
		if job.OperationState != enumsspb.DLQ_OPERATION_STATE_FAILED || job.MessagesProcessed >= many {
			t.Errorf("%s: the canceled job: %v", side, job)
		}
		if len(left(key)) == 0 {
			t.Errorf("%s: the canceled job emptied the queue", side)
		}
		events("cancel", token)
		jobs = append(jobs, finished{"cancel", token, job})
		return out, jobs
	}
	// The map is also that of the cluster.
	swap := func(to string) {
		t.Helper()
		must(c.StopService("frontend"))
		impl["frontend"] = to
		must(c.StartService(ctx, "frontend"))
	}
	compare := func(side string, jobs []finished) {
		t.Helper()
		for _, old := range jobs {
			job := await(old.token, closed)
			if !proto.Equal(job, old.job) {
				t.Errorf("%s describes the %s job of the other side differently\nbefore: %v\nnow:    %v", side, old.name, old.job, job)
			}
		}
	}

	goLines, goJobs := script(cluster.Go)
	swap(cluster.Rust)
	compare(cluster.Rust, goJobs)
	rustLines, rustJobs := script(cluster.Rust)
	swap(cluster.Go)
	compare(cluster.Go, rustJobs)

	for i := range max(len(goLines), len(rustLines)) {
		var g, r string
		if i < len(goLines) {
			g = goLines[i]
		}
		if i < len(rustLines) {
			r = rustLines[i]
		}
		if g != r {
			t.Errorf("line %d differs\nGo:   %s\nRust: %s", i, g, r)
		} else {
			t.Logf("the same: %.600s", g)
		}
	}
}
