package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	archiverpb "go.temporal.io/server/api/archiver/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/codec"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Deny publication until both resets and ID reuse have finished. Lose the
// acknowledgement of each terminal PUT, then deny its HEAD until handoff.
type resetStore struct {
	mu      *sync.Mutex
	objects map[string][]byte
	blocked bool
	hold    string
	omit    string
	swap    string
	source  string
	puts    int
}

func (s *resetStore) serve(w http.ResponseWriter, r *http.Request, key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	body, exists := s.objects[key]
	switch r.Method {
	case "PUT":
		s.puts++
		if exists || s.blocked {
			w.WriteHeader(409)
			return
		}
		data, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(400)
			return
		}
		s.objects[key] = data
	case "HEAD":
		if s.blocked {
			w.WriteHeader(403)
			return
		}
		if !exists {
			w.WriteHeader(404)
			return
		}
	case "GET":
		if !exists {
			w.WriteHeader(404)
			return
		}
		if key == s.swap {
			body = s.objects[s.source]
		}
		_, _ = w.Write(body)
		return
	default:
		w.WriteHeader(405)
		return
	}
	if strings.HasSuffix(key, "/2") && (s.hold == "*" || strings.HasPrefix(key, s.hold) && s.hold != "") {
		w.WriteHeader(403)
	}
}

func testResetArchive(ctx context.Context, t *testing.T, servers *cluster.Cluster, impl map[string]string, service wf.WorkflowServiceClient, ns, namespaceID, backend, second, url string, store *resetStore, wait func(string, func() bool)) {
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	id := uuid.NewString()
	queue := &taskqueuepb.TaskQueue{Name: "reset-" + id}
	start := func(name string) *commonpb.WorkflowExecution {
		request := &wf.StartWorkflowExecutionRequest{
			Namespace: ns, WorkflowId: id, RequestId: uuid.NewString(), TaskQueue: queue,
			WorkflowType: &commonpb.WorkflowType{Name: name}, WorkflowIdReusePolicy: enumspb.WORKFLOW_ID_REUSE_POLICY_ALLOW_DUPLICATE,
		}
		var resp *wf.StartWorkflowExecutionResponse
		wait("start "+name, func() bool {
			var err error
			resp, err = service.StartWorkflowExecution(ctx, request)
			if status.Code(err) == codes.NotFound || status.Code(err) == codes.Unavailable {
				return false
			}
			check(err)
			return true
		})
		return &commonpb.WorkflowExecution{WorkflowId: id, RunId: uuid.MustParse(resp.RunId).String()}
	}
	read := func(run *commonpb.WorkflowExecution) (*historypb.History, error) {
		req := &wf.GetWorkflowExecutionHistoryRequest{Namespace: ns, Execution: run, MaximumPageSize: 1, SkipArchival: true}
		h := &historypb.History{}
		for range 30 {
			resp, err := service.GetWorkflowExecutionHistory(ctx, req)
			if err != nil {
				return nil, err
			}
			if resp.Archived {
				t.Fatal("expected live history")
			}
			h.Events = append(h.Events, resp.GetHistory().GetEvents()...)
			req.NextPageToken = resp.NextPageToken
			if len(req.NextPageToken) == 0 {
				return h, nil
			}
		}
		return nil, fmt.Errorf("live pagination did not terminate")
	}
	complete := func(run *commonpb.WorkflowExecution, started int64) {
		t.Helper()
		task, err := service.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: ns, TaskQueue: queue, Identity: id})
		check(err)
		if !proto.Equal(task.WorkflowExecution, run) || task.StartedEventId != started {
			t.Fatalf("expected run %s started at %d, got %v at %d", run.RunId, started, task.WorkflowExecution, task.StartedEventId)
		}
		_, err = service.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: ns, TaskToken: task.TaskToken, Identity: id})
		check(err)
	}
	nested := os.Getenv("ARCHIVE_NESTED") == "true"
	base := start("base")
	complete(base, 3)
	type archivedRun struct {
		run      *commonpb.WorkflowExecution
		prefix   string
		live     *historypb.History
		evidence func() string
		deleted  func() bool
		branch   func() *pb.HistoryBranch
		before   string
		pages    []*historypb.History
		tokens   [][]byte
	}
	runs := make([]archivedRun, 3)
	for i := range runs {
		run := base
		label := fmt.Sprintf("branch-%d", i)
		parent, finish := 0, 4
		if nested && i == 2 {
			parent, finish = 1, 7
		}
		if i > 0 {
			if runs[parent].live.Events[finish-1].GetWorkflowTaskCompletedEventAttributes().GetStartedEventId() != int64(finish-1) {
				t.Fatal("reset point must be a completed workflow task")
			}
			resp, err := service.ResetWorkflowExecution(ctx, &wf.ResetWorkflowExecutionRequest{
				Namespace: ns, WorkflowExecution: runs[parent].run, RequestId: uuid.NewString(), Reason: label,
				WorkflowTaskFinishEventId: int64(finish), ResetReapplyType: enumspb.RESET_REAPPLY_TYPE_NONE,
			})
			check(err)
			run = &commonpb.WorkflowExecution{WorkflowId: id, RunId: uuid.MustParse(resp.RunId).String()}
		}
		if nested && i == 1 {
			complete(run, 6)
		}
		for n := range 4 {
			_, err := service.SignalWorkflowExecution(ctx, &wf.SignalWorkflowExecutionRequest{
				Namespace: ns, WorkflowExecution: run, SignalName: fmt.Sprintf("%s-%d", label, n), RequestId: uuid.NewString(),
				Input: &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: bytes.Repeat([]byte{byte('a' + i)}, 830000)}}},
			})
			check(err)
		}
		_, err := service.TerminateWorkflowExecution(ctx, &wf.TerminateWorkflowExecutionRequest{Namespace: ns, WorkflowExecution: run, Reason: label})
		check(err)
		h, err := read(run)
		check(err)
		count := 10
		if nested && i > 0 {
			count = 13
		}
		if len(h.Events) != count || h.Events[count-1].GetWorkflowExecutionTerminatedEventAttributes().GetReason() != label {
			t.Fatalf("expected %d events ending in %s termination, got %d", count, label, len(h.Events))
		}
		signals := 0
		for _, event := range h.Events {
			if sig := event.GetWorkflowExecutionSignaledEventAttributes(); sig != nil {
				if sig.SignalName != fmt.Sprintf("%s-%d", label, signals) {
					t.Fatal("wrong branch or signal order")
				}
				signals++
			}
		}
		if signals != 4 {
			t.Fatal("missing branch signals")
		}
		if i > 0 {
			failure := h.Events[finish-1].GetWorkflowTaskFailedEventAttributes()
			if failure.GetCause() != enumspb.WORKFLOW_TASK_FAILED_CAUSE_RESET_WORKFLOW || failure.GetBaseRunId() != runs[parent].run.RunId || failure.GetNewRunId() != run.RunId {
				t.Fatal("missing public reset lineage")
			}
			for j := range finish - 1 {
				if !proto.Equal(h.Events[j], runs[parent].live.Events[j]) {
					t.Fatal("reset changed shared prefix")
				}
			}
		}
		t.Logf("closed %s run %s events %d", label, run.RunId, len(h.Events))
		runs[i] = archivedRun{run: run, live: h, prefix: fmt.Sprintf("archive/%s/history/%s/%s/0/", namespaceID, id, run.RunId)}
	}
	successor := start("successor")
	current, err := read(successor)
	check(err)
	for i := range runs {
		r := &runs[i]
		r.evidence, r.deleted, r.branch = serviceEvidence(ctx, t, backend, os.Getenv("DBNAME"), r.run.RunId, successor.RunId, len(r.live.Events))
		r.before = r.evidence()
	}
	store.mu.Lock()
	store.blocked, store.hold = false, "*"
	store.mu.Unlock()
	wait("all three multipart archives", func() bool {
		store.mu.Lock()
		defer store.mu.Unlock()
		return len(store.objects) == 9
	})
	check(servers.StopService("history"))
	store.mu.Lock()
	store.blocked = true
	store.mu.Unlock()
	root := runs[0].branch()
	if root.TreeId != base.RunId || len(root.Ancestors) != 0 {
		t.Fatal("unexpected root branch")
	}
	seen := map[string]bool{root.BranchId: true}
	for i := 1; i < len(runs); i++ {
		leaf := runs[i].branch()
		want := &pb.HistoryBranch{TreeId: root.TreeId, BranchId: leaf.BranchId, Ancestors: []*pb.HistoryBranchRange{
			{BranchId: root.BranchId, BeginNodeId: 1, EndNodeId: 4},
		}}
		if nested && i == 2 {
			want.Ancestors = append(want.Ancestors, &pb.HistoryBranchRange{BranchId: runs[1].branch().BranchId, BeginNodeId: 4, EndNodeId: 7})
		}
		if seen[leaf.BranchId] || !proto.Equal(leaf, want) {
			t.Fatalf("expected branch %v, got %v", want, leaf)
		}
		t.Logf("verified run %d persisted branch %v", i, leaf)
		seen[leaf.BranchId] = true
	}
	unchanged := func() {
		t.Helper()
		for _, r := range runs {
			if r.evidence() != r.before {
				t.Fatal("changed exact run or task")
			}
		}
	}
	unchanged()
	for i := range runs {
		r := &runs[i]
		offset := 0
		for j := range 3 {
			blob := &archiverpb.HistoryBlob{}
			check(codec.NewJSONPBEncoder().Decode(store.objects[r.prefix+fmt.Sprint(j)], blob))
			page := &historypb.History{}
			for _, batch := range blob.Body {
				page.Events = append(page.Events, batch.Events...)
			}
			end := offset + len(page.Events)
			header := &archiverpb.HistoryBlobHeader{Namespace: ns, NamespaceId: namespaceID, WorkflowId: id, RunId: r.run.RunId,
				FirstEventId: int64(offset + 1), LastEventId: int64(end), EventCount: int64(end - offset), IsLast: j == 2}
			if end <= offset || end > len(r.live.Events) || !proto.Equal(header, blob.Header) || !proto.Equal(page, &historypb.History{Events: r.live.Events[offset:end]}) {
				t.Fatalf("invalid run %d part %d", i, j)
			}
			r.pages = append(r.pages, page)
			offset = end
		}
		if offset != len(r.live.Events) {
			t.Fatal("incomplete archive")
		}
	}
	preflight := func(omit, swap, want string) {
		t.Helper()
		if servers.PIDs()["history"] != 0 {
			t.Fatal("History still running")
		}
		store.mu.Lock()
		store.omit, store.swap, store.source = omit, swap, runs[1].prefix+"1"
		store.mu.Unlock()
		args := []string{strings.TrimPrefix(url, "http://127.0.0.1:")}
		if backend == "mysql" {
			args = append(args, "--mysql")
		}
		out, err := exec.CommandContext(ctx, os.Getenv("ARCHIVE_PREFLIGHT"), append(args, "--live", ns, namespaceID)...).CombinedOutput()
		result := strings.TrimSpace(string(out))
		t.Logf("%s %s", backend, result)
		if result != want || (err == nil) != (want == "verified 3 runs, 9 parts") {
			t.Fatalf("expected %s, got %v %s", want, err, out)
		}
		unchanged()
	}
	preflight(runs[1].prefix+"1", "", "refused: missing run or part")
	preflight("", runs[2].prefix+"1", "refused: event mismatch")
	preflight("", "", "verified 3 runs, 9 parts")
	store.mu.Lock()
	store.blocked = false
	store.hold = runs[2].prefix
	store.mu.Unlock()
	impl["history"] = second
	check(servers.StartService(ctx, "history"))
	cleanup := func(r archivedRun) {
		wait("retention "+r.run.RunId, func() bool {
			_, err := read(r.run)
			return status.Code(err) == codes.NotFound && r.deleted()
		})
	}
	cleanup(runs[0])
	cleanup(runs[1])
	pending, err := read(runs[2].run)
	check(err)
	if !proto.Equal(pending, runs[2].live) || runs[2].evidence() != runs[2].before {
		t.Fatal("retention damaged pending reset run")
	}
	t.Log("pending reset and inherited events intact after both earlier runs were deleted")
	store.mu.Lock()
	store.hold = ""
	store.mu.Unlock()
	cleanup(runs[2])
	for pass, reader := range []string{cluster.Go, cluster.Rust, cluster.Go} {
		if pass > 0 {
			check(servers.StopService("frontend"))
			impl["frontend"] = reader
			check(servers.StartService(ctx, "frontend"))
			conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
			check(err)
			defer conn.Close()
			service = wf.NewWorkflowServiceClient(conn)
		}
		for _, exec := range []*commonpb.WorkflowExecution{successor, {WorkflowId: id}} {
			h, err := read(exec)
			check(err)
			if !proto.Equal(h, current) {
				t.Fatal("reused ID did not preserve live successor")
			}
		}
		for i := range runs {
			r := &runs[i]
			page := func(index int, token []byte) []byte {
				t.Helper()
				resp, err := service.GetWorkflowExecutionHistory(ctx, &wf.GetWorkflowExecutionHistoryRequest{
					Namespace: ns, Execution: r.run, MaximumPageSize: 1, NextPageToken: bytes.Clone(token),
				})
				check(err)
				want := ""
				if index < 2 {
					want = fmt.Sprintf(`{"CloseFailoverVersion":0,"BatchIdx":%d}`, index+1)
				}
				if !resp.Archived || !proto.Equal(resp.History, r.pages[index]) || string(resp.NextPageToken) != want {
					t.Fatalf("%s run %d page %d token %q", reader, i, index, resp.NextPageToken)
				}
				return bytes.Clone(resp.NextPageToken)
			}
			if pass > 0 {
				for start := 1; start < 3; start++ {
					token := r.tokens[start]
					for j := start; j < 3; j++ {
						token = page(j, token)
					}
				}
			}
			r.tokens = [][]byte{nil}
			for j := range r.pages {
				r.tokens = append(r.tokens, page(j, r.tokens[j]))
			}
		}
		t.Logf("%s pass %d verified all exact runs and live successor", reader, pass)
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if store.puts != 9 || len(store.objects) != 9 {
		t.Fatalf("expected nine unique PUTs, got %d", store.puts)
	}
}
