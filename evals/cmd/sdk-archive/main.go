// Public SDK application for disposable Actions filestore comparisons.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	enum "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	api "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func ArchiveEcho(_ workflow.Context, id string) (string, error) {
	return "archived-" + id, nil
}

func wait(ctx context.Context, check func() error) error {
	deadline := time.Now().Add(110 * time.Second)
	for {
		err := check()
		if err == nil || time.Now().After(deadline) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

func run() error {
	tmp := os.Getenv("RUNNER_TEMP")
	if len(os.Args) != 3 || !filepath.IsAbs(tmp) || os.Getenv("GITHUB_ACTIONS") != "true" {
		return fmt.Errorf("requires isolated Actions runner")
	}
	ns, dir := os.Args[1], os.Args[2]
	if !strings.HasPrefix(ns, "evals-archive-") || uuid.Validate(strings.TrimPrefix(ns, "evals-archive-")) != nil {
		return fmt.Errorf("unexpected namespace")
	}
	root, err := os.MkdirTemp(tmp, "sdk-archive-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(root)
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	c, err := client.DialContext(ctx, client.Options{HostPort: "127.0.0.1:7233", Namespace: ns})
	if err != nil {
		return err
	}
	closeFirst := sync.OnceFunc(c.Close)
	defer closeFirst()
	svc := c.WorkflowService()
	req := &api.RegisterNamespaceRequest{
		Namespace:                        ns,
		WorkflowExecutionRetentionPeriod: durationpb.New(20 * time.Second),
		HistoryArchivalState:             enum.ARCHIVAL_STATE_ENABLED,
		HistoryArchivalUri:               "file://" + filepath.Join(root, "history"),
		VisibilityArchivalState:          enum.ARCHIVAL_STATE_ENABLED,
		VisibilityArchivalUri:            "file://" + filepath.Join(root, "visibility"),
	}
	prearchive := os.Getenv("CANARY_PREARCHIVE") == "true"
	postarchive := os.Getenv("CANARY_POSTARCHIVE") == "true"
	if prearchive || postarchive {
		req.WorkflowExecutionRetentionPeriod = durationpb.New(60 * time.Second)
	}
	if _, err := svc.RegisterNamespace(ctx, req); err != nil {
		return err
	}
	save := func(name string, m proto.Message) error {
		b, err := protojson.Marshal(m)
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(dir, name+".json"), b, 0600)
	}
	checkConfig := func(stage string) error {
		return wait(ctx, func() error {
			entry, err := svc.DescribeNamespace(ctx, &api.DescribeNamespaceRequest{Namespace: ns})
			conf := entry.GetConfig()
			if err != nil || conf.GetHistoryArchivalState() != req.HistoryArchivalState || conf.GetVisibilityArchivalState() != req.VisibilityArchivalState ||
				conf.GetHistoryArchivalUri() != req.HistoryArchivalUri || conf.GetVisibilityArchivalUri() != req.VisibilityArchivalUri {
				return fmt.Errorf("namespace archival config: %v %v", conf, err)
			}
			if _, err := c.CountWorkflow(ctx, &api.CountWorkflowExecutionsRequest{Namespace: ns}); err != nil {
				return err
			}
			return save(stage+"config", conf)
		})
	}
	if err := checkConfig(""); err != nil {
		return err
	}
	if prearchive {
		for _, name := range []string{"history", "visibility"} {
			f, err := os.OpenFile(filepath.Join(root, name), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
			if err != nil {
				return err
			}
			if err := f.Close(); err != nil {
				return err
			}
		}
	}
	w := worker.New(c, "archive-sdk", worker.Options{})
	w.RegisterWorkflow(ArchiveEcho)
	if err := w.Start(); err != nil {
		return err
	}
	stop := sync.OnceFunc(w.Stop)
	defer stop()
	read := func(e *common.WorkflowExecution, archived bool) (*history.History, error) {
		r := &api.GetWorkflowExecutionHistoryRequest{Namespace: ns, Execution: e, SkipArchival: !archived, MaximumPageSize: 1}
		out := &history.History{}
		for range 32 {
			page, err := svc.GetWorkflowExecutionHistory(ctx, r)
			if err != nil || page.GetArchived() != archived {
				return nil, fmt.Errorf("history %s archived=%t: %v", e, archived, err)
			}
			out.Events = append(out.Events, page.GetHistory().GetEvents()...)
			r.NextPageToken = page.NextPageToken
			if len(r.NextPageToken) == 0 {
				return out, nil
			}
		}
		return nil, fmt.Errorf("history pagination exceeded bound")
	}
	ids := []string{"archive-target", "archive-control"}
	executions := map[string]*common.WorkflowExecution{}
	live := map[string]*history.History{}
	for _, id := range ids {
		r, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
			ID: id, TaskQueue: "archive-sdk", WorkflowExecutionTimeout: time.Minute, Memo: map[string]any{"fixture": id},
		}, ArchiveEcho, id)
		if err != nil {
			return err
		}
		var result string
		if err := r.Get(ctx, &result); err != nil || result != "archived-"+id || uuid.Validate(r.GetRunID()) != nil {
			return fmt.Errorf("SDK result %s %q: %v", id, result, err)
		}
		e := &common.WorkflowExecution{WorkflowId: id, RunId: r.GetRunID()}
		h, err := read(e, false)
		if err != nil {
			return err
		}
		if err := save(id+"-live", h); err != nil {
			return err
		}
		executions[id], live[id] = e, h
	}
	if err := wait(ctx, func() error {
		page, err := c.ListWorkflow(ctx, &api.ListWorkflowExecutionsRequest{Namespace: ns, PageSize: 10})
		if err != nil || len(page.GetExecutions()) != 2 || len(page.NextPageToken) != 0 {
			return fmt.Errorf("expected two live visibility records: %v", err)
		}
		for _, row := range page.Executions {
			if !proto.Equal(row.Execution, executions[row.Execution.WorkflowId]) || row.Status != enum.WORKFLOW_EXECUTION_STATUS_COMPLETED {
				return fmt.Errorf("live visibility mismatch: %s", row)
			}
		}
		return save("visible", page)
	}); err != nil {
		return err
	}
	if prearchive || postarchive {
		stop()
		if postarchive {
			if err := wait(ctx, func() error { return snapshot(root, dir, "published") }); err != nil {
				return err
			}
		}
		if err := os.WriteFile(filepath.Join(dir, "ready"), []byte(ns), 0600); err != nil {
			return err
		}
		if err := wait(ctx, func() error {
			b, err := os.ReadFile(filepath.Join(dir, "reaped"))
			if err != nil || string(b) != ns {
				return fmt.Errorf("waiting for History exit: %v", err)
			}
			return nil
		}); err != nil {
			return err
		}
		if postarchive {
			if err := snapshot(root, dir, "outage"); err != nil {
				return err
			}
		} else {
			for _, name := range []string{"history", "visibility"} {
				path := filepath.Join(root, name)
				fi, err := os.Lstat(path)
				if err != nil || !fi.Mode().IsRegular() || fi.Size() != 0 {
					return fmt.Errorf("archive barrier changed: %s", path)
				}
				if err := os.Remove(path); err != nil {
					return err
				}
			}
		}
		if err := os.WriteFile(filepath.Join(dir, "released"), []byte(ns), 0600); err != nil {
			return err
		}
		if err := wait(ctx, func() error {
			b, err := os.ReadFile(filepath.Join(dir, "resume"))
			if err != nil || string(b) != ns {
				return fmt.Errorf("waiting for new History: %v", err)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	firstPages := map[string]*history.History{}
	stages := []string{""}
	if os.Getenv("CANARY_ARCHIVE_SWAP") == "true" {
		stages = append(stages, "replacement-")
	}
	for _, stage := range stages {
		if stage != "" {
			stop()
			closeFirst()
			if err := os.WriteFile(filepath.Join(dir, "ready"), []byte(ns), 0600); err != nil {
				return err
			}
			if err := wait(ctx, func() error {
				b, err := os.ReadFile(filepath.Join(dir, "resume"))
				if err != nil || string(b) != ns {
					return fmt.Errorf("waiting for verified replacement in %s: %v", ns, err)
				}
				return nil
			}); err != nil {
				return err
			}
			c, err = client.DialContext(ctx, client.Options{HostPort: "127.0.0.1:7233", Namespace: ns})
			if err != nil {
				return err
			}
			defer c.Close()
			svc = c.WorkflowService()
			if err := checkConfig(stage); err != nil {
				return err
			}
		}
		fmt.Printf("archive reader stage=%q namespace=%s\n", stage, ns)
		if err := wait(ctx, func() error {
			for _, id := range ids {
				e := executions[id]
				_, err := svc.DescribeWorkflowExecution(ctx, &api.DescribeWorkflowExecutionRequest{Namespace: ns, Execution: e})
				var missing *serviceerror.NotFound
				if !errors.As(err, &missing) && status.Code(err) != codes.NotFound {
					return fmt.Errorf("waiting for primary removal of %s: %v", id, err)
				}
				_, err = svc.GetWorkflowExecutionHistory(ctx, &api.GetWorkflowExecutionHistoryRequest{Namespace: ns, Execution: e, SkipArchival: true})
				if !errors.As(err, &missing) && status.Code(err) != codes.NotFound {
					return fmt.Errorf("skip archival %s: %v", id, err)
				}
			}
			n, err := c.CountWorkflow(ctx, &api.CountWorkflowExecutionsRequest{Namespace: ns})
			if err != nil || n.GetCount() != 0 {
				return fmt.Errorf("live visibility not drained: %v %v", n, err)
			}
			return save(stage+"drained", n)
		}); err != nil {
			return err
		}
		fmt.Println("primary describe=NotFound skip=NotFound visibility=0")
		if os.Getenv("CANARY_ARCHIVE_CURSOR") == "true" {
			if err := archiveCursor(ctx, c, ns, dir, stage, save); err != nil {
				return err
			}
		}
		for _, id := range ids {
			e := executions[id]
			if os.Getenv("CANARY_ARCHIVE_HISTORY") == "true" {
				if err := historyTransfer(ctx, c, ns, dir, stage, e, firstPages, live[id], save); err != nil {
					return err
				}
			}
			h, err := read(e, true)
			if err != nil || !proto.Equal(h, live[id]) {
				return fmt.Errorf("archive history %s differs: %v", e, err)
			}
			if err := save(stage+id+"-archived", h); err != nil {
				return err
			}
			fmt.Printf("archival.history %s events=%d archived=true equal=true\n", e, len(h.Events))
		}
		for _, id := range ids {
			e := executions[id]
			filter := fmt.Sprintf("WorkflowId = '%s' AND (WorkflowType = 'ArchiveEcho' AND RunId = '%s') AND ExecutionStatus = 'Completed'", id, e.RunId)
			r := &api.ListArchivedWorkflowExecutionsRequest{Namespace: ns, PageSize: 1, Query: filter}
			page, err := listArchive(ctx, c, r)
			if err != nil || len(page.GetExecutions()) != 1 || len(page.NextPageToken) == 0 || !proto.Equal(page.Executions[0].Execution, e) {
				return fmt.Errorf("filtered visibility %s: %v %v", e, page, err)
			}
			if err := save(stage+id+"-visibility", page); err != nil {
				return err
			}
			r.NextPageToken = page.NextPageToken
			last, err := listArchive(ctx, c, r)
			if err != nil || len(last.Executions) != 0 || len(last.NextPageToken) != 0 {
				return fmt.Errorf("terminal cursor %s: %v %v", id, last, err)
			}
			fmt.Printf("archival.visibility %s filtered=1 terminal=0\n", e)
		}
		for _, filter := range []string{"ExecutionStatus = 'Terminated'", "WorkflowId = 'archive-target' AND RunId = '" + executions["archive-control"].RunId + "'"} {
			page, err := listArchive(ctx, c, &api.ListArchivedWorkflowExecutionsRequest{Namespace: ns, Query: filter, PageSize: 1})
			if err != nil || len(page.Executions) != 0 || len(page.NextPageToken) != 0 {
				return fmt.Errorf("negative filter %s: %v %v", filter, page, err)
			}
		}
		_, err = listArchive(ctx, c, &api.ListArchivedWorkflowExecutionsRequest{Namespace: ns, Query: "ExecutionStatus = 'Running'", PageSize: 1})
		var invalid *serviceerror.InvalidArgument
		if !errors.As(err, &invalid) && status.Code(err) != codes.InvalidArgument {
			return fmt.Errorf("running filter: %v", err)
		}
		fmt.Println("archive filters wrong-status=0 crossed-run=0 running=InvalidArgument")
	}
	if postarchive {
		if err := snapshot(root, dir, "retained"); err != nil {
			return err
		}
		page, err := listArchive(ctx, c, &api.ListArchivedWorkflowExecutionsRequest{Namespace: ns, PageSize: 3, Query: "ExecutionStatus = 'Completed'"})
		if err != nil || len(page.GetExecutions()) != 2 || len(page.NextPageToken) != 0 {
			return fmt.Errorf("archive census %v: %v", page, err)
		}
		if err := save("census", page); err != nil {
			return err
		}
	}
	if prearchive || postarchive {
		for _, pattern := range []string{"history/*.history", "visibility/*/*.visibility"} {
			files, err := filepath.Glob(filepath.Join(root, pattern))
			if err != nil || len(files) != len(ids) {
				return fmt.Errorf("expected two %s files: %v %v", pattern, files, err)
			}
			fmt.Printf("published %s files=%d\n", pattern, len(files))
		}
	}
	return nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// Keep the token opaque. The replacement's first archived list starts at
// page two, without a fresh list or a translation of the original token.
func archiveCursor(ctx context.Context, c client.Client, ns, dir, stage string, save func(string, proto.Message) error) error {
	r := &api.ListArchivedWorkflowExecutionsRequest{
		Namespace: ns, PageSize: 1, Query: "WorkflowType = 'ArchiveEcho' AND ExecutionStatus = 'Completed'",
	}
	path := filepath.Join(dir, "page-one.token")
	start := 1
	if stage != "" {
		token, err := os.ReadFile(path)
		if err != nil || len(token) == 0 {
			return fmt.Errorf("missing saved archive cursor: %v", err)
		}
		r.NextPageToken = token
		start = 2
	}
	for i := start; i <= 3; i++ {
		name := fmt.Sprintf("%scursor-%d", stage, i)
		if err := save(name+"-request", r); err != nil {
			return err
		}
		page, err := listArchive(ctx, c, r)
		if err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		if err := save(name, page); err != nil {
			return err
		}
		if i == 3 {
			if len(page.Executions) != 0 || len(page.NextPageToken) != 0 {
				return fmt.Errorf("%s expected empty terminal page", name)
			}
			break
		}
		if len(page.Executions) != 1 || len(page.NextPageToken) == 0 {
			return fmt.Errorf("%s expected one result and cursor", name)
		}
		if i == 1 {
			if err := os.WriteFile(path, page.NextPageToken, 0600); err != nil {
				return err
			}
		}
		r.NextPageToken = page.NextPageToken
	}
	r.NextPageToken = []byte("invalid-archive-cursor")
	_, err := listArchive(ctx, c, r)
	var invalid *serviceerror.InvalidArgument
	if !errors.As(err, &invalid) && status.Code(err) != codes.InvalidArgument {
		return fmt.Errorf("malformed archive token: %v", err)
	}
	fmt.Printf("archive cursor stage=%q start=%d terminal=empty malformed=InvalidArgument\n", stage, start)
	return nil
}

// Leave namespace visibility capacity for the filter and cursor controls.
func listArchive(ctx context.Context, c client.Client, req *api.ListArchivedWorkflowExecutionsRequest) (*api.ListArchivedWorkflowExecutionsResponse, error) {
	if os.Getenv("CANARY_ARCHIVE_CURSOR") == "true" {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}
	}
	return c.WorkflowService().ListArchivedWorkflowExecutions(ctx, req)
}

// Filestore returns complete batches even when the requested size is one.
func historyTransfer(ctx context.Context, c client.Client, ns, dir, stage string, e *common.WorkflowExecution, first map[string]*history.History, live *history.History, save func(string, proto.Message) error) error {
	id := e.WorkflowId
	path := filepath.Join(dir, id+".token")
	req := &api.GetWorkflowExecutionHistoryRequest{Namespace: ns, Execution: e, MaximumPageSize: 1}
	full := &history.History{}
	start := 1
	if stage != "" {
		b, err := os.ReadFile(path)
		if err != nil || len(b) == 0 || first[id] == nil {
			return fmt.Errorf("missing first page for %s: %v", id, err)
		}
		req.NextPageToken = b
		full.Events = append(full.Events, first[id].Events...)
		start = 2
	}
	seen := map[string]bool{}
	var lengths []int
	for i := start; i <= 32; i++ {
		key := fmt.Sprintf("%s%s-events-%d", stage, id, i)
		if err := save(key+"-request", req); err != nil {
			return err
		}
		resp, err := c.WorkflowService().GetWorkflowExecutionHistory(ctx, req)
		if err != nil || !resp.GetArchived() || len(resp.GetHistory().GetEvents()) == 0 {
			return fmt.Errorf("missing archived events %s: %v", key, err)
		}
		if err := save(key, resp); err != nil {
			return err
		}
		if i == 1 {
			if len(resp.NextPageToken) == 0 {
				return fmt.Errorf("no archived history continuation for %s", id)
			}
			first[id] = resp.History
			if err := os.WriteFile(path, resp.NextPageToken, 0600); err != nil {
				return err
			}
		}
		lengths = append(lengths, len(resp.History.Events))
		full.Events = append(full.Events, resp.History.Events...)
		if len(resp.NextPageToken) == 0 {
			if !proto.Equal(live, full) {
				return fmt.Errorf("archive history join mismatch for %s", id)
			}
			fmt.Printf("archive events %s start=%d pages=%v terminal=true equal=%d\n", id, start, lengths, len(full.Events))
			return nil
		}
		seen[string(req.NextPageToken)] = true
		if seen[string(resp.NextPageToken)] {
			return fmt.Errorf("repeated token for %s", id)
		}
		req.NextPageToken = resp.NextPageToken
	}
	return fmt.Errorf("archive history page bound for %s", id)
}

// Copy only the disposable fixture records. The checker compares the
// contents across publication, the stopped interval and final deletion.
func snapshot(root, dir, stage string) error {
	out := filepath.Join(dir, stage)
	if err := os.MkdirAll(out, 0700); err != nil {
		return err
	}
	for _, pattern := range []string{"history/*.history", "visibility/*/*.visibility"} {
		files, err := filepath.Glob(filepath.Join(root, pattern))
		if err != nil || len(files) != 2 {
			return fmt.Errorf("%s %s files=%d: %v", stage, pattern, len(files), err)
		}
		for _, path := range files {
			b, err := os.ReadFile(path)
			if err != nil || len(b) == 0 {
				return fmt.Errorf("%s empty %s: %v", stage, path, err)
			}
			if err := os.WriteFile(filepath.Join(out, filepath.Base(path)), b, 0600); err != nil {
				return err
			}
		}
	}
	fmt.Printf("snapshot=%s history=2 visibility=2\n", stage)
	return nil
}
