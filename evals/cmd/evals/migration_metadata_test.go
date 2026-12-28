//go:build migrationpoll

package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	persist "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/namespace/nsregistry"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/service/worker/migration"
	"google.golang.org/protobuf/proto"
)

// Only registry read-through is needed. Load the disposable namespace
// from the same Go Frontend used by the driver, without starting a watcher.
type readThrough struct {
	nsregistry.Persistence
	cli client.Client
}

func (s readThrough) GetNamespace(ctx context.Context, req *persistence.GetNamespaceRequest) (*persistence.GetNamespaceResponse, error) {
	d, err := s.cli.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: req.Name})
	if err != nil {
		return nil, err
	}
	return &persistence.GetNamespaceResponse{Namespace: &persist.NamespaceDetail{
		Info:   &persist.NamespaceInfo{Id: d.NamespaceInfo.Id, Name: d.NamespaceInfo.Name, State: d.NamespaceInfo.State},
		Config: &persist.NamespaceConfig{}, ReplicationConfig: &persist.NamespaceReplicationConfig{ActiveClusterName: "active", Clusters: []string{"active"}},
	}}, nil
}

func metadataRegistry(cli client.Client) namespace.Registry {
	return nsregistry.NewRegistry(readThrough{cli: cli}, false, "active", dynamicconfig.GetDurationPropertyFn(time.Minute), dynamicconfig.GetBoolPropertyFn(false), metrics.NoopMetricsHandler, log.NewNoopLogger(), namespace.NewDefaultReplicationResolverFactory(), nsregistry.DefaultNamespaceStateChanged)
}

func checkMetadata(t *testing.T, ctx context.Context, cli client.Client, kind, owner, dir, target, id, queue, method string) {
	t.Helper()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	for _, mode := range []string{"read", "repeat", "missing", "empty"} {
		in := routeInput{queue, method, mode, target}
		typ, message := "", ""
		switch mode {
		case "missing":
			in.Namespace += "-missing"
			typ, message = "NamespaceNotFound", serviceerror.NewNamespaceNotFound(in.Namespace).Error()
		case "empty":
			in.Namespace = ""
			typ, message = "InvalidArgument", "Namespace is empty."
		}
		run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: routeProbe, WorkflowExecutionTimeout: 45 * time.Second}, routeProbe, in)
		must(err)
		var result migration.MetadataResponse
		err = run.Get(ctx, &result)
		it := cli.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		h := &history.History{}
		for it.HasNext() {
			e, readErr := it.Next()
			must(readErr)
			h.Events = append(h.Events, e)
		}
		raw, marshalErr := proto.Marshal(h)
		must(marshalErr)
		must(os.WriteFile(filepath.Join(dir, kind+"-"+method+"-"+mode+".pb"), raw, 0600))
		want := migration.MetadataResponse{NamespaceID: id, ShardCount: 4}
		if typ == "" {
			must(err)
			if result != want {
				t.Fatalf("wrong metadata %v want %v", result, want)
			}
		} else if err == nil {
			t.Fatal("expected lookup error")
		}
		var schedule, start int64
		var terminal int
		for _, e := range h.Events {
			if a := e.GetActivityTaskScheduledEventAttributes(); a != nil {
				var request migration.MetadataRequest
				if schedule != 0 || a.TaskQueue.Name != queue || a.ActivityType.Name != method || len(a.Input.Payloads) != 1 || json.Unmarshal(a.Input.Payloads[0].Data, &request) != nil || request.Namespace != in.Namespace || a.RetryPolicy.MaximumAttempts != 1 {
					t.Fatalf("wrong schedule %v", a)
				}
				schedule = e.EventId
			}
			if a := e.GetActivityTaskStartedEventAttributes(); a != nil {
				if start != 0 || schedule == 0 || a.ScheduledEventId != schedule || a.Attempt != 1 || a.Identity != owner {
					t.Fatalf("wrong start %v", a)
				}
				start = e.EventId
			}
			if a := e.GetActivityTaskCompletedEventAttributes(); a != nil {
				var got migration.MetadataResponse
				if typ != "" || start == 0 || a.StartedEventId != start || a.ScheduledEventId != schedule || a.Identity != owner || len(a.Result.Payloads) != 1 || json.Unmarshal(a.Result.Payloads[0].Data, &got) != nil || got != want {
					t.Fatalf("wrong result %v", a)
				}
				terminal++
			}
			if a := e.GetActivityTaskFailedEventAttributes(); a != nil {
				app := a.Failure.GetApplicationFailureInfo()
				if typ == "" || start == 0 || a.StartedEventId != start || a.ScheduledEventId != schedule || a.Identity != owner || app.GetType() != typ || app.GetNonRetryable() || a.Failure.Message != message {
					t.Fatalf("wrong failure %v want %s %s", a, typ, message)
				}
				terminal++
			}
		}
		if terminal != 1 {
			t.Fatalf("expected one terminal event, got %d", terminal)
		}
		t.Logf("verified metadata owner=%s queue=%s method=%s mode=%s result=%v type=%s", owner, queue, method, mode, result, typ)
	}
}
