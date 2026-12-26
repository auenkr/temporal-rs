package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	namespacepb "go.temporal.io/api/namespace/v1"
	replicationpb "go.temporal.io/api/replication/v1"
	"go.temporal.io/api/serviceerror"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"go.temporal.io/server/api/adminservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	serverclient "go.temporal.io/server/client"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/sdk"
	"go.temporal.io/server/common/searchattribute/sadefs"
	restore "go.temporal.io/server/service/worker/restorenamespace"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

// These loopback services cannot read or change a real namespace. Go's
// activities use the corresponding in-process interfaces over the same data.
type restoreFixture struct {
	workflowservice.UnimplementedWorkflowServiceServer
	mu       sync.Mutex
	scenario string
	calls    []string
	attempts int
	client   client.Client
	id       string
	cut      bool
	closed   bool
}

const restoreID = "fixture-job"
const restoreNS = "fixture-id"

func (f *restoreFixture) record(s string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, s)
}

func (f *restoreFixture) detail() *persistencespb.NamespaceDetail {
	f.mu.Lock()
	defer f.mu.Unlock()
	state := enumspb.NAMESPACE_RESTORE_STATE_RUNNING
	if f.closed {
		state = enumspb.NAMESPACE_RESTORE_STATE_COMPLETED
	}
	id, active := restoreID, "active"
	if f.scenario == "superseded" {
		id = "new-job"
	}
	if f.scenario == "failover" {
		active = "standby"
	}
	return &persistencespb.NamespaceDetail{
		Info:   &persistencespb.NamespaceInfo{Id: restoreNS, Name: "fixture", State: enumspb.NAMESPACE_STATE_REGISTERED, RestoreInfo: &persistencespb.NamespaceRestoreInfo{RestoreId: id, HostCluster: "active", State: state}},
		Config: &persistencespb.NamespaceConfig{}, ConfigVersion: 47, FailoverVersion: 1,
		ReplicationConfig: &persistencespb.NamespaceReplicationConfig{ActiveClusterName: active, Clusters: []string{"standby", "active"}},
	}
}

func (f *restoreFixture) CountWorkflowExecutions(_ context.Context, r *workflowservice.CountWorkflowExecutionsRequest) (*workflowservice.CountWorkflowExecutionsResponse, error) {
	if r.Namespace != "fixture" || r.Query != sadefs.QueryWithAnyNamespaceDivision("") {
		return nil, fmt.Errorf("unexpected count %v", r)
	}
	f.record("count")
	return &workflowservice.CountWorkflowExecutionsResponse{Count: 4}, nil
}
func (f *restoreFixture) ListWorkflowExecutions(ctx context.Context, r *workflowservice.ListWorkflowExecutionsRequest) (*workflowservice.ListWorkflowExecutionsResponse, error) {
	if r.Namespace != "fixture" || r.Query != sadefs.QueryWithAnyNamespaceDivision("") || r.PageSize != 1000 {
		return nil, fmt.Errorf("unexpected list %v", r)
	}
	page := &workflowservice.ListWorkflowExecutionsResponse{}
	names := []string{"transient", "gone"}
	switch {
	case len(r.NextPageToken) == 0:
		f.record("first")
		page.NextPageToken = []byte{0, 255, 3}
	case bytes.Equal(r.NextPageToken, []byte{0, 255, 3}):
		f.record("second")
		f.mu.Lock()
		cut := f.interrupt() && !f.cut
		f.cut = true
		f.mu.Unlock()
		if cut {
			// Fault only after the server has accepted the opaque next-page token.
			for {
				d, err := f.client.DescribeWorkflowExecution(ctx, f.id, "")
				if err != nil {
					return nil, err
				}
				for _, pending := range d.PendingActivities {
					var hb restore.RefreshHeartbeat
					if pending.HeartbeatDetails != nil && sdk.PreferProtoDataConverter.FromPayloads(pending.HeartbeatDetails, &hb) == nil && bytes.Equal(hb.PageToken, r.NextPageToken) && !hb.ListingDone && hb.ProcessedCount == 2 && hb.TotalEstimate == 4 && !hb.RefreshStartTime.IsZero() {
						f.record("checkpoint")
						return nil, serviceerror.NewUnavailable("interrupt listing")
					}
				}
				time.Sleep(100 * time.Millisecond)
			}
		}
		names = []string{"corrupt", "division"}
	default:
		return nil, fmt.Errorf("bad token %x", r.NextPageToken)
	}
	for _, name := range names {
		info := &workflowpb.WorkflowExecutionInfo{Execution: &commonpb.WorkflowExecution{WorkflowId: name, RunId: name + "-run"}}
		if name == "division" {
			p, err := sdk.PreferProtoDataConverter.ToPayload("123")
			if err != nil {
				return nil, err
			}
			info.SearchAttributes = &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{sadefs.TemporalNamespaceDivision: p}}
		}
		page.Executions = append(page.Executions, info)
	}
	return page, nil
}

type restorePeer struct {
	adminservice.UnimplementedAdminServiceServer
	f       *restoreFixture
	cluster string
}

func (p *restorePeer) GetNamespace(_ context.Context, r *adminservice.GetNamespaceRequest) (*adminservice.GetNamespaceResponse, error) {
	if r.GetId() != restoreNS {
		return nil, fmt.Errorf("bad id %s", r.GetId())
	}
	d := p.f.detail()
	return &adminservice.GetNamespaceResponse{Info: &namespacepb.NamespaceInfo{Id: restoreNS, Name: "fixture", State: d.Info.State}, ConfigVersion: d.ConfigVersion, RestoreInfo: d.Info.RestoreInfo, ReplicationConfig: &replicationpb.NamespaceReplicationConfig{ActiveClusterName: d.ReplicationConfig.ActiveClusterName, Clusters: []*replicationpb.ClusterReplicationConfig{{ClusterName: "standby"}, {ClusterName: "active"}}}}, nil
}
func (p *restorePeer) refresh(r *adminservice.RefreshWorkflowTasksRequest) error {
	id := r.GetExecution().GetWorkflowId()
	archetype := chasm.WorkflowArchetypeID
	if id == "division" {
		archetype = 123
	}
	if r.NamespaceId != restoreNS || r.MinNamespaceConfigVersion != 47 || r.ArchetypeId != archetype || r.Execution.GetRunId() != id+"-run" {
		p.f.record("invalid")
		return serviceerror.NewInvalidArgument("bad refresh")
	}
	p.f.record(p.cluster + "/" + id)
	switch id {
	case "transient":
		if p.cluster == "active" {
			p.f.mu.Lock()
			p.f.attempts++
			n := p.f.attempts
			p.f.mu.Unlock()
			if n == 1 {
				return serviceerror.NewUnavailable("retry")
			}
		}
	case "gone":
		return serviceerror.NewNotFound("removed")
	case "corrupt":
		if p.cluster == "active" {
			return serviceerror.NewDataLoss("corrupt")
		}
		return serviceerror.NewInvalidArgument("bad")
	}
	return nil
}
func (p *restorePeer) RefreshWorkflowTasks(_ context.Context, r *adminservice.RefreshWorkflowTasksRequest) (*adminservice.RefreshWorkflowTasksResponse, error) {
	if err := p.refresh(r); err != nil {
		return nil, serviceerror.ToStatus(err).Err()
	}
	return &adminservice.RefreshWorkflowTasksResponse{}, nil
}
func (p *restorePeer) CloseNamespaceRestore(_ context.Context, r *adminservice.CloseNamespaceRestoreRequest) (*adminservice.CloseNamespaceRestoreResponse, error) {
	if r.NamespaceId != restoreNS || r.RestoreId != restoreID {
		return nil, fmt.Errorf("bad close %v", r)
	}
	p.f.record(p.cluster + "/" + r.State.String())
	if p.f.interrupt() {
		p.f.mu.Lock()
		p.f.closed = true
		p.f.mu.Unlock()
		return nil, serviceerror.NewUnavailable("lost reply after close")
	}
	return &adminservice.CloseNamespaceRestoreResponse{}, nil
}

type restoreRegistry struct {
	namespace.Registry
	f *restoreFixture
}

func (r restoreRegistry) GetNamespaceByID(id namespace.ID) (*namespace.Namespace, error) {
	if string(id) != restoreNS {
		return nil, fmt.Errorf("bad id %s", id)
	}
	d := r.f.detail()
	return namespace.FromPersistentState(d, namespace.NewDefaultReplicationResolverFactory()(d), namespace.WithGlobalFlag(true))
}

type restoreVisibility struct {
	manager.VisibilityManager
	f *restoreFixture
}

func (v restoreVisibility) CountWorkflowExecutions(ctx context.Context, r *manager.CountWorkflowExecutionsRequest) (*manager.CountWorkflowExecutionsResponse, error) {
	out, err := v.f.CountWorkflowExecutions(ctx, &workflowservice.CountWorkflowExecutionsRequest{Namespace: string(r.Namespace), Query: r.Query})
	if err != nil {
		return nil, err
	}
	return &manager.CountWorkflowExecutionsResponse{Count: out.Count}, nil
}
func (v restoreVisibility) ListWorkflowExecutions(ctx context.Context, r *manager.ListWorkflowExecutionsRequestV2) (*manager.ListWorkflowExecutionsResponse, error) {
	out, err := v.f.ListWorkflowExecutions(ctx, &workflowservice.ListWorkflowExecutionsRequest{Namespace: string(r.Namespace), Query: r.Query, PageSize: int32(r.PageSize), NextPageToken: r.NextPageToken})
	if err != nil {
		return nil, err
	}
	return &manager.ListWorkflowExecutionsResponse{Executions: out.Executions, NextPageToken: out.NextPageToken}, nil
}

type restoreBean struct {
	serverclient.Bean
	f *restoreFixture
}

func (b restoreBean) GetRemoteAdminClient(cluster string) (adminservice.AdminServiceClient, error) {
	return restoreAdmin{peer: &restorePeer{f: b.f, cluster: cluster}}, nil
}

type restoreAdmin struct {
	adminservice.AdminServiceClient
	peer *restorePeer
}

func (a restoreAdmin) RefreshWorkflowTasks(_ context.Context, r *adminservice.RefreshWorkflowTasksRequest, _ ...grpc.CallOption) (*adminservice.RefreshWorkflowTasksResponse, error) {
	return &adminservice.RefreshWorkflowTasksResponse{}, a.peer.refresh(r)
}
func (a restoreAdmin) CloseNamespaceRestore(ctx context.Context, r *adminservice.CloseNamespaceRestoreRequest, _ ...grpc.CallOption) (*adminservice.CloseNamespaceRestoreResponse, error) {
	return a.peer.CloseNamespaceRestore(ctx, r)
}

func (f *restoreFixture) interrupt() bool {
	return f.scenario == "recovery" || f.scenario == "swap"
}

// Wait for History to commit the failure as well as the heartbeat. Stopping
// the first poller earlier would test a timeout instead of a retry handoff.
func (f *restoreFixture) waitForRetry(t *testing.T, ctx context.Context, runID, owner string) time.Time {
	t.Helper()
	for {
		d, err := f.client.DescribeWorkflowExecution(ctx, f.id, runID)
		if err != nil {
			t.Fatal(err)
		}
		for _, a := range d.PendingActivities {
			if a.Attempt < 2 {
				continue
			}
			if a.ActivityType.GetName() != restore.RefreshExecutionsActivityName || a.Attempt != 2 || a.State != enumspb.PENDING_ACTIVITY_STATE_SCHEDULED || a.LastWorkerIdentity != owner || a.LastFailure == nil {
				t.Fatalf("unexpected retry from %s: %v", owner, a)
			}
			var hb restore.RefreshHeartbeat
			if err := sdk.PreferProtoDataConverter.FromPayloads(a.HeartbeatDetails, &hb); err != nil || !bytes.Equal(hb.PageToken, []byte{0, 255, 3}) || hb.ListingDone || hb.ProcessedCount != 2 || hb.TotalEstimate != 4 || hb.SkippedCount != 0 || hb.RefreshStartTime.IsZero() {
				t.Fatalf("invalid retry checkpoint %+v: %v", hb, err)
			}
			return hb.RefreshStartTime
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func verifyRestoreActivities(t *testing.T, ctx context.Context, cli client.Client, command func(...string) *exec.Cmd) {
	if os.Getenv("GITHUB_ACTIONS") != "true" {
		t.Fatal("requires disposable Actions server")
	}
	for _, scenario := range []string{"success", "recovery", "swap", "superseded", "failover"} {
		for _, rust := range []bool{false, true} {
			queue := fmt.Sprintf("restore-fixture-%s-rust-activities-%t", scenario, rust)
			t.Run(queue, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
				defer cancel()
				f := &restoreFixture{scenario: scenario, client: cli, id: queue}
				env := []string{"TASK_QUEUE=" + queue}
				for _, name := range []string{"active", "standby"} {
					l, err := net.Listen("tcp4", "127.0.0.1:0")
					if err != nil {
						t.Fatal(err)
					}
					s := grpc.NewServer()
					defer s.Stop()
					adminservice.RegisterAdminServiceServer(s, &restorePeer{f: f, cluster: name})
					workflowservice.RegisterWorkflowServiceServer(s, f)
					go func() { _ = s.Serve(l) }()
					env = append(env, fmt.Sprintf("RESTORE_%s=%d", name, l.Addr().(*net.TCPAddr).Port))
				}
				start := func(useRust, activities bool) func() {
					if useRust {
						mode := "--restore-only"
						if activities {
							mode = "--restore-activities"
						}
						cmd := command(mode)
						cmd.Env = append(cmd.Env, env...)
						cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
						if err := cmd.Start(); err != nil {
							t.Fatal(err)
						}
						return func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }
					}
					w := worker.New(cli, queue, worker.Options{Identity: "go-restore", LocalActivityWorkerOnly: !activities, DisableWorkflowWorker: activities})
					if !activities {
						w.RegisterWorkflowWithOptions(restore.RestoreNamespaceWorkflow, workflow.RegisterOptions{Name: restore.WorkflowName})
					} else {
						a := restore.NewActivities(restoreVisibility{f: f}, restoreRegistry{f: f}, restoreBean{f: f}, "active", dynamicconfig.GetIntPropertyFnFilteredByNamespace(100), dynamicconfig.GetIntPropertyFn(1), metrics.NoopMetricsHandler, log.NewNoopLogger(), log.NewNoopLogger())
						w.RegisterActivityWithOptions(a.RefreshExecutions, activity.RegisterOptions{Name: restore.RefreshExecutionsActivityName})
						w.RegisterActivityWithOptions(a.CompleteRestore, activity.RegisterOptions{Name: restore.CompleteRestoreActivityName})
					}
					if err := w.Start(); err != nil {
						t.Fatal(err)
					}
					return w.Stop
				}
				stopWorkflow := start(!rust, false)
				defer stopWorkflow()
				stopActivity := start(rust, true)
				defer func() { stopActivity() }()
				run, err := cli.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: queue, TaskQueue: queue}, restore.WorkflowName, restore.RestoreJobInput{NamespaceID: restoreNS, RestoreID: restoreID, RestoreVersion: 47})
				if err != nil {
					t.Fatal(err)
				}
				var checkpoint time.Time
				first, replacement := "go-restore", rustScheduler
				if rust {
					first, replacement = replacement, first
				}
				if scenario == "swap" {
					checkpoint = f.waitForRetry(t, ctx, run.GetRunID(), first)
					stopActivity()
					stopActivity = func() {}
					stopActivity = start(!rust, true)
					t.Logf("refresh retry %s -> %s at %s", first, replacement, checkpoint)
				}
				var stats restore.RefreshStats
				err = run.Get(ctx, &stats)
				want := "count first active/transient active/transient standby/transient active/gone standby/gone second active/corrupt standby/corrupt active/division standby/division active/" + enumspb.NAMESPACE_RESTORE_STATE_COMPLETED.String()
				if f.interrupt() {
					want = strings.Replace(want, " second ", " second checkpoint second ", 1)
				}
				if scenario == "success" || f.interrupt() {
					if scenario == "swap" && !stats.RefreshStartTime.Equal(checkpoint) {
						t.Fatalf("refresh restarted at %s, checkpoint %s: %v", stats.RefreshStartTime, checkpoint, err)
					}
					if err != nil || stats.TotalEstimate != 4 || stats.ProcessedCount != 4 || stats.SkippedCount != 1 || stats.RefreshStartTime.IsZero() {
						t.Fatalf("stats %+v err %v", stats, err)
					}
				} else {
					var app *temporal.ApplicationError
					if !errors.As(err, &app) || app.Type() != "NamespaceRestoreStopped" || !app.NonRetryable() {
						t.Fatalf("stop: %v", err)
					}
					want = ""
					if scenario == "failover" {
						want = "standby/" + enumspb.NAMESPACE_RESTORE_STATE_FAILED.String()
					}
				}
				f.mu.Lock()
				got := strings.Join(f.calls, " ")
				f.mu.Unlock()
				if got != want {
					t.Fatalf("got %q want %q", got, want)
				}
				h := &historypb.History{}
				starts := 0
				it := cli.GetWorkflowHistory(ctx, queue, run.GetRunID(), false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
				for it.HasNext() {
					e, err := it.Next()
					if err != nil {
						t.Fatal(err)
					}
					if a := e.GetActivityTaskStartedEventAttributes(); a != nil && f.interrupt() {
						starts++
						if a.Attempt != 2 || a.LastFailure == nil || (scenario == "swap" && a.Identity != replacement) {
							t.Fatalf("unexpected refresh or lost-close retry: %v", a)
						}
					}
					if e.GetWorkflowTaskFailedEventAttributes() != nil {
						t.Fatal(e)
					}
					h.Events = append(h.Events, e)
				}
				if f.interrupt() && starts != 2 {
					t.Fatalf("expected refresh and completion retries, got %d starts", starts)
				}
				replayer := worker.NewWorkflowReplayer()
				replayer.RegisterWorkflowWithOptions(restore.RestoreNamespaceWorkflow, workflow.RegisterOptions{Name: restore.WorkflowName})
				if err := replayer.ReplayWorkflowHistory(log.NewSdkLogger(log.NewNoopLogger()), h); err != nil {
					t.Fatal(err)
				}
				data, err := proto.Marshal(h)
				if err != nil {
					t.Fatal(err)
				}
				replay := command("--replay")
				replay.Stdin = bytes.NewReader(data)
				if out, err := replay.CombinedOutput(); err != nil {
					t.Fatalf("replay %v %s", err, out)
				}
				t.Logf("restore calls %s", got)
			})
		}
	}
}
