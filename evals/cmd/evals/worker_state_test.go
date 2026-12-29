package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/dgryski/go-farm"
	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	taskqueue "go.temporal.io/api/taskqueue/v1"
	workerpb "go.temporal.io/api/worker/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	pb "go.temporal.io/server/api/persistence/v1"
	worker "go.temporal.io/server/chasm/lib/worker/gen/workerpb/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func TestHistoryWorkerState(t *testing.T) {
	if os.Getenv("EVALS_SCENARIO") != "history_worker_state" {
		t.Skip("isolated History lease comparison")
	}
	testWorkerLease(t, "go", "go", false)
}

func TestAutomaticWorkerLease(t *testing.T) {
	if os.Getenv("EVALS_SCENARIO") != "automatic_worker_lease" {
		t.Skip("isolated System Worker producer comparison")
	}
	testWorkerLease(t, os.Getenv("FRONTEND_IMPL"), os.Getenv("MATCHING_IMPL"), true)
}

func TestFrontendWorkerLease(t *testing.T) {
	if os.Getenv("EVALS_SCENARIO") != "frontend_worker_lease" {
		t.Skip("isolated Frontend lease comparison")
	}
	frontend := os.Getenv("FRONTEND_IMPL")
	if frontend != "go" && frontend != "rust" {
		t.Fatal(frontend)
	}
	matching := os.Getenv("MATCHING_IMPL")
	if matching == "" {
		matching = "go"
	}
	if matching != "go" && matching != "rust" {
		t.Fatal(matching)
	}
	testWorkerLease(t, frontend, matching, true)
}

func testWorkerLease(t *testing.T, frontend, matching string, public bool) {
	t.Helper()
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("DBNAME") != "temporal_lease" {
		t.Fatal("requires disposable Actions PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	first := os.Getenv("INITIAL_HISTORY")
	second := map[string]string{"go": "rust", "rust": "go"}[first]
	if second == "" {
		t.Fatal(first)
	}
	ns := "lease-" + uuid.NewString()
	system := "go"
	if public && os.Getenv("WORKER_IMPL") != "" {
		system = os.Getenv("WORKER_IMPL")
	}
	if system != "go" && system != "rust" {
		t.Fatal(system)
	}
	env, err := serverEnvironment()
	must(err)
	if system == "rust" {
		env = append(env, "TEMPORAL_WORKER_BATCH_NAMESPACE="+ns, "TEMPORAL_WORKER_FRONTEND_URL=http://"+cluster.FrontendAddress)
	}
	c, err := cluster.Start(ctx, cluster.Config{
		Impl:     map[string]string{"frontend": frontend, "history": first, "matching": matching, "worker": system},
		Binaries: map[string]string{"go": os.Getenv("GO_SERVER"), "rust": os.Getenv("RUST_SERVER")},
		Env:      env, LogDir: os.Getenv("RESULTS"),
	})
	must(err)
	defer c.Kill()
	initial := c.PIDs()
	verify := func(owner string) {
		pids := c.PIDs()
		for _, service := range cluster.Services {
			pid := pids[service]
			kind := system
			if service == "history" {
				kind = owner
			} else if service == "frontend" {
				kind = frontend
			} else if service == "matching" {
				kind = matching
			}
			path, err := verifiedExecutable(pid, kind)
			must(err)
			cmd, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
			must(err)
			if !strings.Contains(string(cmd), "start\x00--service\x00"+service+"\x00") {
				t.Fatalf("wrong service for %s pid=%d", service, pid)
			}
			if (pid != initial[service]) != (service == "history" && owner == second) {
				t.Fatalf("unexpected replacement %s %d", service, pid)
			}
			t.Logf("%s pid=%d exe=%s", service, pid, path)
		}
	}
	verify(first)
	cli, err := client.DialContext(ctx, client.Options{HostPort: cluster.FrontendAddress, Namespace: ns})
	must(err)
	defer cli.Close()
	svc := cli.WorkflowService()
	_, err = svc.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	must(err)
	var id string
	for id == "" {
		res, err := svc.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: ns})
		if err == nil {
			id = res.GetNamespaceInfo().GetId()
		}
		must(ctx.Err())
		time.Sleep(200 * time.Millisecond)
	}
	automatic := os.Getenv("EVALS_SCENARIO") == "automatic_worker_lease"
	host, err := os.Hostname()
	must(err)
	if system == "rust" {
		host = fmt.Sprintf("rust-worker-%d", initial["worker"])
	}
	want := fmt.Sprintf("temporal-system@%s@%s", host, ns)
	if system == "rust" || automatic {
		ready, stop := context.WithTimeout(ctx, 60*time.Second)
		defer stop()
		for {
			res, err := svc.DescribeTaskQueue(ready, &wf.DescribeTaskQueueRequest{
				Namespace: ns, TaskQueue: &taskqueue.TaskQueue{Name: "temporal-sys-per-ns-tq"}, TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW,
			})
			must(err)
			pollers := res.GetPollers()
			if len(pollers) > 0 {
				if len(pollers) != 1 || pollers[0].GetIdentity() != want {
					t.Fatalf("unexpected system pollers %v", pollers)
				}
				t.Logf("verified system poller %s", want)
				break
			}
			must(ready.Err())
			time.Sleep(500 * time.Millisecond)
		}
	}
	key := uuid.NewString()
	var api wf.WorkflowServiceClient
	heartbeat := func(group string) *workerpb.WorkerHeartbeat {
		return &workerpb.WorkerHeartbeat{WorkerInstanceKey: uuid.NewString(), HostInfo: &workerpb.WorkerHostInfo{WorkerGroupingKey: group}}
	}
	send := func(beats ...*workerpb.WorkerHeartbeat) error {
		t.Helper()
		var target peer.Peer
		_, err := api.RecordWorkerHeartbeat(ctx, &wf.RecordWorkerHeartbeatRequest{Namespace: ns, Identity: "lease-probe", WorkerHeartbeat: beats}, grpc.Peer(&target))
		if target.Addr == nil || target.Addr.String() != cluster.FrontendAddress {
			t.Fatalf("wrong Frontend peer %v, error %v", target.Addr, err)
		}
		for _, hb := range beats {
			res, lookup := api.DescribeWorker(ctx, &wf.DescribeWorkerRequest{Namespace: ns, WorkerInstanceKey: hb.WorkerInstanceKey})
			must(lookup)
			if !proto.Equal(hb, res.GetWorkerInfo().GetWorkerHeartbeat()) {
				t.Fatal("Matching heartbeat mismatch")
			}
		}
		t.Logf("frontend=%s matching=%s peer=%s entries=%d status=%s", frontend, matching, target.Addr, len(beats), status.Code(err))
		return err
	}
	if public && !automatic {
		conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
		must(err)
		defer conn.Close()
		api = wf.NewWorkflowServiceClient(conn)
		must(send(heartbeat("")))
		err = send(heartbeat(key), heartbeat(uuid.NewString()))
		if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "worker heartbeats must have the same grouping key" {
			t.Fatalf("mixed grouping keys returned %v", err)
		}
		// Only the independently verified System Worker may have created a lease.
		list, err := svc.ListWorkers(ctx, &wf.ListWorkersRequest{Namespace: ns, IncludeSystemWorkers: true, PageSize: 100})
		must(err)
		allowed := ""
		for _, info := range list.GetWorkersInfo() {
			hb := info.GetWorkerHeartbeat()
			if hb.GetWorkerIdentity() == want && hb.GetHostInfo().GetProcessId() == fmt.Sprint(initial["worker"]) && hb.GetTaskQueue() == "temporal-sys-per-ns-tq" {
				allowed = uuid.MustParse(hb.HostInfo.WorkerGroupingKey).String()
			}
		}
		query := fmt.Sprintf("SELECT count(*) FROM current_chasm_executions WHERE namespace_id=uuid_send('%s'::uuid) AND archetype_id=%d AND business_id IS DISTINCT FROM NULLIF('%s','')", uuid.MustParse(id), farm.Fingerprint32([]byte("worker.group")), allowed)
		cmd := exec.CommandContext(ctx, "psql", "-XAtq", "-h", "127.0.0.1", "-U", "temporal", "-d", "temporal_lease", "-c", query)
		cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
		raw, err := cmd.Output()
		must(err)
		if strings.TrimSpace(string(raw)) != "0" {
			t.Fatal("legacy or invalid request created a durable group")
		}
	}
	beat := func(owner, key string) {
		t.Helper()
		if public {
			must(send(heartbeat(key), heartbeat(key)))
			return
		}
		conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
		must(err)
		defer conn.Close()
		var target peer.Peer
		reply, err := worker.NewWorkerServiceClient(conn).RecordHeartbeat(ctx, &worker.RecordHeartbeatRequest{
			NamespaceId: id, WorkerGroupingKey: key,
			FrontendRequest: &wf.RecordWorkerHeartbeatRequest{Namespace: ns, ResourceId: key, WorkerHeartbeat: []*workerpb.WorkerHeartbeat{{WorkerInstanceKey: owner}}},
		}, grpc.Peer(&target))
		must(err)
		if reply.GetFrontendResponse() == nil || target.Addr.String() != "127.0.0.1:7234" {
			t.Fatalf("unexpected heartbeat response %v", reply)
		}
		t.Logf("heartbeat owner=%s peer=%s", owner, target.Addr)
	}
	read := func(key string) lease { return readLease(t, ctx, id, key) }
	if automatic {
		desc, err := svc.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: ns})
		must(err)
		if !desc.GetNamespaceInfo().GetCapabilities().GetWorkerHeartbeats() {
			t.Fatal("heartbeat capability missing")
		}
		start := time.Now()
		var previous *workerpb.WorkerHeartbeat
		var original lease
		for time.Since(start) < 95*time.Second {
			list, err := svc.ListWorkers(ctx, &wf.ListWorkersRequest{Namespace: ns, IncludeSystemWorkers: true, PageSize: 100})
			must(err)
			for _, info := range list.GetWorkersInfo() {
				hb := info.GetWorkerHeartbeat()
				if hb.GetWorkerIdentity() != want {
					continue
				}
				group := hb.GetHostInfo().GetWorkerGroupingKey()
				if _, err := uuid.Parse(group); err != nil || hb.GetWorkerInstanceKey() == "" || hb.GetHostInfo().GetProcessId() != fmt.Sprint(initial["worker"]) || hb.GetTaskQueue() != "temporal-sys-per-ns-tq" || hb.GetStatus() != enums.WORKER_STATUS_RUNNING || hb.GetHeartbeatTime() == nil {
					t.Fatalf("invalid heartbeat for %s", want)
				}
				if previous != nil && proto.Equal(previous.GetHeartbeatTime(), hb.GetHeartbeatTime()) {
					continue
				}
				detail, err := svc.DescribeWorker(ctx, &wf.DescribeWorkerRequest{Namespace: ns, WorkerInstanceKey: hb.WorkerInstanceKey})
				must(err)
				if !proto.Equal(detail.GetWorkerInfo().GetWorkerHeartbeat(), hb) {
					t.Fatal("heartbeat readback mismatch")
				}
				t.Logf("automatic worker=%s elapsed=%v group=%s instance=%s", want, time.Since(start), group, hb.WorkerInstanceKey)
				time.Sleep(time.Second)
				state := read(uuid.MustParse(group).String())
				t.Logf("automatic lease %+v", state)
				if state.due.IsZero() {
					t.Fatal("inactive heartbeat lease")
				}
				if previous == nil {
					previous, original = hb, state
					continue
				}
				gap := hb.HeartbeatTime.AsTime().Sub(previous.HeartbeatTime.AsTime())
				if gap < 55*time.Second || gap > 65*time.Second || previous.HostInfo.WorkerGroupingKey != group || previous.WorkerInstanceKey != hb.WorkerInstanceKey || state.run == original.run {
					t.Fatalf("unexpected heartbeat recurrence %v", gap)
				}
				verify(first)
				stopping := time.Now()
				must(c.StopService("worker"))
				stopped := time.Now()
				checkPeers := func() {
					t.Helper()
					pids := c.PIDs()
					if len(pids) != 3 || pids["worker"] != 0 {
						t.Fatalf("unexpected services after stop %v", pids)
					}
					for service, pid := range pids {
						if initial[service] != pid {
							t.Fatalf("%s changed during Worker shutdown", service)
						}
					}
				}
				checkPeers()
				final, err := svc.DescribeWorker(ctx, &wf.DescribeWorkerRequest{Namespace: ns, WorkerInstanceKey: hb.WorkerInstanceKey})
				must(err)
				last := final.GetWorkerInfo().GetWorkerHeartbeat()
				at := last.GetHeartbeatTime().AsTime()
				persisted := read(group)
				t.Logf("shutdown status=%s stop=%v final delta=%v unchanged lease=%t", last.GetStatus(), stopped.Sub(stopping), at.Sub(stopping), persisted == state)
				if last.GetStatus() != enums.WORKER_STATUS_SHUTTING_DOWN || at.Before(stopping) || at.After(stopped) ||
					last.GetWorkerInstanceKey() != hb.WorkerInstanceKey || last.GetWorkerIdentity() != want || last.GetTaskQueue() != hb.TaskQueue ||
					last.GetHostInfo().GetProcessId() != hb.HostInfo.ProcessId || last.GetHostInfo().GetWorkerGroupingKey() != group || !proto.Equal(last.GetStartTime(), hb.GetStartTime()) {
					t.Fatal("missing or mismatched final Worker heartbeat")
				}
				if persisted != state || !stopped.Before(state.due) {
					t.Fatal("shutdown changed the active durable lease")
				}
				time.Sleep(time.Until(state.due))
				for {
					current := read(group)
					if current.run != state.run || time.Now().After(state.due.Add(30*time.Second)) {
						t.Fatal("lease did not expire in place after shutdown")
					}
					if current.due.IsZero() {
						break
					}
					if current != state {
						t.Fatal("lease was renewed after shutdown")
					}
					time.Sleep(300 * time.Millisecond)
				}
				checkPeers()
				t.Logf("shutdown expired in place run=%s", state.run)
				return
			}
			time.Sleep(time.Second)
		}
		t.Fatalf("missing automatic heartbeat pair for %s, first observed=%t", want, previous != nil)
	}
	beat(first, key)
	before := read(key)
	t.Logf("initial %+v", before)
	if left := time.Until(before.due); left < 25*time.Second || left > 36*time.Second {
		t.Fatal(left)
	}
	other := uuid.NewString()
	beat(first, other)
	independent := read(other)
	if independent.run == before.run || independent.due.IsZero() {
		t.Fatal("second group did not create a separate lease")
	}
	must(c.SwapHistory(ctx, second))
	verify(second)
	if read(key) != before {
		t.Fatal("lease changed across restart")
	}
	time.Sleep(4 * time.Second)
	beat(second, key)
	renewed := read(key)
	if read(other) != independent {
		t.Fatal("renewal affected the other group")
	}
	t.Logf("renewed %+v", renewed)
	if renewed.run != before.run || !renewed.due.After(before.due) || !time.Now().Before(before.due) {
		t.Fatal("renewal did not replace the live deadline")
	}
	time.Sleep(time.Until(before.due.Add(2 * time.Second)))
	if read(key) != renewed {
		t.Fatal("stale timer mutated renewed lease")
	}
	for {
		current := read(key)
		if current.run != renewed.run || time.Now().After(renewed.due.Add(30*time.Second)) {
			t.Fatal("lease did not expire in place")
		}
		if current.due.IsZero() {
			if time.Now().Before(renewed.due) {
				t.Fatal("early expiry")
			}
			break
		}
		must(ctx.Err())
		time.Sleep(300 * time.Millisecond)
	}
	beat(second, key)
	reused := read(key)
	if reused.run == renewed.run || !reused.due.After(time.Now()) {
		t.Fatal("closed run reused")
	}
	t.Logf("expired=%s new=%s", renewed.run, reused.run)
	verify(second)
}

type lease struct {
	run string
	due time.Time
}

func readLease(t *testing.T, ctx context.Context, id, key string) lease {
	t.Helper()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	query := fmt.Sprintf(`SELECT encode(c.run_id,'hex'), encode(n.metadata,'hex'), encode(n.data,'hex'), c.state, c.status
FROM current_chasm_executions c JOIN chasm_node_maps n USING (shard_id,namespace_id,run_id)
WHERE c.namespace_id=uuid_send('%s'::uuid) AND c.business_id='%s' AND c.archetype_id=%d AND n.workflow_id=c.business_id`, uuid.MustParse(id), key, farm.Fingerprint32([]byte("worker.group")))
	cmd := exec.CommandContext(ctx, "psql", "-XAtq", "-h", "127.0.0.1", "-U", "temporal", "-d", "temporal_lease", "-c", query)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	raw, err := cmd.Output()
	must(err)
	fields := strings.Split(strings.TrimSpace(string(raw)), "|")
	if len(fields) != 5 {
		t.Fatalf("expected one worker root, got %q", raw)
	}
	var meta pb.ChasmNodeMetadata
	var group worker.WorkerGroupState
	for i, msg := range []proto.Message{&meta, &group} {
		data, err := hex.DecodeString(fields[i+1])
		must(err)
		must(proto.Unmarshal(data, msg))
	}
	a := meta.GetComponentAttributes()
	if a.GetTypeId() != farm.Fingerprint32([]byte("worker.group")) {
		t.Fatal("wrong archetype")
	}
	state := lease{run: fields[0]}
	switch group.Status {
	case worker.WORKER_GROUP_STATUS_ACTIVE:
		if len(a.PureTasks) != 1 || a.PureTasks[0].TypeId != farm.Fingerprint32([]byte("worker.expiry")) || fields[3] != "2" || fields[4] != "1" {
			t.Fatalf("invalid active group %v %v", fields[3:], a)
		}
		state.due = a.PureTasks[0].ScheduledTime.AsTime()
	case worker.WORKER_GROUP_STATUS_INACTIVE:
		if len(a.PureTasks) != 0 || fields[3] != "3" || fields[4] != "2" {
			t.Fatalf("invalid inactive group %v %v", fields[3:], a)
		}
	default:
		t.Fatal(group.Status)
	}
	return state
}
