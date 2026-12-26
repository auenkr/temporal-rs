package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	admin "go.temporal.io/server/api/adminservice/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	queue "go.temporal.io/server/api/taskqueue/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func MatchingHosts(peer *cluster.Cluster, scenario string) Scenario {
	return Scenario{Name: scenario, Once: true, Run: func(ctx context.Context, e *Env) error {
		return e.matchingHosts(ctx, peer, scenario)
	}}
}

func (e *Env) matchingHosts(ctx context.Context, peer *cluster.Cluster, scenario string) error {
	arrivals := scenario == "matching_arrivals"
	const primary, second = "127.0.0.1:7235", "127.0.0.1:7335"
	ns, err := e.Client.WorkflowService().DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: e.Namespace})
	if err != nil {
		return err
	}
	id := ns.NamespaceInfo.Id
	front, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer front.Close()
	a := admin.NewAdminServiceClient(front)
	hosts := map[string]matching.MatchingServiceClient{}
	for _, addr := range []string{primary, second} {
		conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		hosts[addr] = matching.NewMatchingServiceClient(conn)
	}
	membership := func(count int32) error {
		return eventually(ctx, time.Minute, func() error {
			r, err := a.DescribeCluster(ctx, &admin.DescribeClusterRequest{})
			if err != nil {
				return err
			}
			for _, ring := range r.GetMembershipInfo().GetRings() {
				if ring.Role == "matching" && ring.MemberCount == count {
					fmt.Println("Matching members", ring.Members)
					return nil
				}
			}
			return fmt.Errorf("expected %d Matching hosts: %v", count, r.GetMembershipInfo())
		})
	}
	if err := membership(2); err != nil {
		return err
	}
	if err := e.Cluster.WaitHistoryMatching(ctx, 2); err != nil {
		return err
	}
	// List hashes the supplied root name verbatim. Ask both resolvers for
	// the actual default RoutingKey, then independently check local loads.
	route := func(name string, part int, kind enums.TaskQueueType) (string, error) {
		if part != 0 {
			name = fmt.Sprintf("/_sys/%s/%d", name, part)
		}
		key := fmt.Sprintf("%s:%s:%d", id, name, kind)
		var owner string
		for addr, svc := range hosts {
			r, err := svc.ListTaskQueuePartitions(ctx, &matching.ListTaskQueuePartitionsRequest{Namespace: e.Namespace, NamespaceId: id, TaskQueue: &tq.TaskQueue{Name: key}})
			if err != nil {
				return "", fmt.Errorf("%s: %w", addr, err)
			}
			parts := r.WorkflowTaskQueuePartitions
			if len(parts) != 4 || parts[0].Key != key || hosts[parts[0].OwnerHostName] == nil || owner != "" && owner != parts[0].OwnerHostName {
				return "", fmt.Errorf("%s resolver for %s disagrees with %q: %v", addr, key, owner, parts)
			}
			owner = parts[0].OwnerHostName
		}
		return owner, nil
	}
	var name string
	var owners [4]string
	if err := eventually(ctx, 45*time.Second, func() error {
		name = "hosts-" + uuid.NewString()
		for i := range owners {
			owners[i], err = route(name, i, enums.TASK_QUEUE_TYPE_WORKFLOW)
			if err != nil {
				return err
			}
		}
		if owners[0] != primary || owners[1] != second {
			return fmt.Errorf("waiting for split ownership: %v", owners)
		}
		return nil
	}); err != nil {
		return err
	}
	fmt.Println("split queue", name, owners)
	versions := &tq.TaskQueueVersionSelection{Unversioned: true}
	inspect := func(want int64) error {
		var backlog [4]int64
		for i, owner := range owners {
			p := &queue.TaskQueuePartition{TaskQueue: name, TaskQueueType: enums.TASK_QUEUE_TYPE_WORKFLOW, PartitionId: &queue.TaskQueuePartition_NormalPartitionId{NormalPartitionId: int32(i)}}
			if _, err := a.DescribeTaskQueuePartition(ctx, &admin.DescribeTaskQueuePartitionRequest{Namespace: e.Namespace, TaskQueuePartition: p, BuildIds: versions}); err != nil {
				return fmt.Errorf("frontend partition %d: %w", i, err)
			}
			for addr, svc := range hosts {
				r, err := svc.DescribeTaskQueuePartition(ctx, &matching.DescribeTaskQueuePartitionRequest{NamespaceId: id, TaskQueuePartition: p, Versions: versions, OnlyIfLoaded: true, ReportStats: true})
				if addr != owner && status.Code(err) == codes.FailedPrecondition {
					continue
				}
				if addr != owner || err != nil || r.VersionsInfoInternal[""] == nil {
					return fmt.Errorf("partition %d owner %s, host %s: %v %v", i, owner, addr, r, err)
				}
				backlog[i] = r.VersionsInfoInternal[""].GetPhysicalTaskQueueInfo().GetTaskQueueStats().GetApproximateBacklogCount()
			}
		}
		if want >= 0 && (backlog[0]+backlog[1]+backlog[2]+backlog[3] != want || want > 0 && (backlog[0] == 0 || backlog[1] == 0)) {
			return fmt.Errorf("expected %d tasks including root and child, got %v", want, backlog)
		}
		fmt.Println("verified local partitions", owners, "backlog", backlog)
		return nil
	}
	if err := inspect(0); err != nil {
		return err
	}
	const total = 48
	var runs []client.WorkflowRun
	submit := func(phase string) error {
		wid := uuid.NewString()
		if arrivals {
			wid = "arrival-" + phase + "-" + wid
		}
		run, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: wid, TaskQueue: name, WorkflowExecutionTimeout: 5 * time.Minute}, completeWorkflow, wid)
		if err != nil {
			return err
		}
		runs = append(runs, run)
		return nil
	}
	for range total {
		if err := submit("before"); err != nil {
			return err
		}
	}
	if err := eventually(ctx, 30*time.Second, func() error { return inspect(total) }); err != nil {
		return err
	}
	before, err := matchingRows(ctx, id, name, runs)
	if err != nil {
		return err
	}
	var polls []evictionPoll
	if scenario != "matching_hosts" {
		bounded, cancel := context.WithTimeout(ctx, 40*time.Second)
		defer cancel()
		for _, kind := range []enums.TaskQueueType{enums.TASK_QUEUE_TYPE_WORKFLOW, enums.TASK_QUEUE_TYPE_ACTIVITY, enums.TASK_QUEUE_TYPE_NEXUS} {
			probe := pollProbe{service: hosts[second], namespace: e.Namespace, ns: id, kind: kind}
			if err := eventually(bounded, 10*time.Second, func() error {
				probe.queue = &tq.TaskQueue{Name: "evict-" + uuid.NewString(), Kind: enums.TASK_QUEUE_KIND_NORMAL}
				owner, err := route(probe.queue.Name, 0, kind)
				if err != nil {
					return err
				}
				return equal("departing owner", owner, second)
			}); err != nil {
				return err
			}
			poll := evictionPoll{probe: probe, id: uuid.NewString(), worker: uuid.NewString()}
			poll.result, err = probe.start(bounded, poll.id, poll.worker)
			if err != nil {
				return fmt.Errorf("register %s on peer: %w", kind, err)
			}
			polls = append(polls, poll)
		}
		for _, poll := range polls {
			select {
			case err := <-poll.result:
				return fmt.Errorf("%s ended before SIGTERM: %v", poll.probe.kind, err)
			default:
			}
		}
		if arrivals {
			more, err := drainArrivals(bounded, peer, second, polls, submit)
			if err != nil {
				return err
			}
			polls = append(polls, more...)
		} else if err := peer.StopService("matching"); err != nil {
			return err
		}
		for _, poll := range polls {
			if err := awaitEmptyPoll(poll.result); err != nil {
				return fmt.Errorf("%s during eviction: %w", poll.probe.kind, err)
			}
		}
	} else {
		peer.Kill()
	}
	delete(hosts, second)
	if err := membership(1); err != nil {
		return err
	}
	if err := e.Cluster.WaitHistoryMatching(ctx, 1); err != nil {
		return err
	}
	for _, poll := range polls {
		probe := poll.probe
		if err := eventually(ctx, 30*time.Second, func() error {
			owner, err := route(probe.queue.Name, 0, probe.kind)
			if err != nil {
				return err
			}
			return equal("surviving owner", owner, primary)
		}); err != nil {
			return err
		}
		if err := poll.retry(ctx, hosts[primary]); err != nil {
			return fmt.Errorf("retry %s: %w", probe.kind, err)
		}
		fmt.Printf("%s %s %s -> %s: SIGTERM empty OK, retry registered and canceled OK\n", probe.kind, probe.queue.Name, second, primary)
	}
	if err := eventually(ctx, 30*time.Second, func() error {
		for i := range owners {
			owners[i], err = route(name, i, enums.TASK_QUEUE_TYPE_WORKFLOW)
			if err != nil {
				return err
			}
		}
		// Go can retain a zero estimate for newly acquired partitions.
		return inspect(-1)
	}); err != nil {
		return err
	}
	if arrivals {
		for range 8 {
			if err := submit("after"); err != nil {
				return err
			}
		}
	}
	if err := eventually(ctx, 30*time.Second, func() error {
		after, err := matchingRows(ctx, id, name, runs)
		if err != nil {
			return err
		}
		for _, row := range strings.Split(before, "\n") {
			if !strings.Contains("\n"+after+"\n", "\n"+row+"\n") {
				return fmt.Errorf("persisted backlog changed across takeover")
			}
		}
		return nil
	}); err != nil {
		return err
	}
	w := worker.New(e.Client, name, worker.Options{})
	w.RegisterWorkflow(completeWorkflow)
	if err := w.Start(); err != nil {
		return err
	}
	defer w.Stop()
	for _, run := range runs {
		if err := wantResult(ctx, run, "completed:"+run.GetID()); err != nil {
			return err
		}
		if err := e.wantEvents(ctx, run, enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, 1); err != nil {
			return err
		}
		if arrivals {
			if err := recordArrival(run.GetID(), run.GetRunID(), "delivered"); err != nil {
				return err
			}
		}
	}
	fmt.Println("delivered after owner loss", len(runs))
	return nil
}

// Read the exact persisted tasks, independent of the owner's checkpointed estimate.
func matchingRows(ctx context.Context, ns, name string, runs []client.WorkflowRun) (string, error) {
	rows, err := chainSQL(ctx, name, `SELECT encode(task_queue_id,'hex'),task_id,encode(data,'hex'),store FROM (
 SELECT task_queue_id,task_id,data,'priority' AS store FROM tasks UNION ALL
 SELECT task_queue_id,task_id,data,'fair' FROM tasks_v2
 ) t WHERE position(convert_to(:'wid','UTF8') IN task_queue_id)>0 ORDER BY 1,2;`)
	if err != nil {
		return "", err
	}
	pending := map[string]string{}
	for _, run := range runs {
		pending[run.GetID()] = run.GetRunID()
	}
	var counts [4]int
	keys := map[string]int{}
	for i := range counts {
		key := name
		if i > 0 {
			key = fmt.Sprintf("/_sys/%s/%d", name, i)
		}
		keys[strings.ReplaceAll(ns, "-", "")+hex.EncodeToString([]byte(key))+"01"] = i
	}
	for _, row := range strings.Split(rows, "\n") {
		fields := strings.Split(row, "|")
		part, ok := keys[fields[0]]
		if !ok || len(fields) != 4 {
			return "", fmt.Errorf("unexpected queue key %q", fields[0])
		}
		var task persistence.AllocatedTaskInfo
		data, err := hex.DecodeString(fields[2])
		if err != nil || proto.Unmarshal(data, &task) != nil || fmt.Sprint(task.TaskId) != fields[1] {
			return "", fmt.Errorf("invalid stored task %s", fields[1])
		}
		info := task.GetData()
		if info.GetNamespaceId() != ns || info.GetRunId() == "" || pending[info.WorkflowId] != info.RunId {
			return "", fmt.Errorf("wrong or duplicate task %v", info)
		}
		if strings.HasPrefix(info.WorkflowId, "arrival-") {
			if err := recordArrival(info.WorkflowId, info.RunId, fmt.Sprintf("stored\t%d\t%d\t%d", info.ScheduledEventId, part, task.TaskId)); err != nil {
				return "", err
			}
		}
		delete(pending, info.WorkflowId)
		counts[part]++
	}
	if len(pending) != 0 || counts[0] == 0 || counts[1] == 0 {
		return "", fmt.Errorf("missing %d tasks or no split delivery: %v", len(pending), counts)
	}
	fmt.Println("exact stored task identities by partition", counts)
	return rows, nil
}
