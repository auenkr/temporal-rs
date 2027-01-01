package scenarios

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"os"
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
		if scenario == "matching_cancel_fanout" || os.Getenv("MATCHING_SCALE_DOWN") == "true" {
			return e.matchingHosts(ctx, peer, false, "", "")
		}
		if scenario == "matching_eviction" {
			return e.matchingHosts(ctx, peer, true, "", "")
		}
		for cycle := 1; cycle <= 2; cycle++ {
			fmt.Println("Matching membership cycle", cycle, "peer", peer.PIDs())
			if err := e.matchingHosts(ctx, peer, false, "", ""); err != nil {
				return fmt.Errorf("cycle %d: %w", cycle, err)
			}
		}
		return e.matchingScheduleControl(ctx)
	}}
}

// Lose one poll response deliberately to separate a new schedule from an RPC retry.
func (e *Env) matchingScheduleControl(ctx context.Context) error {
	name := "hosts-timeout-" + uuid.NewString()
	wid := uuid.NewString()
	run, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID: wid, TaskQueue: name, WorkflowTaskTimeout: 2 * time.Second, WorkflowExecutionTimeout: time.Minute,
	}, completeWorkflow, wid)
	if err != nil {
		return err
	}
	task, err := e.Client.WorkflowService().PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{
		Namespace: e.Namespace, TaskQueue: &tq.TaskQueue{Name: name}, Identity: "lost-poll-control",
	})
	if err != nil || task.GetWorkflowExecution().GetRunId() != run.GetRunID() || task.GetAttempt() != 1 {
		return fmt.Errorf("control poll attempt %d: %v", task.GetAttempt(), err)
	}
	if err := eventually(ctx, 30*time.Second, func() error {
		return e.wantEvents(ctx, run, enums.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT, 1)
	}); err != nil {
		return err
	}
	if err := e.deliverMatchingRuns(ctx, name, []client.WorkflowRun{run}); err != nil {
		return err
	}
	if err := e.wantEvents(ctx, run, enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, 2); err != nil {
		return err
	}
	if e.drainPolls != nil {
		if err := e.drainPolls.check(run, 3, 6); err != nil {
			return err
		}
		fmt.Println("deliberately unanswered first poll verified receipts 3 and 6")
	}
	return e.wantEvents(ctx, run, enums.EVENT_TYPE_WORKFLOW_TASK_STARTED, 2)
}

func MatchingRawHosts(peer *cluster.Cluster) Scenario {
	return Scenario{Name: "matching_raw_hosts", Once: true, Run: func(ctx context.Context, e *Env) error {
		return pairedKeywordNamespaces(ctx, e, func(other *Env, alias string) error {
			return other.matchingHosts(ctx, peer, false, alias, "")
		})
	}}
}

func MatchingPollHosts(peer *cluster.Cluster, pair string) Scenario {
	return Scenario{Name: os.Getenv("EVALS_SCENARIO"), Once: true, Run: func(ctx context.Context, e *Env) error {
		if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" {
			return errors.New("poll metrics require isolated Actions storage")
		}
		measured, err := setupNamespace(ctx, e.Cluster, "metrics-"+uuid.NewString(), false)
		if err != nil {
			return err
		}
		defer measured.Close()
		return measured.matchingHosts(ctx, peer, false, "", pair)
	}}
}

func (e *Env) matchingHosts(ctx context.Context, peer *cluster.Cluster, graceful bool, rawAlias, pollPair string) error {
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
				if ring.Role == "matching" {
					fmt.Println("Frontend view", time.Now().UTC(), ring.Members, "want", count)
				}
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
	routeFor := func(namespace, id, name string, part int, kind enums.TaskQueueType) (string, error) {
		if part != 0 {
			name = fmt.Sprintf("/_sys/%s/%d", name, part)
		}
		key := fmt.Sprintf("%s:%s:%d", id, name, kind)
		var owner string
		for addr, svc := range hosts {
			r, err := svc.ListTaskQueuePartitions(ctx, &matching.ListTaskQueuePartitionsRequest{Namespace: namespace, NamespaceId: id, TaskQueue: &tq.TaskQueue{Name: key}})
			if err != nil {
				return "", fmt.Errorf("%s: %w", addr, err)
			}
			parts := r.WorkflowTaskQueuePartitions
			if len(parts) > 0 {
				fmt.Println("resolver view", time.Now().UTC(), addr, key, parts[0].OwnerHostName)
			}
			writes := 4
			if os.Getenv("MATCHING_CANCEL_ARRIVAL") == "true" || rawAlias != "" || pollPair != "" {
				writes = 1
			}
			if len(parts) != writes || parts[0].Key != key || hosts[parts[0].OwnerHostName] == nil || owner != "" && owner != parts[0].OwnerHostName {
				return "", fmt.Errorf("%s resolver for %s disagrees with %q: %v", addr, key, owner, parts)
			}
			owner = parts[0].OwnerHostName
		}
		return owner, nil
	}
	route := func(name string, part int, kind enums.TaskQueueType) (string, error) {
		return routeFor(e.Namespace, id, name, part, kind)
	}
	if os.Getenv("EVALS_SCENARIO") == "matching_cancel_fanout" {
		return e.cancelFanout(ctx, id, peer.PIDs()["matching"], hosts[primary], hosts[second], route)
	}
	if rawAlias != "" {
		return dispatchRawTasks(ctx, e, id, rawAlias, "Keyword01", hosts[primary], hosts[second], route)
	}
	if pollPair != "" {
		if os.Getenv("MATCHING_FORWARD_EXPIRY") == "true" {
			return e.forwardExpiry(ctx, id, pollPair, peer, hosts[primary], hosts[second], route, membership)
		}
		if os.Getenv("MATCHING_WORKFLOW_EXPIRY") == "true" {
			return e.workflowExpiry(ctx, id, pollPair, peer, hosts[second], hosts[primary], route, membership)
		}
		if os.Getenv("MATCHING_TASK_EXPIRY") == "true" {
			return e.matchingTaskExpiry(ctx, id, pollPair, peer, hosts[second], route, membership)
		}
		rootAddr, childAddr := primary, second
		survivor := "root"
		if drainingPollRoot() {
			rootAddr, childAddr = second, primary
			survivor = "child"
		}
		var name string
		checkOwners := func() error {
			for _, kind := range polledTypes {
				for part, want := range []string{rootAddr, childAddr} {
					got, err := route(name, part, kind)
					if err != nil {
						return err
					}
					if got != want {
						return fmt.Errorf("%s partition %d owner %s, want %s", kind, part, got, want)
					}
				}
			}
			return nil
		}
		if err := eventually(ctx, 45*time.Second, func() error {
			name = "pollmetrics" + strings.ReplaceAll(uuid.NewString(), "-", "")
			return checkOwners()
		}); err != nil {
			return err
		}
		client, err := newPollClient(e.Namespace, name)
		if err != nil {
			return err
		}
		defer client.conn.Close()
		for phase := range 4 {
			if phase%2 == 0 {
				for _, kind := range polledTypes {
					root := pollProbe{hosts[rootAddr], e.Namespace, id, client.queue(), kind}
					child := pollProbe{hosts[childAddr], e.Namespace, id, client.queue(), kind}
					child.queue.Name = "/_sys/" + name + "/1"
					if err := endForwardedPoll(ctx, root, child, phase+1, phase == 2); err != nil {
						return fmt.Errorf("%s phase %d %s: %w", pollPair, phase, kind, err)
					}
				}
			} else if err := client.forwardedRound(ctx, hosts[childAddr], id); err != nil {
				return fmt.Errorf("%s replacement phase %d: %w", pollPair, phase, err)
			}
			for _, role := range []string{"root", "child"} {
				if err := client.comparePollMetrics(ctx, pollPair, "go-go", role, phase); err != nil {
					return fmt.Errorf("%s %s phase %d: %w", pollPair, role, phase, err)
				}
			}
		}
		var early, direct *reconnectProbe
		var batch *reconnectBatch
		if drainingPollRoot() {
			early, err = e.prepareReconnect(ctx, routeFor, rootAddr, childAddr)
			if err != nil {
				return err
			}
			defer early.env.Close()
			if err := early.preload(ctx, hosts[rootAddr], hosts[childAddr]); err != nil {
				return fmt.Errorf("early queue preload: %w", err)
			}
			if os.Getenv("MATCHING_RECONNECT_BACKLOG") == "true" {
				batch, err = early.queueBatch(ctx)
				if err != nil {
					return err
				}
			}
			if os.Getenv("MATCHING_RECONNECT_DIRECT") == "true" {
				direct, err = e.prepareReconnect(ctx, routeFor, rootAddr, childAddr)
				if err != nil {
					return err
				}
				defer direct.env.Close()
				if err := direct.preload(ctx, hosts[rootAddr], hosts[childAddr]); err != nil {
					return fmt.Errorf("direct queue preload: %w", err)
				}
			}
		}
		// The primary's counters span the entire handover.
		previous := peer.PIDs()["matching"]
		var drainStart time.Time
		workers, err := client.drainPollPeer(ctx, peer, hosts[rootAddr], hosts[childAddr], id, &drainStart)
		if err != nil {
			return fmt.Errorf("%s graceful drain: %w", pollPair, err)
		}
		if err := membership(1); err != nil {
			return err
		}
		if err := e.Cluster.WaitHistoryMatching(ctx, 1); err != nil {
			return err
		}
		if err := client.comparePollMetrics(ctx, pollPair, "go-go", survivor, 4); err != nil {
			return fmt.Errorf("%s after drain: %w", pollPair, err)
		}
		for _, worker := range workers {
			probe := worker.root
			if drainingPollRoot() {
				probe = worker.child
			}
			if err := probe.shutdown(ctx, worker.identity, 0); err != nil {
				return fmt.Errorf("surviving %s retained %s poll: %w", survivor, probe.kind, err)
			}
		}
		next := cluster.Go
		if pollPair == "rust-go" {
			next = cluster.Rust
		}
		if batch != nil && batch.fair != nil && batch.fair.restore {
			// Read before the replacement can write anything. For this
			// comparison cover both same-language and both mixed restores.
			if err := batch.checkAck(ctx, "departed", 0, 1); err != nil {
				return err
			}
			if pollPair == "rust-rust" {
				next = cluster.Rust
			}
			fmt.Printf("counter restore pair=%s replacement=%s\n", pollPair, next)
		}
		rejoin := func(pid int) error {
			if err := peer.ReplaceMatchingPeer(next, pid); err != nil {
				return err
			}
			if err := membership(2); err != nil {
				return err
			}
			if err := e.Cluster.WaitHistoryMatching(ctx, 2); err != nil {
				return err
			}
			return eventually(ctx, 45*time.Second, checkOwners)
		}
		if batch != nil && batch.streaming() && batch.fair.eviction.late != nil {
			// Restore the original implementation first so the measured swap
			// occurs with both probes queued on that implementation.
			target := next
			next = strings.Split(pollPair, "-")[1]
			if os.Getenv("MATCHING_LIVE_ARRIVALS") == "true" {
				batch.fair.eviction.late.live = &liveArrivals{}
			}
			batch.fair.eviction.late.replace = func(ctx context.Context) error {
				pid := peer.PIDs()["matching"]
				fmt.Printf("late handover pair=%s from=%s to=%s pid=%d\n", pollPair, next, target, pid)
				if err := peer.StopService("matching"); err != nil {
					return err
				}
				if err := batch.checkAck(ctx, "late-stop", 0, 0); err != nil {
					return err
				}
				if err := membership(1); err != nil {
					return err
				}
				if err := e.Cluster.WaitHistoryMatching(ctx, 1); err != nil {
					return err
				}
				if live := batch.fair.eviction.late.live; live != nil {
					if err := live.barrier(ctx, batch.queue, "single"); err != nil {
						return err
					}
				}
				next = target
				if err := rejoin(pid); err != nil {
					return err
				}
				if err := eventually(ctx, 30*time.Second, batch.check); err != nil {
					return err
				}
				return batch.checkAck(ctx, "late-rejoin", 0, 0)
			}
		}
		if err := rejoin(previous); err != nil {
			return err
		}
		if batch != nil {
			if err := batch.drain(ctx, hosts[childAddr], pollPair); err != nil {
				return err
			}
			if err := eventually(ctx, 30*time.Second, func() error { return client.checkRootConnection(ctx) }); err != nil {
				return err
			}
		} else if drainingPollRoot() {
			if err := early.compareRoutes(ctx, direct, client, hosts[rootAddr], hosts[childAddr], pollPair, drainStart); err != nil {
				return err
			}
		}
		for _, worker := range workers {
			probe := worker.child
			if drainingPollRoot() {
				probe = worker.root
			}
			if err := probe.shutdown(ctx, worker.identity, 0); err != nil {
				return fmt.Errorf("replacement retained %s poll: %w", probe.kind, err)
			}
		}
		if err := client.forwardedRound(ctx, hosts[childAddr], id); err != nil {
			return fmt.Errorf("%s after rejoin: %w", pollPair, err)
		}
		for _, role := range []string{"root", "child"} {
			if err := client.comparePollMetrics(ctx, pollPair, "go-go", role, 5); err != nil {
				return fmt.Errorf("%s %s after rejoin: %w", pollPair, role, err)
			}
		}
		if batch != nil {
			pid := peer.PIDs()["matching"]
			if err := peer.StopService("matching"); err != nil {
				return err
			}
			if batch.cleanup != nil {
				if err := batch.checkFinalSQL(ctx, "stopped"); err != nil {
					return err
				}
			}
			if err := membership(1); err != nil {
				return err
			}
			if err := e.Cluster.WaitHistoryMatching(ctx, 1); err != nil {
				return err
			}
			if err := rejoin(pid); err != nil {
				return err
			}
			return batch.verifyRestart(ctx, hosts[rootAddr], pollPair)
		}
		return nil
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
	for range total {
		wid := uuid.NewString()
		run, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: wid, TaskQueue: name, WorkflowExecutionTimeout: 5 * time.Minute}, completeWorkflow, wid)
		if err != nil {
			return err
		}
		runs = append(runs, run)
	}
	// Capture the dispatch window before checking the approximate estimate.
	// A row already observed here must survive every later snapshot.
	seen := make(map[string]string)
	if _, err := matchingRows(ctx, id, name, runs, seen); err != nil && !errors.Is(err, errPendingDispatch) {
		return err
	}
	if err := eventually(ctx, 30*time.Second, func() error { return inspect(total) }); err != nil {
		return err
	}
	before, err := awaitMatchingRows(ctx, id, name, runs, seen)
	if err != nil {
		return err
	}
	if os.Getenv("MATCHING_SCALE_DOWN") == "true" {
		var failover func(*matching.PollWorkflowTaskQueueRequest) error
		if os.Getenv("MATCHING_SCALE_CRASH") == "true" {
			failover = func(req *matching.PollWorkflowTaskQueueRequest) error {
				pid, err := peer.CrashCanaryService("matching")
				if err != nil {
					return err
				}
				bounded, cancel := context.WithTimeout(ctx, 5*time.Second)
				defer cancel()
				if _, err := hosts[second].PollWorkflowTaskQueue(bounded, req); status.Code(err) != codes.Unavailable {
					return fmt.Errorf("poll after SIGKILL of %d expected Unavailable: %v", pid, err)
				}
				fmt.Println("SIGKILL during drain", pid, "poll unavailable", req.PollerId)
				delete(hosts, second)
				if err := membership(1); err != nil {
					return err
				}
				if err := e.Cluster.WaitHistoryMatching(ctx, 1); err != nil {
					return err
				}
				return eventually(ctx, 30*time.Second, func() error {
					for i := range owners {
						addr, err := route(name, i, enums.TASK_QUEUE_TYPE_WORKFLOW)
						if err != nil || addr != primary {
							return fmt.Errorf("partition %d expected survivor, got %q: %v", i, addr, err)
						}
						owners[i] = addr
					}
					return nil
				})
			}
		}
		return e.scaleDown(ctx, id, name, hosts, &owners, runs, before, failover)
	}
	split := owners
	peerClient := hosts[second]
	lost := time.Now()
	var polls []evictionPoll
	var workers []*repollWorker
	if graceful && os.Getenv("MATCHING_SDK_REPOLL") == "true" {
		for index := 1; index <= 4; index++ {
			probe, err := e.startRepoll(ctx, index, route, second)
			if err != nil {
				return err
			}
			defer probe.stop()
			workers = append(workers, probe)
		}
	}
	if graceful {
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
		if err := peer.StopService("matching"); err != nil {
			return err
		}
		for _, poll := range polls {
			if err := awaitEmptyPoll(poll.result); err != nil {
				return fmt.Errorf("%s during eviction: %w", poll.probe.kind, err)
			}
		}
	} else if err := peer.CrashService("matching"); err != nil {
		return err
	}
	delete(hosts, second)
	observe := func(phase string) {
		owner, err := route(name, 1, enums.TASK_QUEUE_TYPE_WORKFLOW)
		fmt.Println(phase, time.Now().UTC(), "child resolver", owner, err)
	}
	observe("immediately after loss")
	if err := membership(1); err != nil {
		return err
	}
	if err := e.Cluster.WaitHistoryMatching(ctx, 1); err != nil {
		return err
	}
	for _, probe := range workers {
		if err := probe.deliver(ctx, "survivor"); err != nil {
			return err
		}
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
	fmt.Println("loss converged", name, time.Since(lost))
	after, err := matchingRows(ctx, id, name, runs, nil)
	if err != nil {
		return err
	}
	if before != after {
		return fmt.Errorf("persisted backlog changed across takeover")
	}
	if graceful {
		return e.deliverMatchingRuns(ctx, name, runs)
	}
	if err := e.deliverMatchingRuns(ctx, name, runs); err != nil {
		return err
	}
	joined := time.Now()
	if err := peer.RejoinMatchingPeer(); err != nil {
		return err
	}
	fmt.Println("peer restarting", time.Now().UTC(), peer.PIDs())
	observe("immediately after launch")
	var transition []client.WorkflowRun
	start := func(phase string) error {
		for range 12 {
			wid := uuid.NewString()
			run, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: wid, TaskQueue: name, WorkflowExecutionTimeout: 5 * time.Minute}, completeWorkflow, wid)
			if err != nil {
				return err
			}
			transition = append(transition, run)
			fmt.Println(phase, time.Now().UTC(), name, wid, run.GetRunID())
		}
		return nil
	}
	if err := start("during rejoin"); err != nil {
		return err
	}
	observe("after transition starts")
	hosts[second] = peerClient
	if err := membership(2); err != nil {
		return err
	}
	if err := e.Cluster.WaitHistoryMatching(ctx, 2); err != nil {
		return err
	}
	owners = split
	if err := eventually(ctx, 30*time.Second, func() error {
		for i, want := range split {
			got, err := route(name, i, enums.TASK_QUEUE_TYPE_WORKFLOW)
			if err != nil || got != want {
				return fmt.Errorf("rejoin partition %d expected %s got %s: %v", i, want, got, err)
			}
		}
		err := inspect(-1)
		if err != nil {
			fmt.Println("rejoin local view", err)
		}
		return err
	}); err != nil {
		return err
	}
	fmt.Println("rejoin converged", name, time.Since(joined))
	if err := start("after rejoin"); err != nil {
		return err
	}
	if err := inspect(-1); err != nil {
		return err
	}
	if err := e.deliverMatchingRuns(ctx, name, transition); err != nil {
		return err
	}
	// A refreshed resolver does not imply that History's cached connection
	// has recovered. Use a fresh queue whose every write targets the peer.
	// Keep the transition traffic above outside this readiness barrier.
	for attempt := 0; attempt < 256; attempt++ {
		probe := "peer-ready-" + uuid.NewString()
		allPeer := true
		for i := range owners {
			got, err := route(probe, i, enums.TASK_QUEUE_TYPE_WORKFLOW)
			if err != nil {
				return err
			}
			if got != second {
				allPeer = false
				break
			}
		}
		if !allPeer {
			continue
		}
		wid := uuid.NewString()
		run, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: wid, TaskQueue: probe, WorkflowExecutionTimeout: time.Minute}, completeWorkflow, wid)
		if err != nil {
			return err
		}
		if err := e.deliverMatchingRuns(ctx, probe, []client.WorkflowRun{run}); err != nil {
			return err
		}
		fmt.Println("peer dispatch confirmed", name, time.Since(joined))
		return nil
	}
	return fmt.Errorf("no all-peer queue found for readiness probe")
}

func (e *Env) deliverMatchingRuns(ctx context.Context, name string, runs []client.WorkflowRun) error {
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
		events := e.Client.GetWorkflowHistory(ctx, run.GetID(), run.GetRunID(), false, enums.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
		for events.HasNext() {
			ev, err := events.Next()
			if err != nil {
				return err
			}
			switch ev.EventType {
			case enums.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, enums.EVENT_TYPE_WORKFLOW_TASK_STARTED, enums.EVENT_TYPE_WORKFLOW_TASK_TIMED_OUT, enums.EVENT_TYPE_WORKFLOW_TASK_FAILED, enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED:
				fmt.Println("dispatch history", dispatchKey(run.GetID()), dispatchKey(run.GetRunID()), ev.EventId, ev.EventType, ev.GetWorkflowTaskScheduledEventAttributes().GetAttempt(), ev.GetWorkflowTaskStartedEventAttributes().GetScheduledEventId(), ev.GetWorkflowTaskTimedOutEventAttributes().GetScheduledEventId(), ev.GetWorkflowTaskCompletedEventAttributes().GetScheduledEventId())
			}
		}
		if err := e.wantEvents(ctx, run, enums.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, 1); err != nil {
			return err
		}
	}
	fmt.Println("delivered", name, len(runs))
	return nil
}

var errPendingDispatch = errors.New("pending Matching dispatch")

// Only the pre-crash barrier can wait for incomplete dispatch. A malformed,
// duplicated, changed or disappearing task fails on the first observation.
func awaitMatchingRows(ctx context.Context, ns, name string, runs []client.WorkflowRun, seen map[string]string) (string, error) {
	bounded, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for {
		rows, err := matchingRows(bounded, ns, name, runs, seen)
		if !errors.Is(err, errPendingDispatch) {
			return rows, err
		}
		select {
		case <-bounded.Done():
			return "", fmt.Errorf("%w: %v", bounded.Err(), err)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// Read the exact persisted tasks, independent of the owner's checkpointed estimate.
func matchingRows(ctx context.Context, ns, name string, runs []client.WorkflowRun, seen map[string]string) (string, error) {
	return matchingRowsForLayout(ctx, ns, name, runs, seen, false)
}

func matchingTaskRows(ctx context.Context, name string) (string, error) {
	return chainSQL(ctx, name, `SELECT encode(task_queue_id,'hex'),task_id,encode(data,'hex'),store FROM (
 SELECT task_queue_id,task_id,data,'priority' AS store FROM tasks UNION ALL
 SELECT task_queue_id,task_id,data,'fair' FROM tasks_v2
 ) t WHERE position(convert_to(:'wid','UTF8') IN task_queue_id)>0 ORDER BY 1,2;`)
}

func matchingRowsForLayout(ctx context.Context, ns, name string, runs []client.WorkflowRun, seen map[string]string, rootOnly bool) (string, error) {
	rows, err := matchingTaskRows(ctx, name)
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
		if rows == "" {
			break
		}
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
		if seen != nil {
			if old, ok := seen[info.WorkflowId]; ok && old != row {
				return "", fmt.Errorf("stored task changed for %s", dispatchKey(info.WorkflowId))
			} else if !ok {
				fmt.Println("stored task", dispatchKey(info.WorkflowId), dispatchKey(info.RunId), part, fields[1], fields[3])
				seen[info.WorkflowId] = row
			}
		}
		delete(pending, info.WorkflowId)
		counts[part]++
	}
	if len(pending) != 0 && seen != nil {
		for wid, run := range pending {
			if _, ok := seen[wid]; ok {
				return "", fmt.Errorf("stored task disappeared for %s", dispatchKey(wid))
			}
			fmt.Println("pending task", dispatchKey(wid), dispatchKey(run))
		}
		fmt.Println("incomplete SQL snapshot", counts, "missing", len(pending))
		return "", fmt.Errorf("%w: missing %d tasks: %v", errPendingDispatch, len(pending), counts)
	}
	if rootOnly {
		if len(pending) != 0 || counts[0] != len(runs) {
			return "", fmt.Errorf("expected %d root tasks, got %v", len(runs), counts)
		}
	} else if len(pending) != 0 || counts[0] == 0 || counts[1] == 0 {
		return "", fmt.Errorf("missing %d tasks or no split delivery: %v", len(pending), counts)
	}
	fmt.Println("exact stored task identities by partition", counts)
	return rows, nil
}

func dispatchKey(value string) string {
	h := fnv.New64a()
	h.Write([]byte(value))
	return fmt.Sprintf("%x", h.Sum64())
}
