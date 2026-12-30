package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	admin "go.temporal.io/server/api/adminservice/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	primaryMatching = "127.0.0.1:7235" // survives when there are two hosts
	secondMatching  = "127.0.0.1:7335"
	forwardTimeout  = 40 * time.Second
	forwardChild    = 1
)

// forwardedStart is a start whose reply is lost on the way to a poll of a child partition.
type forwardedStart struct {
	*lostStart
	lost string // The partition whose host is killed: root, child or both.

	root, child string // hosts
	original    chan pollResult
	outcome     string // of the first poll, if its host survives
}

type pollResult struct {
	task *polled
	err  error
}

func (c *forwardedStart) name() string { return "lost-" + c.lost + "-" + c.lostStart.name() }

// wantedForwardedStarts is like wantedStarts. A root that survives has finished with the task if only
// its own reply was lost. If its call to History was cut off, it still has the task.
func (c *forwardedStart) wantedStarts() []string {
	starts := []string{"before OK"}
	again := c.stored && (c.lost != "child" || c.point == historyReply) ||
		!c.stored && c.point == historyReply && c.kind != "workflow"
	if again {
		starts = append(starts, "after AlreadyExists")
	}
	if c.kind != "once" {
		starts = append(starts, "after OK")
	}
	return starts
}

// TestMatchingForwardedStartLoss is like TestMatchingStartLoss, for polls that partition 1 forwards to
// the root. Without SURVIVOR one host has both partitions. Otherwise SURVIVOR has one of them and
// VICTIM the other.
func TestMatchingForwardedStartLoss(t *testing.T) {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("DBNAME") != "matching_start_loss" || os.Getenv("SQL_HOST") != "127.0.0.1" {
		t.Fatal("requires disposable Actions database")
	}
	victim, successor, survivor := os.Getenv("VICTIM"), os.Getenv("SUCCESSOR"), os.Getenv("SURVIVOR")
	pair := survivor != "none"
	ctx, cancel := context.WithTimeout(t.Context(), 9*time.Minute)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	relay := &relays{points: map[string]string{}, held: map[string]chan struct{}{}, calls: map[string][]string{}, crashed: make(chan struct{})}
	for _, port := range []string{"7234", "7235", "7335"} {
		stop, err := relay.serve("127.0.0.1:1"+port, "127.0.0.1:"+port)
		check(err)
		defer stop()
	}
	environment, err := serverEnvironment()
	check(err)
	impl := map[string]string{"matching": cluster.Go, "worker": cluster.Go, "frontend": cluster.Go, "history": cluster.Go}
	binaries := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	servers, err := cluster.Start(ctx, cluster.Config{Binaries: binaries, Impl: impl, Env: environment, LogDir: os.Getenv("RESULTS")})
	check(err)
	defer servers.Kill()
	original := servers.PIDs()

	dial := func(address string) *grpc.ClientConn {
		t.Helper()
		conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
		check(err)
		t.Cleanup(func() { _ = conn.Close() })
		return conn
	}
	front := dial(cluster.FrontendAddress)
	connections := map[string]*grpc.ClientConn{primaryMatching: dial(primaryMatching)}
	hosts := map[string]matching.MatchingServiceClient{primaryMatching: matching.NewMatchingServiceClient(connections[primaryMatching])}
	crashed := primaryMatching
	var peer *cluster.Cluster
	defer func() {
		if peer != nil {
			peer.Kill()
		}
	}()
	runs := func(service *cluster.Cluster, impl string) {
		t.Helper()
		pid := service.PIDs()["matching"]
		actual, err := os.Stat(fmt.Sprintf("/proc/%d/exe", pid))
		check(err)
		expected, err := os.Stat(binaries[impl])
		check(err)
		if !os.SameFile(actual, expected) {
			t.Fatalf("Matching %d is not %s", pid, impl)
		}
	}
	serving := func(ctx context.Context, address string) error {
		for {
			response, err := healthpb.NewHealthClient(connections[address]).Check(ctx, &healthpb.HealthCheckRequest{Service: "temporal.api.workflowservice.v1.MatchingService"})
			if err == nil && response.Status == healthpb.HealthCheckResponse_SERVING {
				return nil
			}
			if ctx.Err() != nil {
				return fmt.Errorf("%s not serving: %w", address, errors.Join(ctx.Err(), err))
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	if pair {
		check(servers.SwapMatching(ctx, survivor))
		peer, err = servers.StartMatchingPeer(victim)
		check(err)
		runs(servers, survivor)
		runs(peer, victim)
		crashed = secondMatching
		connections[secondMatching] = dial(secondMatching)
		hosts[secondMatching] = matching.NewMatchingServiceClient(connections[secondMatching])
		check(serving(ctx, secondMatching))
	} else {
		check(servers.SwapMatching(ctx, victim))
	}

	l := &lossTest{
		frontend: wf.NewWorkflowServiceClient(front), namespace: "start-loss-" + uuid.NewString(), timeout: forwardTimeout,
		polls: map[string]func(context.Context) (*polled, error){},
	}
	_, err = l.frontend.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{Namespace: l.namespace, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	check(err)
	setup, stop := context.WithTimeout(ctx, 3*time.Minute)
	defer stop()
	retry := func(what string, f func() error) {
		t.Helper()
		for {
			err := f()
			if err == nil {
				return
			}
			if setup.Err() != nil {
				t.Fatalf("%s: %v", what, err)
			}
			time.Sleep(300 * time.Millisecond)
		}
	}
	retry("membership", func() error {
		response, err := admin.NewAdminServiceClient(front).DescribeCluster(setup, &admin.DescribeClusterRequest{})
		if err != nil {
			return err
		}
		for _, ring := range response.GetMembershipInfo().GetRings() {
			if ring.Role == "matching" && int(ring.MemberCount) == len(hosts) {
				return nil
			}
		}
		return fmt.Errorf("the Frontend sees %v", response.GetMembershipInfo().GetRings())
	})
	check(servers.WaitHistoryMatching(setup, len(hosts)))
	namespaceID := ""
	retry("namespace", func() error {
		response, err := l.frontend.DescribeNamespace(setup, &wf.DescribeNamespaceRequest{Namespace: l.namespace})
		if err != nil {
			return err
		}
		namespaceID = response.NamespaceInfo.Id
		_, err = l.frontend.DescribeTaskQueue(setup, &wf.DescribeTaskQueueRequest{Namespace: l.namespace, TaskQueue: normalQueue("probe"), TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW})
		return err
	})
	// owner asks each host for the owner of a partition. The response has the owner of the given key.
	owner := func(ctx context.Context, queue string, partition int, activity bool) (string, error) {
		if partition != 0 {
			queue = fmt.Sprintf("/_sys/%s/%d", queue, partition)
		}
		kind := enumspb.TASK_QUEUE_TYPE_WORKFLOW
		if activity {
			kind = enumspb.TASK_QUEUE_TYPE_ACTIVITY
		}
		key := fmt.Sprintf("%s:%s:%d", namespaceID, queue, kind)
		found := ""
		for address, host := range hosts {
			response, err := host.ListTaskQueuePartitions(ctx, &matching.ListTaskQueuePartitionsRequest{Namespace: l.namespace, NamespaceId: namespaceID, TaskQueue: normalQueue(key)})
			if err != nil {
				return "", err
			}
			parts := response.WorkflowTaskQueuePartitions
			if len(parts) == 0 || parts[0].Key != key || hosts[parts[0].OwnerHostName] == nil || found != "" && found != parts[0].OwnerHostName {
				return "", fmt.Errorf("%s says %v owns %s, not %q", address, parts, key, found)
			}
			found = parts[0].OwnerHostName
		}
		return found, nil
	}

	type place struct {
		lost        string
		root, child string
		points      []string
	}
	places := []place{{"both", primaryMatching, primaryMatching, []string{historyReply, forwardReply, pollReply}}}
	if pair {
		places = []place{
			{"root", secondMatching, primaryMatching, []string{historyReply, forwardReply}},
			{"child", primaryMatching, secondMatching, []string{historyReply, forwardReply, pollReply}},
		}
	}
	var all []*lostStart
	var cases, stored, waiting, urgent []*forwardedStart
	for _, p := range places {
		for _, kind := range []string{"workflow", "retry", "once"} {
			for _, isStored := range []bool{true, false} {
				for _, point := range p.points {
					c := &forwardedStart{
						lostStart: &lostStart{kind: kind, stored: isStored, point: point, driver: fmt.Sprintf("driver-%d", len(cases))},
						lost:      p.lost, root: p.root, child: p.child, original: make(chan pollResult, 1),
					}
					cases, all = append(cases, c), append(all, c.lostStart)
					switch {
					case isStored:
						stored = append(stored, c)
					case point == historyReply:
						urgent = append(urgent, c)
					default:
						waiting = append(waiting, c)
					}
				}
			}
		}
	}
	base := func(cases []*forwardedStart) []*lostStart {
		var starts []*lostStart
		for _, c := range cases {
			starts = append(starts, c.lostStart)
		}
		return starts
	}
	byStart := map[*lostStart]*forwardedStart{}
	for _, c := range cases {
		byStart[c.lostStart] = c
	}
	// Choose names whose partitions are on the wanted hosts.
	each(t, all, func(start *lostStart) error {
		c := byStart[start]
		for attempt := 0; ; attempt++ {
			queue := fmt.Sprintf("loss-%s-n%dn", c.name(), attempt)
			root, err := owner(setup, queue, 0, c.kind != "workflow")
			child := ""
			if err == nil {
				child, err = owner(setup, queue, forwardChild, c.kind != "workflow")
			}
			if err == nil && root == c.root && child == c.child {
				c.queue = queue
				return nil
			}
			if setup.Err() != nil {
				return fmt.Errorf("%s: no queue with this placement: %w", c.name(), errors.Join(setup.Err(), err))
			}
			if err != nil {
				time.Sleep(300 * time.Millisecond)
			}
		}
	})
	// direct polls the child partition on its host.
	direct := func(ctx context.Context, c *forwardedStart) (*polled, error) {
		partition := normalQueue(fmt.Sprintf("/_sys/%s/%d", c.queue, forwardChild))
		var got polled
		if c.kind == "workflow" {
			response, err := hosts[c.child].PollWorkflowTaskQueue(ctx, &matching.PollWorkflowTaskQueueRequest{
				NamespaceId: namespaceID, PollerId: uuid.NewString(),
				PollRequest: &wf.PollWorkflowTaskQueueRequest{Namespace: l.namespace, TaskQueue: partition, Identity: "start-loss"},
			})
			if err != nil {
				return nil, err
			}
			got = polled{response.TaskToken, response.GetWorkflowExecution().GetWorkflowId(), response.Attempt}
		} else {
			response, err := hosts[c.child].PollActivityTaskQueue(ctx, &matching.PollActivityTaskQueueRequest{
				NamespaceId: namespaceID, PollerId: uuid.NewString(),
				PollRequest: &wf.PollActivityTaskQueueRequest{Namespace: l.namespace, TaskQueue: partition, Identity: "start-loss"},
			})
			if err != nil {
				return nil, err
			}
			got = polled{response.TaskToken, response.GetWorkflowExecution().GetWorkflowId(), response.Attempt}
		}
		if len(got.token) == 0 {
			return nil, nil
		}
		return &got, nil
	}
	relay.lock.Lock()
	for _, c := range cases {
		relay.points[c.queue], relay.held[c.queue] = c.point, make(chan struct{})
	}
	relay.lock.Unlock()

	each(t, all, func(c *lostStart) error {
		if c.kind != "workflow" {
			if err := l.start(setup, c); err != nil {
				return err
			}
			task, err := l.await(setup, c.driver, false)
			if err != nil {
				return err
			}
			c.token = task.token
		}
		if !c.stored {
			return nil
		}
		if err := l.trigger(setup, c); err != nil {
			return err
		}
		return l.ready(setup, c)
	})
	poll := func(c *forwardedStart) {
		go func() {
			task, err := direct(ctx, c)
			c.original <- pollResult{task, err}
		}()
	}
	unstored := slices.Concat(waiting, urgent)
	for _, c := range unstored {
		poll(c)
	}
	retry("forwarded polls", func() error {
		relay.lock.Lock()
		defer relay.lock.Unlock()
		for _, c := range unstored {
			if relay.arrived[c.queue] == 0 {
				return fmt.Errorf("%s: the poll was not forwarded", c.name())
			}
		}
		return nil
	})
	time.Sleep(time.Second) // The root has to register the polls that have arrived.
	for _, c := range stored {
		poll(c)
	}
	check(relay.waitHeld(setup, base(stored)))
	each(t, base(waiting), func(c *lostStart) error { return l.trigger(setup, c) })
	check(relay.waitHeld(setup, base(waiting)))
	each(t, base(urgent), func(c *lostStart) error { return l.trigger(setup, c) })
	check(relay.waitHeld(setup, base(urgent)))

	relay.lock.Lock()
	relay.crashing = true
	relay.lock.Unlock()
	previous := servers.PIDs()["matching"]
	if pair {
		previous = peer.PIDs()["matching"]
		check(peer.CrashService("matching"))
	} else {
		check(servers.CrashService("matching"))
	}
	crash := time.Now()
	close(relay.crashed)
	// A poll only goes on if the host of the child survives.
	for _, c := range cases {
		if c.lost == "root" {
			continue
		}
		select {
		case result := <-c.original:
			if result.task != nil || result.err == nil {
				t.Errorf("%s: the lost poll returned %v, %v", c.name(), result.task, result.err)
			}
		case <-time.After(5 * time.Second):
			t.Errorf("%s: the lost poll goes on", c.name())
		}
	}
	for _, c := range cases {
		check(l.recorded(ctx, c.lostStart))
		if c.root != crashed {
			continue
		}
		rows, err := storedTasks(ctx, c.queue)
		check(err)
		want := "0"
		if c.stored {
			want = "1"
		}
		if rows != want {
			t.Errorf("%s: %s stored tasks after the crash, want %s", c.name(), rows, want)
		}
	}
	if pair {
		logs := filepath.Join(os.Getenv("RESULTS"), "peer")
		check(os.Rename(logs, logs+"-victim"))
		peer, err = servers.StartMatchingPeer(successor)
		check(err)
		runs(peer, successor)
	} else {
		check(servers.StartMatchingReplacement(ctx, successor, previous))
	}
	recovery, end := context.WithTimeout(ctx, 2*time.Minute)
	defer end()
	check(serving(recovery, crashed))
	t.Logf("%s to %s, survivor %s: serves after %v", victim, successor, survivor, time.Since(crash))

	settled := make(chan struct{})
	for _, c := range cases {
		activity := c.kind != "workflow"
		l.polls[c.queue] = func(ctx context.Context) (*polled, error) {
			// A surviving child forwards each poll only once. After an error it keeps the poll to
			// itself until the poll expires, so another worker has to come when there is a root.
			if c.lost == "root" {
				select {
				case <-settled:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			// A host that is not the owner now could keep a second instance of the partition.
			if at, err := owner(ctx, c.queue, forwardChild, activity); err != nil || at != c.child {
				return nil, fmt.Errorf("the child is at %s: %v", at, err)
			}
			return direct(ctx, c)
		}
	}
	// Ownership returns while the other workers already try.
	var ready time.Time
	go func() {
		defer close(settled)
		for recovery.Err() == nil {
			ok := true
			for _, c := range cases {
				root, err := owner(recovery, c.queue, 0, c.kind != "workflow")
				if err != nil || root != c.root {
					ok = false
					break
				}
				child, err := owner(recovery, c.queue, forwardChild, c.kind != "workflow")
				if err != nil || child != c.child {
					ok = false
					break
				}
			}
			if ok {
				break
			}
			time.Sleep(200 * time.Millisecond)
		}
		ready = time.Now()
	}()
	arrivals, failures := map[*lostStart]time.Time{}, map[*lostStart]error{}
	var lock sync.Mutex
	each(t, all, func(c *lostStart) error {
		arrived, err := l.recover(recovery, c)
		lock.Lock()
		defer lock.Unlock()
		arrivals[c], failures[c] = arrived, err
		return nil
	})
	<-settled
	t.Logf("%s to %s, survivor %s: owners settled after %v", victim, successor, survivor, ready.Sub(crash))
	relay.lock.Lock()
	defer relay.lock.Unlock()
	for _, problem := range relay.problems {
		t.Error(problem)
	}
	for _, c := range cases {
		name := c.name()
		if err := failures[c.lostStart]; err != nil {
			t.Errorf("%s: %v", name, err)
		}
		if margin := c.started.Add(l.timeout).Sub(ready); margin < 5*time.Second {
			t.Errorf("%s: owners settled only %v before the timeout", name, margin)
		}
		delay := arrivals[c.lostStart].Sub(c.started)
		if delay < l.timeout-500*time.Millisecond || delay > l.timeout+15*time.Second {
			t.Errorf("%s: recovered %v after the lost start", name, delay)
		}
		events, err := l.events(ctx, c.lostStart)
		check(err)
		if want := wantedEvents(c.kind); events != want {
			t.Errorf("%s: events\n%s\nwant\n%s", name, events, want)
		}
		var starts []string
		for _, call := range relay.calls[c.queue] {
			if fields := strings.Fields(call); strings.HasPrefix(fields[1], "Record") {
				starts = append(starts, fields[0]+" "+fields[2])
			}
		}
		if want := c.wantedStarts(); !slices.Equal(starts, want) {
			t.Errorf("%s: History answered %v, want %v", name, starts, want)
		}
		if c.lost == "root" {
			select {
			case result := <-c.original:
				c.outcome = fmt.Sprintf("original poll ended with %v, %v", result.task, result.err)
				t.Errorf("%s: %s", name, c.outcome)
			default:
				c.outcome = "original poll still waits"
			}
		}
		// The poll that had the task ended, and so did the call of History that brought it.
		if c.lost == "child" && !c.stored && c.point == historyReply {
			if !slices.ContainsFunc(relay.calls[c.queue], func(call string) bool {
				return strings.HasPrefix(call, "after Add") && strings.Contains(call, " Canceled ")
			}) {
				t.Errorf("%s: History did not get Canceled for the lost task", name)
			}
		}
		t.Logf("RESULT %s-%s-%s %s recovered=%.1fs %q calls=%q", victim, successor, survivor, name, delay.Seconds(), c.outcome, relay.calls[c.queue])
	}
	for service, pid := range original {
		if service != "matching" && servers.PIDs()[service] != pid {
			t.Errorf("peer changed: %s", service)
		}
	}
}
