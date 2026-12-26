package scenarios

import (
	"context"
	"fmt"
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
	queue "go.temporal.io/server/api/taskqueue/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func MatchingHosts(peer *cluster.Cluster) Scenario {
	return Scenario{Name: "matching_hosts", Once: true, Run: func(ctx context.Context, e *Env) error {
		return e.matchingHosts(ctx, peer)
	}}
}

func (e *Env) matchingHosts(ctx context.Context, peer *cluster.Cluster) error {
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
	// List hashes the supplied root name verbatim. Ask both resolvers for
	// the actual default RoutingKey, then independently check local loads.
	route := func(name string, part int) (string, error) {
		if part != 0 {
			name = fmt.Sprintf("/_sys/%s/%d", name, part)
		}
		key := fmt.Sprintf("%s:%s:1", id, name)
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
			owners[i], err = route(name, i)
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
		if backlog[0]+backlog[1]+backlog[2]+backlog[3] != want || want > 0 && (backlog[0] == 0 || backlog[1] == 0) {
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
	if err := eventually(ctx, 30*time.Second, func() error { return inspect(total) }); err != nil {
		return err
	}
	peer.Kill()
	delete(hosts, second)
	if err := membership(1); err != nil {
		return err
	}
	if err := eventually(ctx, 30*time.Second, func() error {
		for i := range owners {
			owners[i], err = route(name, i)
			if err != nil {
				return err
			}
		}
		return inspect(total)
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
	}
	fmt.Println("delivered after owner loss", len(runs))
	return nil
}
