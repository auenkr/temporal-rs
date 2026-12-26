package scenarios

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	queue "go.temporal.io/server/api/taskqueue/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func MatchingForce() Scenario {
	return Scenario{Name: "matching_force", Run: matchingForce}
}

func matchingForce(ctx context.Context, e *Env) error {
	ns, err := e.Client.WorkflowService().DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: e.Namespace})
	if err != nil {
		return err
	}
	conn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	svc := matching.NewMatchingServiceClient(conn)
	for _, kind := range []enums.TaskQueueType{enums.TASK_QUEUE_TYPE_WORKFLOW, enums.TASK_QUEUE_TYPE_ACTIVITY} {
		for _, part := range []int32{0, 1} {
			p := &queue.TaskQueuePartition{TaskQueue: "force-" + uuid.NewString(), TaskQueueType: kind, PartitionId: &queue.TaskQueuePartition_NormalPartitionId{NormalPartitionId: part}}
			if err := forceTransitions(ctx, svc, ns.NamespaceInfo.Id, p); err != nil {
				return fmt.Errorf("%s partition %d: %w", kind, part, err)
			}
			fmt.Printf("%s partition %d verified cold unload, load twice, unload twice, reload, partition unload and repeated legacy unload\n", kind, part)
		}
	}
	return nil
}

func forceTransitions(ctx context.Context, svc matching.MatchingServiceClient, id string, p *queue.TaskQueuePartition) error {
	rpcName := p.TaskQueue
	if part := p.GetNormalPartitionId(); part != 0 {
		rpcName = fmt.Sprintf("/_sys/%s/%d", rpcName, part)
	}
	loaded := false
	for step, load := range []bool{false, true, true, false, false, true, false, true, false, false} {
		if load {
			r, err := svc.ForceLoadTaskQueuePartition(ctx, &matching.ForceLoadTaskQueuePartitionRequest{NamespaceId: id, TaskQueuePartition: p})
			if err != nil || r.WasUnloaded != !loaded {
				return fmt.Errorf("step %d load from loaded=%t: %v %v", step, loaded, r, err)
			}
		} else if step >= 8 {
			// The legacy RPC takes the encoded queue name. Verify that it
			// unloads the very same partition and reports a repeated miss.
			r, err := svc.ForceUnloadTaskQueue(ctx, &matching.ForceUnloadTaskQueueRequest{
				NamespaceId: id, TaskQueue: rpcName, TaskQueueType: p.TaskQueueType,
			})
			if err != nil || r.WasLoaded != loaded {
				return fmt.Errorf("step %d legacy unload from loaded=%t: %v %v", step, loaded, r, err)
			}
		} else {
			r, err := svc.ForceUnloadTaskQueuePartition(ctx, &matching.ForceUnloadTaskQueuePartitionRequest{NamespaceId: id, TaskQueuePartition: p})
			if err != nil || r.WasLoaded != loaded {
				return fmt.Errorf("step %d unload from loaded=%t: %v %v", step, loaded, r, err)
			}
		}
		loaded = load
		info, err := svc.DescribeTaskQueuePartition(ctx, &matching.DescribeTaskQueuePartitionRequest{
			NamespaceId: id, TaskQueuePartition: p, OnlyIfLoaded: true,
			Versions: &tq.TaskQueueVersionSelection{Unversioned: true},
		})
		if loaded && (err != nil || info.VersionsInfoInternal[""] == nil) || !loaded && status.Code(err) != codes.FailedPrecondition {
			return fmt.Errorf("step %d expected loaded=%t: %v %v", step, loaded, info, err)
		}
	}
	return nil
}
