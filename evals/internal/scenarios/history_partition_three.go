package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"strings"

	enums "go.temporal.io/api/enums/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	queue "go.temporal.io/server/api/taskqueue/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

func partitionThreeInfo(ctx context.Context, id string) (*persistence.TaskQueueInfo, string, error) {
	name := "/_sys/" + id + "/3"
	rows, err := chainSQL(ctx, name, `SELECT range_id,encode(data,'hex') FROM (
 SELECT range_id,data,task_queue_id FROM task_queues UNION ALL
 SELECT range_id,data,task_queue_id FROM task_queues_v2
) q WHERE position(convert_to(:'wid','UTF8') IN task_queue_id)>0;`)
	if err != nil {
		return nil, "", err
	}
	for _, row := range strings.Fields(rows) {
		lease, encoded, ok := strings.Cut(row, "|")
		data, err := hex.DecodeString(encoded)
		var info persistence.TaskQueueInfo
		if !ok || err != nil || proto.Unmarshal(data, &info) != nil {
			return nil, "", fmt.Errorf("invalid partition metadata")
		}
		if info.Name == name && info.TaskType == enums.TASK_QUEUE_TYPE_ACTIVITY {
			return &info, lease, nil
		}
	}
	return nil, "", fmt.Errorf("missing activity queue %s", name)
}

func partitionThreeLevels(ctx context.Context, id, phase string) error {
	info, lease, err := partitionThreeInfo(ctx, id)
	if err != nil {
		return err
	}
	fmt.Printf("partition3 phase=%s lease=%s ack=%d", phase, lease, info.AckLevel)
	for index, sub := range info.Subqueues {
		fmt.Printf(" sub%d=%d", index, sub.AckLevel)
	}
	fmt.Println()
	return nil
}

func loadPartitionThree(ctx context.Context, id string) error {
	info, _, err := partitionThreeInfo(ctx, id)
	if err != nil {
		return err
	}
	conn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer conn.Close()
	_, err = matching.NewMatchingServiceClient(conn).ForceLoadTaskQueuePartition(ctx, &matching.ForceLoadTaskQueuePartitionRequest{
		NamespaceId: info.NamespaceId,
		TaskQueuePartition: &queue.TaskQueuePartition{
			TaskQueue: id, TaskQueueType: enums.TASK_QUEUE_TYPE_ACTIVITY,
			PartitionId: &queue.TaskQueuePartition_NormalPartitionId{NormalPartitionId: 3},
		},
	})
	return err
}
