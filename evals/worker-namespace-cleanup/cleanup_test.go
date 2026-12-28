package replicator

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/persistence"
	"go.uber.org/mock/gomock"
)

func TestCleanupAttemptsAfterFailures(t *testing.T) {
	control := gomock.NewController(t)
	queue := persistence.NewMockNamespaceReplicationQueue(control)
	metadata := cluster.NewMockMetadata(control)
	worker := &Replicator{namespaceReplicationQueue: queue, clusterMetadata: metadata}
	metadata.EXPECT().GetAllClusterInfo().Return(map[string]cluster.ClusterInformation{"active": {}}).AnyTimes()
	metadata.EXPECT().GetCurrentClusterName().Return("standby").AnyTimes()
	calls := 0
	queue.EXPECT().DeleteMessagesBefore(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, id int64) error {
			calls++
			if id == 10 {
				return errors.New("delete")
			}
			return nil
		}).Times(2)
	attempted := int64(5)
	for _, level := range []int64{-1, 10, 10, 9, 12} {
		if level == -1 {
			queue.EXPECT().GetAckLevels(gomock.Any()).Return(nil, errors.New("read"))
		} else {
			queue.EXPECT().GetAckLevels(gomock.Any()).Return(map[string]int64{"active": level}, nil)
		}
		var err error
		attempted, err = worker.cleanupAckedMessages(context.Background(), attempted)
		fmt.Printf("cleanup %d %t %d\n", attempted, err != nil, calls)
	}
}
