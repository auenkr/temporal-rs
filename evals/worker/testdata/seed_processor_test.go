package replicator

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/api/matchingservicemock/v1"
	p "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/namespace"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

// Installed in the pinned replicator test package on Actions only.
func TestSeedProcessorReplay(t *testing.T) {
	for label, ids := range map[string][]int{"partial": {6, 7, 8, 9, 10}, "lost-ack": {21, 22, 23, 24, 25, 26}} {
		for _, id := range ids {
			processor, task, _, _, _ := newReplicationEventTestProcessor(t, false, 1)
			raw, err := os.ReadFile(filepath.Join(os.Getenv("SEEDS"), fmt.Sprintf("%s-go-go-after-%d.pb", label, id)))
			require.NoError(t, err)
			require.NoError(t, proto.Unmarshal(raw, task))
			task.SourceTaskId = int64(id)
			const nsID = "7d3b1a52-6f0e-4c0b-9d53-0a5f6f1f0a01"
			task.GetTaskQueueUserDataAttributes().NamespaceId = nsID
			ctrl := gomock.NewController(t)
			reg := namespace.NewMockRegistry(ctrl)
			ns := namespace.NewGlobalNamespaceForTest(&p.NamespaceInfo{Id: nsID, Name: "one"}, nil, &p.NamespaceReplicationConfig{Clusters: []string{"cluster-a", "cluster-b"}}, 0)
			reg.EXPECT().GetNamespaceByID(namespace.ID(nsID)).Return(ns, nil)
			processor.namespaceRegistry = reg
			m := matchingservicemock.NewMockMatchingServiceClient(ctrl)
			processor.matchingClient = m
			m.EXPECT().ApplyTaskQueueUserDataReplicationEvent(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, r *matchingservice.ApplyTaskQueueUserDataReplicationEventRequest, _ ...grpc.CallOption) (*matchingservice.ApplyTaskQueueUserDataReplicationEventResponse, error) {
				b, err := proto.Marshal(r)
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), fmt.Sprintf("go-%d.pb", id)), b, 0600))
				return &matchingservice.ApplyTaskQueueUserDataReplicationEventResponse{}, nil
			})
			processor.handleReplicationTasks()
		}
	}
}
