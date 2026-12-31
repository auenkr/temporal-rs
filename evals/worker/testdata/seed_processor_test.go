package replicator

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/adminservicemock/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"go.temporal.io/server/api/matchingservicemock/v1"
	p "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/membership"
	"go.temporal.io/server/common/metrics"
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

func TestSeedBatchReplay(t *testing.T) {
	for _, mode := range []string{"boundary", "mid"} {
		ctrl := gomock.NewController(t)
		peer := adminservicemock.NewMockAdminServiceClient(ctrl)
		ring := membership.NewMockServiceResolver(ctrl)
		host := membership.NewHostInfoFromAddress("worker")
		ring.EXPECT().Lookup("active").Return(host, nil).Times(4)
		const id = "7d3b1a52-6f0e-4c0b-9d53-0a5f6f1f0a01"
		reg := namespace.NewMockRegistry(ctrl)
		ns := namespace.NewGlobalNamespaceForTest(&p.NamespaceInfo{Id: id, Name: "one"}, nil, &p.NamespaceReplicationConfig{Clusters: []string{"active", "standby"}}, 0)
		reg.EXPECT().GetNamespaceByID(namespace.ID(id)).Return(ns, nil).AnyTimes()
		m := matchingservicemock.NewMockMatchingServiceClient(ctrl)
		fresh := func() *replicationMessageProcessor {
			return newReplicationMessageProcessor("standby", "active", log.NewNoopLogger(), nil, dynamicconfig.GetBoolPropertyFn(false), dynamicconfig.GetBoolPropertyFn(false), nil, peer, metrics.NoopMetricsHandler, nil, nil, host, ring, nil, m, reg)
		}
		step, applied := 0, 0
		peer.EXPECT().GetNamespaceReplicationMessages(gomock.Any(), gomock.Any()).Times(4).DoAndReturn(func(_ context.Context, r *adminservice.GetNamespaceReplicationMessagesRequest, _ ...grpc.CallOption) (*adminservice.GetNamespaceReplicationMessagesResponse, error) {
			read := func(suffix string, msg proto.Message) {
				raw, err := os.ReadFile(filepath.Join(os.Getenv("RESULTS"), fmt.Sprintf("%s-%d-%s.pb", mode, step, suffix)))
				require.NoError(t, err)
				require.NoError(t, proto.Unmarshal(raw, msg))
			}
			want := new(adminservice.GetNamespaceReplicationMessagesRequest)
			read("request", want)
			require.True(t, proto.Equal(want, r), r.String())
			resp := new(adminservice.GetNamespaceReplicationMessagesResponse)
			read("response", resp)
			step++
			return resp, nil
		})
		m.EXPECT().ApplyTaskQueueUserDataReplicationEvent(gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(func(_ context.Context, r *matchingservice.ApplyTaskQueueUserDataReplicationEventRequest, _ ...grpc.CallOption) (*matchingservice.ApplyTaskQueueUserDataReplicationEventResponse, error) {
			if step == 1 && r.TaskQueue == "migration-seed-e" {
				panic("stop before E")
			}
			b, err := proto.Marshal(r)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), fmt.Sprintf("go-%s-%d.pb", mode, applied)), b, 0600))
			applied++
			return &matchingservice.ApplyTaskQueueUserDataReplicationEventResponse{}, nil
		})
		first := fresh()
		if mode == "mid" {
			require.PanicsWithValue(t, "stop before E", first.handleReplicationTasks)
			require.EqualValues(t, -1, first.lastProcessedMessageID)
		} else {
			first.handleReplicationTasks()
			require.EqualValues(t, 9, first.lastProcessedMessageID)
		}
		require.Equal(t, first.lastProcessedMessageID, first.lastRetrievedMessageID)
		require.Equal(t, 4, applied)
		require.Equal(t, 1, step)
		restart := fresh()
		restart.handleReplicationTasks()
		require.Equal(t, 9, applied)
		require.EqualValues(t, 10, restart.lastProcessedMessageID)
		restart.handleReplicationTasks()
		fresh().handleReplicationTasks()
		require.Equal(t, 9, applied)
		require.Equal(t, 4, step)
	}
}
