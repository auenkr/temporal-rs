package replicator

import (
	"context"
	"fmt"
	"os"
 "os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/api/adminservice/v1"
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
	"google.golang.org/grpc/credentials/insecure"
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
	require.Equal(t, "true", os.Getenv("GITHUB_ACTIONS"))
	mode, phase, dir := os.Getenv("MODE"), os.Getenv("PHASE"), os.Getenv("RESULTS")
	step := map[string]int{"first": 0, "restart": 1, "final": 3}[phase]
	applied := 0
	ctrl := gomock.NewController(t)
	addr:="127.0.0.1:17439"
 if os.Getenv("SOURCE_ADMIN")=="rust"{addr="127.0.0.1:7233"}
 conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		err := invoke(ctx, method, req, reply, cc, opts...)
		if err == nil {
            for suffix,msg:=range map[string]proto.Message{"request":req.(proto.Message),"response":reply.(proto.Message)}{
                raw,e:=proto.Marshal(msg);require.NoError(t,e)
                require.NoError(t,os.WriteFile(filepath.Join(dir,fmt.Sprintf("%s-%s-%d-%s.pb",mode,os.Getenv("STARTER"),step,suffix)),raw,0600))
            }
            step++
		}
		return err
	}))
	require.NoError(t, err)
	defer conn.Close()
	peer := adminservice.NewAdminServiceClient(conn)
	ring := membership.NewMockServiceResolver(ctrl)
	host := membership.NewHostInfoFromAddress("worker")
	ring.EXPECT().Lookup("active").Return(host, nil).AnyTimes()
	const id = "7d3b1a52-6f0e-4c0b-9d53-0a5f6f1f0a01"
	reg := namespace.NewMockRegistry(ctrl)
	ns := namespace.NewGlobalNamespaceForTest(&p.NamespaceInfo{Id: id, Name: "one"}, nil, &p.NamespaceReplicationConfig{Clusters: []string{"active", "standby"}}, 0)
	reg.EXPECT().GetNamespaceByID(namespace.ID(id)).Return(ns, nil).AnyTimes()
	m := matchingservicemock.NewMockMatchingServiceClient(ctrl)
	processor := newReplicationMessageProcessor("standby", "active", log.NewNoopLogger(), nil, dynamicconfig.GetBoolPropertyFn(false), dynamicconfig.GetBoolPropertyFn(false), nil, peer, metrics.NoopMetricsHandler, nil, nil, host, ring, nil, m, reg)
	stop := func(cursor int64, count, fetches int) {
		require.Equal(t, cursor, processor.lastProcessedMessageID)
		require.Equal(t, cursor, processor.lastRetrievedMessageID)
		require.Equal(t, count, applied)
		require.Equal(t, fetches, step)
		require.NoError(t, os.WriteFile(os.Getenv("READY"), []byte("ready"), 0600))
		time.Sleep(time.Minute)
		t.Fatal("runner did not stop processor")
	}
	m.EXPECT().ApplyTaskQueueUserDataReplicationEvent(gomock.Any(), gomock.Any()).AnyTimes().DoAndReturn(func(_ context.Context, r *matchingservice.ApplyTaskQueueUserDataReplicationEventRequest, _ ...grpc.CallOption) (*matchingservice.ApplyTaskQueueUserDataReplicationEventResponse, error) {
		if phase == "first" && mode == "mid" && r.TaskQueue == "migration-seed-e" {
			stop(-1, 4, 1)
		}
		index := applied
		if phase == "restart" {
			index += 4
		}
		b, err := proto.Marshal(r)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(dir, fmt.Sprintf("go-%s-%d.pb", mode, index)), b, 0600))
		applied++
		return &matchingservice.ApplyTaskQueueUserDataReplicationEventResponse{}, nil
	})
	processor.handleReplicationTasks()
	switch phase {
	case "first":
		require.Equal(t, "boundary", mode)
		stop(9, 4, 1)
	case "restart":
		require.Equal(t, 5, applied)
        probe:=exec.Command(os.Getenv("ADMIN_TEST"),"-test.v","-test.run=^TestSeedAdminPostgres$");probe.Env=append(os.Environ(),"FETCH=redelivered");probe.Stdout=os.Stdout;probe.Stderr=os.Stderr;require.NoError(t,probe.Run())
        processor.handleReplicationTasks()
		stop(10, 5, 3)
	case "final":
		require.Zero(t, applied)
		require.Equal(t, 4, step)
		require.EqualValues(t, 10, processor.lastProcessedMessageID)
		require.NoError(t, os.WriteFile(os.Getenv("READY"), []byte("done"), 0600))
	default:
		t.Fatal(phase)
	}
}
