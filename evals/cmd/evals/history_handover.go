package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"math"
	"os"
	"strings"

	enums "go.temporal.io/api/enums/v1"
	replication "go.temporal.io/api/replication/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	pb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

// Keep both Go frontends running while replacing only one History at a time.
func historyHandover(ctx context.Context, active, standby *restoreCluster, name string) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || active.name != "active" || standby.name != "standby" {
		return fmt.Errorf("expected isolated Actions handover pair")
	}
	set := func(state enums.ReplicationState) error {
		_, err := active.workflow.UpdateNamespace(ctx, &wf.UpdateNamespaceRequest{
			Namespace: name, ReplicationConfig: &replication.NamespaceReplicationConfig{State: state},
		})
		return err
	}
	check := func(label string, held bool) error {
		for _, peer := range []struct {
			port   int
			remote string
			want   bool
		}{{7234, standby.name, held}, {8234, active.name, false}} {
			if err := checkHandover(ctx, active, name, label, peer.port, peer.remote, peer.want); err != nil {
				return err
			}
		}
		return nil
	}
	if err := check("initial", false); err != nil {
		return err
	}
	for _, pair := range [][2]string{{"go", "rust"}, {"rust", "go"}} {
		from, to := pair[0], pair[1]
		if err := set(enums.REPLICATION_STATE_HANDOVER); err != nil {
			return err
		}
		if err := check(from+"-publish", true); err != nil {
			return err
		}
		for _, c := range []*restoreCluster{active, standby} {
			label := c.name + "-handover-" + to
			if err := replacePromotedHistory(ctx, c, from, to, label); err != nil {
				return err
			}
			if err := check(label, true); err != nil {
				return err
			}
		}
		if err := set(enums.REPLICATION_STATE_NORMAL); err != nil {
			return err
		}
		if err := check(to+"-clear", false); err != nil {
			return err
		}
	}
	return nil
}

func checkHandover(ctx context.Context, active *restoreCluster, name, label string, port int, remote string, held bool) error {
	conn, err := grpc.NewClient(fmt.Sprintf("127.0.0.1:%d", port), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	client := hs.NewHistoryServiceClient(conn)
	return awaitRestore(ctx, fmt.Sprintf("handover %s port=%d held=%t", label, port, held), func(call context.Context) error {
		resp, err := client.GetReplicationStatus(call, &hs.GetReplicationStatusRequest{RemoteClusters: []string{remote}})
		if err != nil {
			return err
		}
		var marks, acks [4]int64
		var seen [4]bool
		for _, s := range resp.Shards {
			i := s.ShardId - 1
			if i < 0 || i >= 4 || seen[i] {
				return fmt.Errorf("unexpected shard %d", s.ShardId)
			}
			seen[i] = true
			marker := s.HandoverNamespaces[name]
			if (marker != nil) != held {
				return fmt.Errorf("shard %d marker=%v want held=%t", s.ShardId, marker, held)
			}
			if held {
				marks[i] = marker.HandoverReplicationTaskId
				acks[i] = s.RemoteClusters[remote].GetAckedTaskId()
				if marks[i] <= 0 || marks[i] == math.MaxInt64 || acks[i] < marks[i] {
					return fmt.Errorf("shard %d marker=%d ack=%d", s.ShardId, marks[i], acks[i])
				}
			}
		}
		if len(resp.Shards) != 4 {
			return fmt.Errorf("expected four shards, got %d", len(resp.Shards))
		}
		if !held {
			return nil
		}
		db := &workerCluster{restoreCluster: active}
		rows, err := db.sql(call, "SELECT encode(data,'hex') FROM shards WHERE shard_id BETWEEN 1 AND 4 ORDER BY shard_id")
		if err != nil {
			return err
		}
		lines := strings.Fields(rows)
		if len(lines) != 4 {
			return fmt.Errorf("expected four durable shard rows")
		}
		var next [4]int64
		for i, line := range lines {
			data, err := hex.DecodeString(line)
			var shard pb.ShardInfo
			if err != nil || proto.Unmarshal(data, &shard) != nil {
				return fmt.Errorf("invalid shard row %d", i+1)
			}
			next[i], err = durableNext(shard.QueueStates[3].GetReaderStates()[2<<32|int64(i+1)])
			if err != nil || next[i] <= marks[i] {
				return fmt.Errorf("shard %d durable next=%d marker=%d: %v", i+1, next[i], marks[i], err)
			}
		}
		fmt.Printf("handover %s marks=%v acks=%v durableNext=%v\n", label, marks, acks, next)
		return nil
	})
}
