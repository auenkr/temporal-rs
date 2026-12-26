package main

import (
	"context"
	"fmt"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

func checkShardForwarding(want, got *persistencespb.ShardInfo) error {
	if want.GetShardId() != 1 || want.GetOwner() == "" || want.GetRangeId() <= 0 || !proto.Equal(want, got) {
		return fmt.Errorf("GetShard History %v, Frontend %v", want, got)
	}
	return nil
}

// Read through the same Go Frontend until Go History persists its first
// post-acquisition update. Then hold that full protobuf fixed across a swap.
func shardControl(ctx context.Context, c *cluster.Cluster) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	h, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer h.Close()
	history := historyservice.NewHistoryServiceClient(h)
	read := func() (*persistencespb.ShardInfo, error) {
		r, err := history.GetShard(ctx, &historyservice.GetShardRequest{ShardId: 1})
		return r.GetShardInfo(), err
	}
	var first, fixed *persistencespb.ShardInfo
	for _, impl := range []string{cluster.Go, cluster.Rust} {
		if impl == cluster.Rust {
			if err := c.SwapNamespaceFrontend(ctx, impl); err != nil {
				return err
			}
		}
		conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		admin := adminservice.NewAdminServiceClient(conn)
		for {
			before, err := read()
			if err != nil {
				return err
			}
			resp, err := admin.GetShard(ctx, &adminservice.GetShardRequest{ShardId: 1})
			if err != nil {
				return err
			}
			after, err := read()
			if err != nil {
				return err
			}
			if !proto.Equal(before, after) && impl == cluster.Go && first != nil {
				continue // The write straddled the RPC. Obtain a stable sample.
			}
			if err := checkShardForwarding(before, resp.GetShardInfo()); err != nil {
				return err
			}
			if err := checkShardForwarding(before, after); err != nil {
				return err
			}
			if first == nil {
				first = before
				if first.StolenSinceRenew != 1 {
					return fmt.Errorf("expected fresh acquisition, got %v", first)
				}
				fmt.Printf("Go GetShard initial owner=%s range=%d stolen=1\n", first.Owner, first.RangeId)
			}
			if before.Owner != first.Owner || before.RangeId != first.RangeId {
				return fmt.Errorf("shard ownership changed: %v -> %v", first, before)
			}
			if impl == cluster.Go && before.StolenSinceRenew == 1 {
				time.Sleep(250 * time.Millisecond)
				continue
			}
			if fixed == nil {
				fixed = before
				if fixed.StolenSinceRenew != 0 {
					return fmt.Errorf("unexpected shard update %v", fixed)
				}
			}
			if err := checkShardForwarding(fixed, resp.GetShardInfo()); err != nil {
				return err
			}
			fmt.Printf("%s GetShard exact fixed History owner=%s range=%d stolen=%d update=%v\n", impl, fixed.Owner, fixed.RangeId, fixed.StolenSinceRenew, fixed.UpdateTime)
			break
		}
	}
	for _, field := range []string{"counter", "owner", "range"} {
		bad := proto.Clone(fixed).(*persistencespb.ShardInfo)
		switch field {
		case "counter":
			bad.StolenSinceRenew++
		case "owner":
			bad.Owner += "-wrong"
		case "range":
			bad.RangeId++
		}
		if checkShardForwarding(fixed, bad) == nil {
			return fmt.Errorf("accepted incorrect %s", field)
		}
		fmt.Println("GetShard rejected incorrect", field)
	}
	return nil
}

// Synchronize on the first persisted update, so both Frontends see the
// post-acquisition counter. Never retry a mismatching Admin response.
func renewedShard(ctx context.Context, admin adminservice.AdminServiceClient) (*adminservice.GetShardResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	history := historyservice.NewHistoryServiceClient(conn)
	var first *persistencespb.ShardInfo
	for {
		resp, err := history.GetShard(ctx, &historyservice.GetShardRequest{ShardId: 1})
		if err != nil {
			return nil, err
		}
		info := resp.GetShardInfo()
		if info.GetShardId() != 1 || info.Owner == "" || info.RangeId <= 0 {
			return nil, fmt.Errorf("invalid History shard %v", info)
		}
		if first == nil {
			first = info
		}
		if first.Owner != info.Owner || first.RangeId != info.RangeId {
			return nil, fmt.Errorf("shard ownership changed: %v -> %v", first, info)
		}
		switch info.StolenSinceRenew {
		case 1:
			time.Sleep(250 * time.Millisecond)
		case 0:
			got, err := admin.GetShard(ctx, &adminservice.GetShardRequest{ShardId: 1})
			if err != nil {
				return nil, err
			}
			return got, checkShardForwarding(info, got.GetShardInfo())
		default:
			return nil, fmt.Errorf("unexpected acquisition count %v", info)
		}
	}
}
