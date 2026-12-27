package scenarios

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"time"

	"go.temporal.io/server/api/historyservice/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

var HistoryShardAdmin = Scenario{Name: "history_shard_admin", Once: true, Run: historyShardAdmin}

func historyShardAdmin(ctx context.Context, _ *Env) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" {
		return fmt.Errorf("requires disposable Actions postgres")
	}
	ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(os.Stdout))
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	history := historyservice.NewHistoryServiceClient(conn)
	closeShard := func(id int32) error {
		response, err := history.CloseShard(ctx, &historyservice.CloseShardRequest{ShardId: id})
		if err != nil || !proto.Equal(response, &historyservice.CloseShardResponse{}) {
			return fmt.Errorf("close shard %d: %v, %v", id, response, err)
		}
		return nil
	}
	for _, id := range []int32{-1, 0, 2147483647} {
		var first *persistencepb.ShardInfo
		for attempt := 0; attempt < 2; attempt++ {
			response, err := history.GetShard(ctx, &historyservice.GetShardRequest{ShardId: id})
			info := response.GetShardInfo()
			if err != nil || info == nil || info.ShardId != id || info.Owner != "" || info.RangeId != 0 || info.UpdateTime == nil {
				return fmt.Errorf("unowned shard %d: %v, %v", id, info, err)
			}
			if first != nil && !proto.Equal(first, info) {
				return fmt.Errorf("unowned shard changed on close: %v -> %v", first, info)
			}
			first = info
			if err := checkShardRow(ctx, info); err != nil {
				return err
			}
			if err := closeShard(id); err != nil {
				return err
			}
		}
	}
	_, err = history.DescribeHistoryHost(ctx, &historyservice.DescribeHistoryHostRequest{ShardId: 2147483647})
	if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "shard Id cannot be larger than max shard count" {
		return fmt.Errorf("out-of-range ownership lookup: %v", err)
	}
	acquire := func(previous *persistencepb.ShardInfo) (*persistencepb.ShardInfo, error) {
		host, err := history.DescribeHistoryHost(ctx, &historyservice.DescribeHistoryHostRequest{ShardId: 1})
		if err != nil || !slices.Contains(host.GetShardIds(), 1) || int(host.GetShardsNumber()) != len(host.GetShardIds()) {
			return nil, fmt.Errorf("ownership: %v, %v", host, err)
		}
		var info *persistencepb.ShardInfo
		err = eventually(ctx, 30*time.Second, func() error {
			response, err := history.GetShard(ctx, &historyservice.GetShardRequest{ShardId: 1})
			if err != nil {
				return err
			}
			info = response.GetShardInfo()
			if info.GetShardId() != 1 || info.Owner == "" || info.Owner == previous.GetOwner() || info.RangeId <= previous.GetRangeId() {
				return fmt.Errorf("expected new owner and range: %v -> %v", previous, info)
			}
			return checkShardRow(ctx, info)
		})
		return info, err
	}
	before, err := acquire(nil)
	if err != nil {
		return err
	}
	if err := closeShard(1); err != nil {
		return err
	}
	read, err := history.GetShard(ctx, &historyservice.GetShardRequest{ShardId: 1})
	if err != nil || read.GetShardInfo().GetShardId() != 1 || read.ShardInfo.RangeId < before.RangeId {
		return fmt.Errorf("post-close persisted read: %v, %v", read, err)
	}
	after, err := acquire(before)
	if err != nil {
		return err
	}
	if after.RangeId != before.RangeId+1 {
		return fmt.Errorf("unexpected range transition %d -> %d", before.RangeId, after.RangeId)
	}
	fmt.Printf("shard 1 persisted owner/range %s/%d -> %s/%d\n", before.Owner, before.RangeId, after.Owner, after.RangeId)
	return nil
}

func checkShardRow(ctx context.Context, info *persistencepb.ShardInfo) error {
	query := fmt.Sprintf(`SELECT range_id,encode(data,'hex') FROM shards WHERE shard_id=%d`, info.ShardId)
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-U", "temporal", "-d", os.Getenv("DBNAME"), "-c", query)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("shard row: %s: %w", out, err)
	}
	rangeID, encoded, ok := strings.Cut(strings.TrimSpace(string(out)), "|")
	if !ok || rangeID != fmt.Sprint(info.RangeId) {
		return fmt.Errorf("SQL range %q, RPC %d", rangeID, info.RangeId)
	}
	data, err := hex.DecodeString(encoded)
	if err != nil {
		return err
	}
	var stored persistencepb.ShardInfo
	if err := proto.Unmarshal(data, &stored); err != nil {
		return err
	}
	if !proto.Equal(info, &stored) {
		return fmt.Errorf("SQL shard %v, RPC %v", &stored, info)
	}
	return nil
}
