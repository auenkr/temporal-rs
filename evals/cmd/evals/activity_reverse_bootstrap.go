package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

type reverseBootstrap struct {
	pauseSibling  atomic.Bool
	mapped        sync.Map
	wrongShard    atomic.Bool
	first, denied chan struct{}
	firstOnce     sync.Once
	deniedOnce    sync.Once
	restarted     atomic.Bool
	missing       atomic.Bool
}

func cancelShardCount(cluster string) int {
	mapping := os.Getenv("CANCEL_MAPPING")
	if (mapping == "mapped-2-4" && cluster == "standby") || (mapping == "mapped-4-2" && cluster == "active") {
		return 2
	}
	return 4
}

func (b *reverseBootstrap) firstAck(source, target string) {
	if os.Getenv("CANCEL_MAPPING") != "" {
		b.mapped.Store(source+":"+target, true)
		for index := 0; index < 4; index++ {
			key := fmt.Sprintf("%d:%d", index%cancelShardCount("standby")+1, index%cancelShardCount("active")+1)
			if _, ok := b.mapped.Load(key); !ok {
				return
			}
		}
	}
	b.firstOnce.Do(func() { close(b.first) })
}

func checkMappedSeeds(ctx context.Context) error {
	for index := 0; index < 4; index++ {
		source, target := index%cancelShardCount("standby")+1, index%cancelShardCount("active")+1
		raw, err := standbyHeartbeatSQL(ctx, fmt.Sprintf("SELECT encode(data,'hex') FROM shards WHERE shard_id=%d", source))
		if err != nil {
			return err
		}
		data, err := hex.DecodeString(raw)
		var shard pb.ShardInfo
		if err != nil || proto.Unmarshal(data, &shard) != nil || shard.ShardId != int32(source) {
			return fmt.Errorf("invalid mapped shard %d", source)
		}
		readers := shard.QueueStates[3].GetReaderStates()
		if mappedLow() {
			ids, err := tieredPositions(readers[1<<32|int64(target)].GetScopes())
			if err != nil || ids != [3]int64{1, 1, 1} {
				return fmt.Errorf("mapped tiered seed %d:%d %v: %v", source, target, ids, err)
			}
		}
		next, err := durableNext(readers[1<<32|int64(target)])
		if err != nil || next != 1 || len(readers) != 4/cancelShardCount("standby") {
			return fmt.Errorf("mapped seed %d:%d count=%d next=%d: %v", source, target, len(readers), next, err)
		}
		fmt.Printf("mapped durable seed source=%d target=%d next=%d\n", source, target, next)
	}
	return nil
}

func withoutReverseReader(ctx context.Context, cold bool, probe func() error) error {
	const read = "SELECT encode(data,'hex') FROM shards WHERE shard_id=1"
	original, err := standbyHeartbeatSQL(ctx, read)
	if err != nil {
		return err
	}
	data, err := hex.DecodeString(original)
	var shard pb.ShardInfo
	if err != nil || proto.Unmarshal(data, &shard) != nil || shard.QueueStates[3].GetReaderStates()[1<<32|1] == nil {
		return fmt.Errorf("missing initial reader to remove")
	}
	reader := int64(1<<32 | 1)
	if os.Getenv("CANCEL_MAPPING") == "mapped-2-4" && !mappedLow() {
		reader = 1<<32 | 3
	}
	if shard.QueueStates[3].ReaderStates[reader] == nil {
		return fmt.Errorf("no reader %d to remove", reader)
	}
	restore := original
	state := shard.QueueStates[3].ReaderStates[reader]
	if fault := os.Getenv("CANCEL_TIERED"); fault != "" {
		positions, err := tieredPositions(state.Scopes)
		if err != nil || (cold && positions != [3]int64{1, 1, 1}) {
			return fmt.Errorf("unexpected tiered seed %v: %v", positions, err)
		}
		fmt.Printf("tiered fault=%s cold=%t before=%v\n", fault, cold, positions)
		if cold && !mappedLow() {
			lane := 1
			if fault == "tiered-inconsistent" {
				lane = 2
			}
			state.Scopes[lane].Range.InclusiveMin.TaskId = 2
			valid, err := proto.Marshal(&shard)
			if err != nil {
				return err
			}
			restore = hex.EncodeToString(valid)
		}
		if fault == "tiered-missing" {
			state.Scopes = state.Scopes[:2]
		} else {
			state.Scopes[0].Range.InclusiveMin.TaskId++
		}
	} else {
		fmt.Printf("remove required reader source=1 reader=%d\n", reader)
		delete(shard.QueueStates[3].ReaderStates, reader)
	}
	data, err = proto.Marshal(&shard)
	if err != nil {
		return err
	}
	missing := hex.EncodeToString(data)
	swap := func(before, after string) error {
		row, err := standbyHeartbeatSQL(ctx, fmt.Sprintf("UPDATE shards SET data=decode('%s','hex') WHERE shard_id=1 AND data=decode('%s','hex') RETURNING shard_id", after, before))
		if err != nil || row != "1" {
			return fmt.Errorf("unexpected shard change: %q %v", row, err)
		}
		return nil
	}
	if err := swap(original, missing); err != nil {
		return err
	}
	if err := probe(); err != nil {
		return err
	}
	return swap(missing, restore)
}

func (c *restoreCluster) rejectMissingReader(ctx context.Context, binary string) error {
	peer, err := c.launch(ctx, binary, "reader-loss", "history")
	if err != nil {
		return err
	}
	reason := "missing required replication reader"
	switch os.Getenv("CANCEL_TIERED") {
	case "tiered-missing":
		reason = "missing required replication scopes"
	case "tiered-inconsistent":
		reason = "invalid required replication scopes"
	}
	err = awaitRestoreFor(ctx, 45*time.Second, "Rust rejected "+reason+" before acquisition", func(context.Context) error {
		log, err := os.ReadFile(filepath.Join(os.Getenv("RESULTS"), "namespace-logs", c.name+"-reader-loss.log"))
		if err != nil || !strings.Contains(string(log), reason) {
			return fmt.Errorf("waiting for History rejection: %v", err)
		}
		return nil
	})
	if stopErr := killUpdateReceiver(peer); stopErr != nil {
		return stopErr
	}
	return err
}

func (b *reverseBootstrap) admit(ctx context.Context) error {
	phase, err := standbyHeartbeatSQL(ctx, `SELECT CASE WHEN initialized THEN 'established'
WHEN NOT EXISTS (SELECT 1 FROM replication_tasks WHERE shard_id=1)
AND NOT EXISTS (SELECT 1 FROM executions WHERE shard_id=1) THEN 'fresh'
ELSE 'unsafe' END FROM eval_reverse_subscription`)
	if err != nil {
		return err
	}
	if phase == "fresh" {
		fmt.Println("reverse bootstrap fresh isolated subscription, no executions or backlog")
		return nil
	}
	if phase != "established" {
		return fmt.Errorf("unproven reverse subscription %q", phase)
	}
	next, err := reverseReaderNext(ctx)
	if b.missing.Load() {
		next, err = 0, fmt.Errorf("injected missing reverse reader")
	}
	if err != nil || next <= 0 {
		if b.missing.Load() {
			b.deniedOnce.Do(func() {
				fmt.Println("reverse bootstrap denied missing established reader before upstream open")
				close(b.denied)
			})
		}
		return fmt.Errorf("unsafe reverse checkpoint %d: %v", next, err)
	}
	fmt.Printf("reverse bootstrap established checkpoint=%d\n", next)
	return nil
}

func (b *reverseBootstrap) initialize(ctx context.Context, owner *restoreCluster) error {
	select {
	case <-b.first:
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(60 * time.Second):
		return fmt.Errorf("no first reverse ACK")
	}
	index, prior := owner.standaloneHistory()
	if prior == nil {
		return fmt.Errorf("expected isolated bootstrap History")
	}
	if err := killUpdateReceiver(prior); err != nil {
		return err
	}
	owner.peers[index] = nil
	runtime := owner.cancelStream.mode == "runtime"
	if runtime && prior.Path == os.Getenv("RUST_SERVER") {
		if os.Getenv("CANCEL_MAPPING") != "" {
			if err := checkMappedSeeds(ctx); err != nil {
				return err
			}
		}
		if next, err := reverseReaderNext(ctx); err != nil || next != 1 {
			return fmt.Errorf("expected durable initial reader before first ACK: %d %v", next, err)
		}
		if err := withoutReverseReader(ctx, true, func() error {
			return owner.rejectMissingReader(ctx, prior.Path)
		}); err != nil {
			return err
		}
	} else {
		if next, err := reverseReaderNext(ctx); err != errMissingQueue && err != errMissingReader {
			return fmt.Errorf("unexpected reader before first ACK: %d %v", next, err)
		}
		if !runtime {
			if err := b.admit(ctx); err != nil {
				return err
			}
		}
	}
	fmt.Println("reverse bootstrap History killed before first ACK, admission still closed")
	b.restarted.Store(true)
	peer, err := owner.launch(ctx, prior.Path, "bootstrap-restart", "history")
	if err != nil {
		return err
	}
	owner.peers[index] = peer
	if fault := os.Getenv("CANCEL_TIERED"); fault != "" && !mappedLow() {
		want := [3]int64{1, 2, 1}
		if fault == "tiered-inconsistent" {
			want = [3]int64{1, 1, 2}
		}
		return awaitRestoreFor(ctx, 30*time.Second, fmt.Sprintf("acquired unequal tiered reader %v", want), func(call context.Context) error {
			raw, err := standbyHeartbeatSQL(call, "SELECT encode(data,'hex') FROM shards WHERE shard_id=1 AND range_id > 1")
			if err != nil {
				return err
			}
			data, err := hex.DecodeString(raw)
			var shard pb.ShardInfo
			if err != nil || proto.Unmarshal(data, &shard) != nil {
				return fmt.Errorf("cannot read acquired shard")
			}
			got, err := tieredPositions(shard.QueueStates[3].GetReaderStates()[1<<32|1].GetScopes())
			if err != nil || got != want {
				return fmt.Errorf("acquired positions %v: %v", got, err)
			}
			return nil
		})
	}
	if runtime {
		return nil
	}
	return awaitRestore(ctx, "reverse bootstrap durable before workflow admission", func(call context.Context) error {
		next, err := reverseReaderNext(call)
		if err != nil || next <= 0 {
			return fmt.Errorf("waiting for reverse reader %d: %v", next, err)
		}
		result, err := standbyHeartbeatSQL(call, `UPDATE eval_reverse_subscription SET initialized=true
WHERE NOT EXISTS (SELECT 1 FROM replication_tasks WHERE shard_id=1)
AND NOT EXISTS (SELECT 1 FROM executions WHERE shard_id=1) RETURNING initialized`)
		if err != nil || result != "t" {
			return fmt.Errorf("cannot seal subscription %q: %v", result, err)
		}
		return nil
	})
}
