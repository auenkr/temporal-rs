package main

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"time"

	"github.com/google/uuid"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

func (p replicationPair) persistedCursor(ctx context.Context) (int64, error) {
	data, err := p.active.sql(ctx, "SELECT convert_from(data, 'UTF8') FROM queue_metadata WHERE queue_type = "+sourceQueue)
	if err != nil {
		return 0, err
	}
	var metadata persistencespb.QueueMetadata
	if err := protojson.Unmarshal([]byte(data), &metadata); err != nil {
		return 0, err
	}
	cursor, ok := metadata.ClusterAckLevels[p.standby.name]
	if !ok {
		return 0, fmt.Errorf("missing standby ACK: %v", metadata.ClusterAckLevels)
	}
	return cursor, nil
}

func (p replicationPair) cleanupOwnership(ctx context.Context, owner string) error {
	binaries := map[string]string{"go": os.Getenv("GO_SERVER"), "rust": os.Getenv("RUST_SERVER")}
	other := map[string]string{"go": "rust", "rust": "go"}[owner]
	start := func(cluster *workerCluster, impl string) error {
		worker, err := cluster.launch(ctx, binaries[impl], "worker-"+impl, "worker")
		if err != nil {
			return err
		}
		cluster.worker = worker
		fmt.Printf("%s Worker %s pid=%d\n", cluster.name, impl, worker.Process.Pid)
		return nil
	}
	var previous proto.Message
	cursor := int64(-1)
	for _, impl := range []string{other, owner} {
		name := "ownership-" + uuid.NewString()
		if err := awaitRestore(ctx, "queued for "+impl, func(ctx context.Context) error {
			return p.register(ctx, name, "ownership")
		}); err != nil {
			return err
		}
		if _, err := p.standby.describe(ctx, name); status.Code(err) != codes.NotFound {
			return fmt.Errorf("no receiver: expected namespace not found, got %v", err)
		}
		if previous != nil {
			if got, err := p.persistedCursor(ctx); err != nil || got != cursor {
				return fmt.Errorf("no receiver: ACK %d, want %d: %v", got, cursor, err)
			}
		}
		if err := start(p.standby, impl); err != nil {
			return err
		}
		record, err := p.same(ctx, name, impl+" replicated global namespace", 1)
		if err != nil {
			return err
		}
		if !record.IsGlobalNamespace || (previous != nil && !proto.Equal(previous, record)) {
			return fmt.Errorf("%s global namespace differs: %v vs %v", impl, previous, record)
		}
		previous = record
		probe := deadLetterProbe{replicationPair: p}
		if err := probe.sourceCommitted(ctx, impl); err != nil {
			return err
		}
		if err := p.standby.stopWorker(); err != nil {
			return err
		}
		got, err := p.persistedCursor(ctx)
		if err != nil || got <= cursor {
			return fmt.Errorf("%s stopped: ACK %d did not advance past %d: %v", impl, got, cursor, err)
		}
		cursor = got
		fmt.Printf("%s stopped with durable ACK %d\n", impl, cursor)
	}
	return p.checkSourceCleanup(ctx, owner, cursor, start)
}

func (p replicationPair) checkSourceCleanup(ctx context.Context, owner string, cursor int64, start func(*workerCluster, string) error) error {
	cutoff := strconv.FormatInt(cursor, 10)
	if err := p.register(ctx, "pending-"+uuid.NewString(), "unacknowledged"); err != nil {
		return err
	}
	rows := "SELECT count(*) FILTER (WHERE message_id < " + cutoff + ") > 0, count(*) FILTER (WHERE message_id = " + cutoff + "), count(*) FILTER (WHERE message_id > " + cutoff + ") FROM queue WHERE queue_type = " + sourceQueue
	before, err := p.active.sql(ctx, rows)
	if err != nil || before != "t|1|1" {
		return fmt.Errorf("before cleanup: expected predecessor and boundary, got %q: %v", before, err)
	}
	if err := start(p.active, owner); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(5 * time.Minute):
	}
	if err := awaitRestore(ctx, owner+" source-only cleanup retained ACK boundary", func(ctx context.Context) error {
		got, err := p.active.sql(ctx, rows)
		if err != nil || got != "f|1|1" {
			return fmt.Errorf("after cleanup: expected boundary and pending row, got %q: %v", got, err)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := p.active.stopWorker(); err != nil {
		return err
	}
	if got, err := p.persistedCursor(ctx); err != nil || got != cursor {
		return fmt.Errorf("cleanup changed ACK: %d, want %d: %v", got, cursor, err)
	}
	return nil
}
