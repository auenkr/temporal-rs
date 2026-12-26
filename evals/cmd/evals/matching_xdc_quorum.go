package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"

	"github.com/gocql/gocql"
	enums "go.temporal.io/api/enums/v1"
	m "go.temporal.io/server/api/matchingservice/v1"
	p "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// Leave the Worker running. The independent source must retain all publications
// while the destination cannot confirm a quorum mutation.
func destinationQuorum(ctx context.Context, a, b queueReplica, blue *p.TaskQueueUserData) (*p.TaskQueueUserData, error) {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("MATCHING_RF3") != "true" || a.cassandra == nil || b.cassandra == nil {
		return nil, fmt.Errorf("destination outage requires disposable RF3 Actions job")
	}
	prior, err := b.read(ctx, 0, enums.TASK_QUEUE_TYPE_WORKFLOW, true)
	if err != nil || !proto.Equal(prior.GetData(), blue) {
		return nil, fmt.Errorf("destination baseline %v: %v", prior, err)
	}
	baseline := a.cassandra.lastID
	resume := func() error { return exec.Command("docker", "unpause", "m1-db2", "m1-db3").Run() }
	paused := true
	defer func() {
		if paused {
			_ = resume()
		}
	}()
	if err := exec.CommandContext(ctx, "docker", "pause", "m1-db2", "m1-db3").Run(); err != nil {
		return nil, err
	}
	green, err := a.route(ctx, 3, "green")
	if err != nil {
		return nil, fmt.Errorf("source sync: %w", err)
	}
	for _, data := range []*p.TaskQueueUserData{green, blue} {
		if _, err := a.matching.ReplicateTaskQueueUserData(ctx, &m.ReplicateTaskQueueUserDataRequest{NamespaceId: a.id, TaskQueue: a.queue, UserData: data}); err != nil {
			return nil, err
		}
	}
	if err := a.publications(ctx, green, green, blue); err != nil {
		return nil, err
	}
	probe, cancel := context.WithTimeout(ctx, 2*time.Second)
	err = b.verifyDisk(probe, prior.Version, blue)
	cancel()
	if err == nil || strings.Contains(err.Error(), "Cassandra queue version") {
		return nil, fmt.Errorf("unexpected quorum read during pause: %v", err)
	}
	fmt.Println("destination quorum read failed", err)
	log := filepath.Join(os.Getenv("RESULTS"), "namespace-logs", "standby-worker-before-lag.log")
	limit, stop := context.WithTimeout(ctx, 45*time.Second)
	defer stop()
	for {
		data, err := os.ReadFile(log)
		if err != nil {
			return nil, err
		}
		if strings.Contains(string(data), "unable to process task queue metadata replication task, "+a.queue) {
			fmt.Println("standby Worker observed failed delivery", a.queue)
			break
		}
		select {
		case <-limit.Done():
			return nil, fmt.Errorf("no failed delivery for %s", a.queue)
		case <-time.After(100 * time.Millisecond):
		}
	}
	var legacy map[string]int64
	var raw []byte
	var meta p.QueueMetadata
	if err := a.cassandra.session.Query(`SELECT cluster_ack_level, data FROM queue_metadata WHERE queue_type=1`).WithContext(ctx).Scan(&legacy, &raw); err != nil {
		return nil, err
	}
	if err := protojson.Unmarshal(raw, &meta); err != nil || legacy[b.name] != baseline || meta.ClusterAckLevels[b.name] != baseline || baseline < 1 {
		return nil, fmt.Errorf("unsafe acknowledgment %v %v expected %d: %v", legacy, meta.ClusterAckLevels, baseline, err)
	}
	fmt.Printf("source ack held at %d through outage with pending high watermark %d\n", baseline, a.cassandra.lastID)
	if err := resume(); err != nil {
		return nil, err
	}
	paused = false
	// A timed-out apply may have committed. Never replay it from this fixture.
	b.cassandra.consistency = gocql.All
	if err := awaitRestore(ctx, "destination readback at ALL", func(ctx context.Context) error {
		root, err := b.read(ctx, 0, enums.TASK_QUEUE_TYPE_WORKFLOW, true)
		if err != nil {
			return err
		}
		if !proto.Equal(root.Data, blue) && !proto.Equal(root.Data, green) {
			return fmt.Errorf("unexpected readback %v", root)
		}
		if err := b.verifyDisk(ctx, root.Version, root.Data); err != nil {
			return err
		}
		fmt.Printf("first consistent readback version=%d green=%t\n", root.Version, proto.Equal(root.Data, green))
		return nil
	}); err != nil {
		return nil, err
	}
	if err := a.cassandra.committed(ctx, b.name, "recovered"); err != nil {
		return nil, err
	}
	for _, c := range []queueReplica{a, b} {
		c.cassandra.consistency = gocql.All
		if err := awaitRestore(ctx, c.name+" converged on disk and six loaded partitions", func(ctx context.Context) error { return c.verify(ctx, green, true) }); err != nil {
			return nil, err
		}
		var count int64
		if err := c.cassandra.session.Query(`SELECT count(*) FROM queue WHERE queue_type=-1`).Consistency(gocql.All).WithContext(ctx).Scan(&count); err != nil || count != 0 {
			return nil, fmt.Errorf("%s persisted DLQ count %d: %v", c.name, count, err)
		}
		if letters, err := deadLetters(ctx, c.conn); err != nil || len(letters) != 0 {
			return nil, fmt.Errorf("%s admin DLQ %v: %v", c.name, letters, err)
		}
		fmt.Println(c.name, "empty persisted and admin DLQ")
	}
	return green, nil
}
