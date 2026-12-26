package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"strings"

	"github.com/gocql/gocql"
	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	p "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// Read directly from the two independent primary keyspaces. Never use an
// application read to establish whether a cache update made it to storage.
type queueCassandra struct {
	session     *gocql.Session
	lastID      int64
	consistency gocql.Consistency
}

func queueCassandraSeed(name string) string {
	if os.Getenv("MATCHING_DEST_QUORUM") == "true" && name == "active" {
		return "172.29.48.14"
	}
	if os.Getenv("MATCHING_RF3") == "true" {
		return "172.29.48.11"
	}
	return "127.0.0.1"
}

func openQueueCassandra(name string) (*queueCassandra, error) {
	config := gocql.NewCluster(queueCassandraSeed(name))
	config.Keyspace = "global_" + name
	config.NumConns = 1
	config.Consistency = gocql.LocalQuorum
	session, err := config.CreateSession()
	if err != nil {
		return nil, err
	}
	if os.Getenv("MATCHING_RF3") == "true" {
		rf := "3"
		if os.Getenv("MATCHING_DEST_QUORUM") == "true" && name == "active" {
			rf = "1"
		}
		var replication map[string]string
		err := session.Query(`SELECT replication FROM system_schema.keyspaces WHERE keyspace_name=?`, config.Keyspace).Consistency(gocql.One).Scan(&replication)
		if err != nil || replication["replication_factor"] != rf {
			session.Close()
			return nil, fmt.Errorf("%s expected RF%s, got %v: %v", config.Keyspace, rf, replication, err)
		}
		fmt.Printf("%s Cassandra RF%s verified\n", config.Keyspace, rf)
	}
	return &queueCassandra{session: session, lastID: -1, consistency: gocql.LocalQuorum}, nil
}

func (db *queueCassandra) verify(ctx context.Context, id, queue string, version int64, want *p.TaskQueueUserData) error {
	ns, err := gocql.ParseUUID(id)
	if err != nil {
		return err
	}
	var data []byte
	var stored int64
	if err := db.session.Query(`SELECT data, version FROM task_queue_user_data WHERE namespace_id=? AND build_id='' AND task_queue_name=?`, ns, queue).Consistency(db.consistency).WithContext(ctx).Scan(&data, &stored); err != nil {
		return err
	}
	var got p.TaskQueueUserData
	if err := proto.Unmarshal(data, &got); err != nil {
		return err
	}
	if stored != version || !proto.Equal(&got, want) {
		return fmt.Errorf("Cassandra queue version %d data %v, want %d %v", stored, &got, version, want)
	}
	return nil
}

func (c queueReplica) publicationRows(ctx context.Context) (string, error) {
	if c.cassandra == nil {
		return c.sql(ctx, "SELECT encode(message_payload,'hex') FROM queue WHERE queue_type=1 ORDER BY message_id")
	}
	iter := c.cassandra.session.Query(`SELECT message_id, message_payload FROM queue WHERE queue_type=1 ORDER BY message_id ASC`).WithContext(ctx).Iter()
	var rows []string
	var id int64
	var data []byte
	for iter.Scan(&id, &data) {
		rows = append(rows, hex.EncodeToString(data))
		c.cassandra.lastID = id
	}
	return strings.Join(rows, "\n"), iter.Close()
}

func (db *queueCassandra) committed(ctx context.Context, remote, label string) error {
	// Capture the high watermark before restarting the consumer. Acknowledged
	// messages may be deleted before the next metadata poll.
	if db.lastID < 0 {
		if err := db.session.Query(`SELECT message_id FROM queue WHERE queue_type=1 ORDER BY message_id DESC LIMIT 1`).Consistency(db.consistency).WithContext(ctx).Scan(&db.lastID); err != nil {
			return err
		}
	}
	return awaitRestore(ctx, fmt.Sprintf("%s Cassandra source acknowledged through %d", label, db.lastID), func(ctx context.Context) error {
		var legacy map[string]int64
		var data []byte
		if err := db.session.Query(`SELECT cluster_ack_level, data FROM queue_metadata WHERE queue_type=1`).Consistency(db.consistency).WithContext(ctx).Scan(&legacy, &data); err != nil {
			return err
		}
		var meta p.QueueMetadata
		if err := protojson.Unmarshal(data, &meta); err != nil {
			return err
		}
		ack, ok := meta.ClusterAckLevels[remote]
		old, present := legacy[remote]
		if !ok || !present || ack < db.lastID || old != ack {
			return fmt.Errorf("Cassandra metadata %v legacy %v, want %s >= %d", meta.ClusterAckLevels, legacy, remote, db.lastID)
		}
		return nil
	})
}

func (c queueReplica) verifyVisibility(ctx context.Context, workflow, run string) error {
	for _, id := range []string{c.id, workflow, run} {
		if err := uuid.Validate(id); err != nil {
			return err
		}
	}
	query := fmt.Sprintf("SELECT count(*) FROM executions_visibility WHERE namespace_id='%s' AND workflow_id='%s' AND run_id='%s' AND status=%d AND close_time IS NOT NULL", c.id, workflow, run, enums.WORKFLOW_EXECUTION_STATUS_TERMINATED)
	return awaitRestore(ctx, "PostgreSQL visibility recorded terminated run "+run, func(ctx context.Context) error {
		cmd := exec.CommandContext(ctx, "psql", "-X", "-At", "-h", os.Getenv("SQL_HOST"), "-U", os.Getenv("SQL_USER"), "-d", "visibility_"+c.name, "-c", query)
		cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
		out, err := cmd.CombinedOutput()
		if err != nil || strings.TrimSpace(string(out)) != "1" {
			return fmt.Errorf("visibility query %q: %v", out, err)
		}
		return nil
	})
}

func changeQueueRing(ctx context.Context, action string) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("MATCHING_RF3") != "true" || (action != "loss" && action != "recovery") {
		return fmt.Errorf("replica changes require the disposable RF3 fixture")
	}
	cmd := exec.CommandContext(ctx, "bash", "matching/testdata/cassandra/ring.sh", action)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("ring %s: %w", action, err)
	}
	fmt.Println("Cassandra replica transition complete", action)
	return nil
}

// Do not retry a write after a transport error. Recheck the original ack and
// DLQs first, then publish a fresh revision from the promoted cluster.
func verifyReturnedReplica(ctx context.Context, a, b queueReplica, name string, green *p.TaskQueueUserData) error {
	for _, c := range []queueReplica{a, b} {
		c.cassandra.consistency = gocql.All
	}
	if err := a.cassandra.committed(ctx, b.name, "after rejoin"); err != nil {
		return err
	}
	for _, c := range []queueReplica{a, b} {
		if err := awaitRestore(ctx, c.name+" empty Cassandra DLQ at ALL", func(ctx context.Context) error {
			var count int64
			if err := c.cassandra.session.Query(`SELECT count(*) FROM queue WHERE queue_type=-1`).Consistency(gocql.All).WithContext(ctx).Scan(&count); err != nil {
				return err
			}
			if count != 0 {
				return fmt.Errorf("%d dead letters", count)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	// Go can unload idle Activity partitions during failover and ring startup.
	// Establish the old snapshot again before measuring live reverse propagation.
	for _, c := range []queueReplica{a, b} {
		if err := awaitRestore(ctx, c.name+" green before reverse publication at ALL", func(ctx context.Context) error {
			return c.verify(ctx, green, false)
		}); err != nil {
			return err
		}
	}
	fresh, err := b.route(ctx, 5, "green")
	if err != nil {
		return fmt.Errorf("reverse publish: %w", err)
	}
	if err := b.cassandra.committed(ctx, a.name, "reverse revision 5"); err != nil {
		return err
	}
	for _, c := range []queueReplica{a, b} {
		if err := awaitRestore(ctx, c.name+" reverse revision 5 on disk at ALL and six partitions", func(ctx context.Context) error {
			return c.verify(ctx, fresh, true)
		}); err != nil {
			return err
		}
		if letters, err := deadLetters(ctx, c.conn); err != nil || len(letters) != 0 {
			return fmt.Errorf("%s DLQ after reverse publication %v: %v", c.name, letters, err)
		}
	}
	return b.dispatchGreen(ctx, name)
}
