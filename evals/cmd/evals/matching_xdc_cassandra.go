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
	session *gocql.Session
	lastID  int64
}

func openQueueCassandra(name string) (*queueCassandra, error) {
	config := gocql.NewCluster("127.0.0.1")
	config.Keyspace = "global_" + name
	config.NumConns = 1
	config.Consistency = gocql.LocalQuorum
	session, err := config.CreateSession()
	if err != nil {
		return nil, err
	}
	return &queueCassandra{session: session, lastID: -1}, nil
}

func (db *queueCassandra) verify(ctx context.Context, id, queue string, version int64, want *p.TaskQueueUserData) error {
	ns, err := gocql.ParseUUID(id)
	if err != nil {
		return err
	}
	var data []byte
	var stored int64
	if err := db.session.Query(`SELECT data, version FROM task_queue_user_data WHERE namespace_id=? AND build_id='' AND task_queue_name=?`, ns, queue).WithContext(ctx).Scan(&data, &stored); err != nil {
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
		if err := db.session.Query(`SELECT message_id FROM queue WHERE queue_type=1 ORDER BY message_id DESC LIMIT 1`).WithContext(ctx).Scan(&db.lastID); err != nil {
			return err
		}
	}
	return awaitRestore(ctx, fmt.Sprintf("%s Cassandra source acknowledged through %d", label, db.lastID), func(ctx context.Context) error {
		var legacy map[string]int64
		var data []byte
		if err := db.session.Query(`SELECT cluster_ack_level, data FROM queue_metadata WHERE queue_type=1`).WithContext(ctx).Scan(&legacy, &data); err != nil {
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
