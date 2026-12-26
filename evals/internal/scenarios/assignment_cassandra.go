package scenarios

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/gocql/gocql"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
)

// The assignment queue is versioned, so its physical name contains the logical
// queue and the winning build. Only scan the disposable single-node keyspaces.
func wantStoredAssignment(ctx context.Context, queue, workflowID, runID string) error {
	if os.Getenv("MATCHING_CASSANDRA_CONFIG") == "" {
		return wantStoredTask(ctx, queue)
	}
	keyspace := os.Getenv("DBNAME")
	if keyspace != "temporal_build_handoff_go" && keyspace != "temporal_build_handoff_rust" {
		return fmt.Errorf("unexpected Cassandra assignment keyspace %q", keyspace)
	}
	config := gocql.NewCluster("127.0.0.1")
	config.Keyspace = keyspace
	config.DisableInitialHostLookup = true
	session, err := config.CreateSession()
	if err != nil {
		return err
	}
	defer session.Close()
	return eventually(ctx, 20*time.Second, func() error {
		count := 0
		for _, table := range []string{"tasks", "tasks_v2"} {
			rows := session.Query("SELECT task_queue_name, task_id, task FROM " + table).WithContext(ctx).Iter()
			var name string
			var id int64
			var payload []byte
			for rows.Scan(&name, &id, &payload) {
				if !strings.Contains(name, queue) || len(payload) == 0 {
					continue
				}
				var task persistence.AllocatedTaskInfo
				if proto.Unmarshal(payload, &task) != nil || task.GetTaskId() != id || task.GetData().GetWorkflowId() != workflowID || task.GetData().GetRunId() != runID {
					_ = rows.Close()
					return fmt.Errorf("unexpected assignment payload in %s task %d", table, id)
				}
				count++
			}
			if err := rows.Close(); err != nil {
				return err
			}
		}
		if count != 1 {
			return fmt.Errorf("expected one persisted Cassandra assignment, found %d", count)
		}
		return nil
	})
}
