package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/server/common/persistence/serialization"
	"go.temporal.io/server/service/history/queues"
	"go.temporal.io/server/service/history/tasks"
)

// Read actual data columns. The transfer may be range-deleted after completion,
// so retain its original protobuf for checking the final shard checkpoint.
func checkpoint(ctx context.Context, row storedRun, runID string, transfer *tasks.WorkflowTask, want bool) (*tasks.WorkflowTask, error) {
	sql := "SELECT encode(data, 'hex') FROM shards WHERE shard_id = :shard;"
	if transfer == nil {
		sql += " SELECT encode(data, 'hex') FROM transfer_tasks WHERE shard_id = :shard ORDER BY task_id;"
	}
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-h", os.Getenv("SQL_HOST"),
		"-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"), "-d", os.Getenv("DBNAME"),
		"-v", fmt.Sprintf("shard=%d", row.shard))
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stdin = strings.NewReader(sql)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("checkpoint query: %w: %s", err, out)
	}
	blobs := strings.Fields(string(out))
	if len(blobs) == 0 {
		return nil, fmt.Errorf("missing shard %d", row.shard)
	}
	decode := func(value string) (*commonpb.DataBlob, error) {
		data, err := hex.DecodeString(value)
		return &commonpb.DataBlob{Data: data, EncodingType: enumspb.ENCODING_TYPE_PROTO3}, err
	}
	codec := serialization.NewSerializer()
	blob, err := decode(blobs[0])
	if err != nil {
		return nil, err
	}
	shard, err := codec.ShardInfoFromBlob(blob)
	if err != nil {
		return nil, err
	}
	if shard.RangeId != row.epoch {
		return nil, fmt.Errorf("shard range changed: %d -> %d", row.epoch, shard.RangeId)
	}
	for _, raw := range blobs[1:] {
		blob, err := decode(raw)
		if err != nil {
			return nil, err
		}
		task, err := codec.DeserializeTask(tasks.CategoryTransfer, blob)
		if err != nil {
			return nil, err
		}
		if wt, ok := task.(*tasks.WorkflowTask); ok && wt.RunID == runID && wt.ScheduledEventID == 2 {
			transfer = wt
			break
		}
	}
	if transfer == nil {
		return nil, fmt.Errorf("no persisted transfer for %s", runID)
	}
	state := shard.QueueStates[tasks.CategoryIDTransfer]
	if acked := state != nil && queues.IsTaskAcked(transfer, state); acked != want {
		return nil, fmt.Errorf("transfer %d acked=%v want %v", transfer.TaskID, acked, want)
	}
	fmt.Printf("shard %d range %d transfer %d acked=%v\n", row.shard, row.epoch, transfer.TaskID, want)
	return transfer, nil
}

func QueueCrash(impl, dir string) Scenario {
	return Scenario{Name: "queue_crash", Once: true, Run: func(ctx context.Context, e *Env) error {
		ns, err := e.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: e.Namespace})
		if err != nil {
			return err
		}
		namespace := ns.GetNamespaceInfo().GetId()
		queue := "crash-" + uuid.NewString()
		input := uuid.NewString()
		run, err := e.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: queue}, completeWorkflow, input)
		if err != nil {
			return err
		}
		wait := func(marker string) error {
			return eventually(ctx, 45*time.Second, func() error {
				id, err := os.ReadFile(filepath.Join(dir, marker))
				if err != nil {
					return err
				}
				return equal(marker, string(id), run.GetRunID())
			})
		}
		if err := wait("accepted"); err != nil {
			return err
		}
		if err := e.Cluster.CrashHistory(ctx); err != nil {
			return err
		}
		before, err := inspectRun(ctx, namespace, run)
		if err != nil {
			return err
		}
		task, err := checkpoint(ctx, before, run.GetRunID(), nil, false)
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dir, "restart"), nil, 0600); err != nil {
			return err
		}
		if err := e.Cluster.StartService(ctx, "history"); err != nil {
			return err
		}
		if err := wait("redelivered"); err != nil {
			return err
		}
		after, err := inspectRun(ctx, namespace, run)
		if err != nil {
			return err
		}
		if after.shard != before.shard || after.epoch <= before.epoch {
			return fmt.Errorf("failed ownership change %+v -> %+v", before, after)
		}
		fence := exec.CommandContext(ctx, filepath.Join(os.Getenv("RUNNER_TEMP"), "fence"), fmt.Sprint(before.shard), strconv.FormatInt(before.epoch, 10))
		out, err := fence.CombinedOutput()
		if err != nil {
			return fmt.Errorf("SQL fencing: %w: %s", err, out)
		}
		fmt.Print(string(out))
		w := worker.New(e.Client, queue, worker.Options{})
		w.RegisterWorkflow(completeWorkflow)
		if err := w.Start(); err != nil {
			return err
		}
		defer w.Stop()
		var result string
		if err := run.Get(ctx, &result); err != nil {
			return err
		}
		if err := equal("redelivered result", result, "completed:"+input); err != nil {
			return err
		}
		if err := eventually(ctx, 60*time.Second, func() error {
			_, err := checkpoint(ctx, after, run.GetRunID(), task, true)
			return err
		}); err != nil {
			return err
		}
		return reread(ctx, e.Namespace, namespace, run, impl, after, result)
	}}
}
