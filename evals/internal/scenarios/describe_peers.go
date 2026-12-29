package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
)

func HistorySidecars() bool {
	mode := os.Getenv("EVALS_SCENARIO")
	return os.Getenv("HISTORY_PEERS") != "" && os.Getenv("HISTORY_TRACE") == "true" &&
		(mode == "all" || mode == "history_peer_sidecars")
}

// Read the current run without adding a Describe to the strict RPC inventory.
func readBeforeDelete(ctx context.Context, namespace, id, run string, running bool) (map[string]any, error) {
	row, err := chainSQL(ctx, id, `SELECT encode(namespace_id,'hex')::uuid, encode(run_id,'hex')::uuid, status
FROM current_executions JOIN executions USING (shard_id, namespace_id, workflow_id, run_id)
WHERE workflow_id=:'wid';`)
	want := enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	if running {
		want = enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
	}
	fields := strings.Split(row, "|")
	if err != nil || len(fields) != 3 || fields[1] != run || fields[2] != fmt.Sprint(int32(want)) {
		return nil, fmt.Errorf("expected current %s %v, got %q: %v", run, want, row, err)
	}
	return map[string]any{"namespace": namespace, "ns": fields[0], "workflow": id, "run": run,
		"running": running, "status": fields[2]}, nil
}

func writeDeleted(ctx context.Context, record map[string]any, id, run string, missing *serviceerror.NotFound, count int64) error {
	rows, err := chainSQL(ctx, id, `SELECT (SELECT count(*) FROM executions WHERE workflow_id=:'wid'),
(SELECT count(*) FROM current_executions WHERE workflow_id=:'wid');`)
	if err != nil || rows != "0|0" {
		return fmt.Errorf("expected absent execution and pointer, got %q: %v", rows, err)
	}
	record["rows"], record["visibility"] = rows, count
	record["type"], record["sdk"] = fmt.Sprintf("%T", missing), serviceerror.ToStatus(missing).Proto()
	data, err := json.Marshal(record)
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(os.Getenv("HISTORY_PEERS"), "deleted-"+run+".json"), data, 0600)
}
