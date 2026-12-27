package scenarios

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	schedulerpb "go.temporal.io/server/chasm/lib/scheduler/gen/schedulerpb/v1"
	"google.golang.org/protobuf/proto"
)

// One statement gives the root and every retained execution the same snapshot.
// Never use a service client or change the scenario verdict here.
func observeScheduler(ns, id, seed string, first time.Time, period time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-F", "|", "-v", "ON_ERROR_STOP=1", "-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"), "-d", os.Getenv("DBNAME"), "-v", "ns="+ns, "-v", "wid="+id)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"), "PGOPTIONS=-c default_transaction_read_only=on")
	cmd.Stdin = strings.NewReader(`SELECT e.workflow_id,encode(e.run_id,'hex'),encode(c.data,'hex'),statement_timestamp()
FROM executions e LEFT JOIN chasm_node_maps c ON e.shard_id=c.shard_id AND e.namespace_id=c.namespace_id AND e.workflow_id=c.workflow_id AND e.run_id=c.run_id AND octet_length(c.chasm_path)=0
WHERE e.namespace_id=uuid_send(:'ns'::uuid) AND (e.workflow_id=:'wid' OR starts_with(e.workflow_id,:'wid'||'-target-'))
ORDER BY 1,2;`)
	out, err := cmd.Output()
	if err != nil {
		fmt.Println("snapshot error", err)
		return
	}
	targets := map[string][]string{}
	recorded := map[string][]string{}
	roots := []string{}
	var stamp string
	var state schedulerpb.SchedulerState
	for _, row := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		f := strings.Split(row, "|")
		if len(f) != 4 {
			fmt.Println("snapshot missing or malformed")
			return
		}
		stamp = f[3]
		if f[0] != id {
			targets[f[0]] = append(targets[f[0]], f[1])
			continue
		}
		roots = append(roots, f[1])
		data, err := hex.DecodeString(f[2])
		if err != nil || len(data) == 0 || proto.Unmarshal(data, &state) != nil {
			fmt.Println("snapshot invalid root")
			return
		}
		for _, action := range state.GetInfo().GetRecentActions() {
			start := action.GetStartWorkflowResult()
			key := start.GetWorkflowId()
			recorded[key] = append(recorded[key], strings.ReplaceAll(start.GetRunId(), "-", ""))
		}
	}
	duplicates, caught, matched := 0, 0, 0
	for _, ids := range targets {
		duplicates += len(ids) - 1
	}
	for i := 1; i <= 2; i++ {
		key := id + "-target-" + first.Add(time.Duration(i)*period).UTC().Format(time.RFC3339)
		if len(targets[key]) > 0 {
			caught++
			if len(targets[key]) == 1 && len(recorded[key]) == 1 && targets[key][0] == recorded[key][0] {
				matched++
			}
		}
	}
	data, _ := json.Marshal(map[string]any{"at": stamp, "first": first, "seed": seed, "roots": roots, "closed": state.GetClosed(), "actions": state.GetInfo().GetActionCount(), "targets": targets, "recorded": recorded, "duplicates": duplicates, "caught": caught, "matched": matched})
	fmt.Printf("durable %s\n", data)
}
