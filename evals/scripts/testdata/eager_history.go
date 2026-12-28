// Read closed activity histories from the disposable PostgreSQL databases.
package main

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"

	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"google.golang.org/protobuf/proto"
)

type proof struct {
	Scenario, Run, Activity, Route string
	Scheduled, Started, Completed  int64
	Next, Version                  int64
}

func require(ok bool, p proof, detail string) {
	if !ok {
		panic(fmt.Sprintf("%+v: %s", p, detail))
	}
}

func inspect(db string, p *proof) {
	cmd := exec.Command("psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-v", "rid="+p.Run,
		"-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"), "-d", db)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stderr = os.Stderr
	cmd.Stdin = strings.NewReader(`BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SELECT 'execution',next_event_id,db_record_version FROM executions WHERE run_id=uuid_send(:'rid'::uuid)
AND NOT EXISTS (SELECT FROM activity_info_maps WHERE run_id=uuid_send(:'rid'::uuid))
AND (SELECT count(*) FROM history_tree WHERE tree_id=uuid_send(:'rid'::uuid))=1;
SELECT node_id,encode(data,'hex') FROM history_node WHERE tree_id=uuid_send(:'rid'::uuid) ORDER BY node_id;
COMMIT;`)
	out, err := cmd.Output()
	if err != nil {
		panic(err)
	}
	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	meta := strings.Split(lines[0], "|")
	require(len(meta) == 3 && meta[0] == "execution", *p, "missing execution metadata")
	p.Next, err = strconv.ParseInt(meta[1], 10, 64)
	require(err == nil && p.Next > 1, *p, "invalid next event")
	p.Version, err = strconv.ParseInt(meta[2], 10, 64)
	require(err == nil && p.Version > 0, *p, "invalid record version or pending activity")
	var last enumspb.EventType
	var scheduled bool
	next := int64(1)
	for _, line := range lines[1:] {
		node, encoded, ok := strings.Cut(line, "|")
		require(ok && node == strconv.FormatInt(next, 10), *p, "noncontiguous node")
		data, err := hex.DecodeString(encoded)
		var batch historypb.History
		require(err == nil && proto.Unmarshal(data, &batch) == nil && len(batch.Events) > 0, *p, "invalid event batch")
		for _, e := range batch.Events {
			require(e.EventId == next, *p, "noncontiguous history")
			next++
			last = e.EventType
			switch last {
			case enumspb.EVENT_TYPE_ACTIVITY_TASK_SCHEDULED:
				a := e.GetActivityTaskScheduledEventAttributes()
				require(!scheduled && e.EventId == p.Scheduled && a.GetActivityId() == p.Activity, *p, "schedule mismatch")
				scheduled = true
			case enumspb.EVENT_TYPE_ACTIVITY_TASK_STARTED:
				a := e.GetActivityTaskStartedEventAttributes()
				require(scheduled && p.Started == 0 && a.GetScheduledEventId() == p.Scheduled && a.GetAttempt() == 1, *p, "start mismatch")
				p.Started = e.EventId
			case enumspb.EVENT_TYPE_ACTIVITY_TASK_COMPLETED:
				a := e.GetActivityTaskCompletedEventAttributes()
				require(p.Started > 0 && p.Completed == 0 && a.GetScheduledEventId() == p.Scheduled && a.GetStartedEventId() == p.Started, *p, "completion mismatch")
				p.Completed = e.EventId
			case enumspb.EVENT_TYPE_ACTIVITY_TASK_TIMED_OUT, enumspb.EVENT_TYPE_ACTIVITY_TASK_FAILED, enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCELED:
				panic("unexpected activity terminal event")
			}
		}
	}
	want := enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED
	if p.Scenario == "cancellation" {
		want = enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_CANCELED
	}
	require(last == want && next == p.Next && p.Completed > p.Started, *p, "missing terminal event or wrong next event")
}

func main() {
	var rows []proof
	if err := json.NewDecoder(os.Stdin).Decode(&rows); err != nil {
		panic(err)
	}
	for i := range rows {
		inspect(os.Args[1], &rows[i])
	}
	if err := json.NewEncoder(os.Stdout).Encode(rows); err != nil {
		panic(err)
	}
}
