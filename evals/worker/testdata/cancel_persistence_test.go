package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	serverenums "go.temporal.io/server/api/enums/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	tokens "go.temporal.io/server/api/token/v1"
	"google.golang.org/protobuf/proto"
)

func TestCancelTaskPersistence(t *testing.T) {
	side := os.Getenv("HISTORY_IMPL")
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" || (side != cluster.Go && side != cluster.Rust) || os.Getenv("DBNAME") != "cancel_flag_"+side {
		t.Fatal("requires disposable Actions PostgreSQL")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	sql := func(statement string) string {
		t.Helper()
		cmd := exec.CommandContext(ctx, "psql", "-XqAt", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-p", "5432", "-U", os.Getenv("SQL_USER"), "-d", os.Getenv("DBNAME"), "-c", statement)
		cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("capture: %v %s", err, out)
		}
		return strings.TrimSpace(string(out))
	}
	sql(`CREATE TABLE eval_cancel_tasks (data bytea NOT NULL);
CREATE FUNCTION eval_capture_cancel() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN INSERT INTO eval_cancel_tasks VALUES (NEW.data); RETURN NEW; END; $$;
CREATE TRIGGER eval_capture_cancel AFTER INSERT ON history_immediate_tasks
FOR EACH ROW WHEN (NEW.category_id = 7) EXECUTE FUNCTION eval_capture_cancel();`)
	serverEnv, err := serverEnvironment()
	if err != nil {
		t.Fatal(err)
	}
	impl := map[string]string{}
	for _, service := range cluster.Services {
		impl[service] = cluster.Go
	}
	impl["history"] = side
	binaries := map[string]string{cluster.Go: os.Getenv("GO_SERVER"), cluster.Rust: os.Getenv("RUST_SERVER")}
	servers, err := cluster.Start(ctx, cluster.Config{Binaries: binaries, Impl: impl, Env: serverEnv, LogDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer servers.Kill()
	for service, pid := range servers.PIDs() {
		actual, err := os.Readlink(fmt.Sprintf("/proc/%d/exe", pid))
		want, pathErr := filepath.EvalSymlinks(binaries[impl[service]])
		if err != nil || pathErr != nil || actual != want {
			t.Fatalf("%s pid=%d got %s want %s: %v %v", service, pid, actual, want, err, pathErr)
		}
	}
	for _, enabled := range []bool{false, true} {
		name := fmt.Sprintf("cancel-flag-%t", enabled)
		env, err := scenarios.SetupNamespace(ctx, servers, name, false)
		if err != nil {
			t.Fatal(err)
		}
		defer env.Close()
		api := env.Client.WorkflowService()
		desc, err := api.DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: name})
		if err != nil {
			t.Fatal(err)
		}
		for _, path := range []string{"request", "close"} {
			t.Run(name+"/"+path, func(t *testing.T) {
				runCtx, stop := context.WithCancel(ctx)
				defer stop()
				run := newCancelRun(runCtx, t, api, name)
				run.begin("a")
				run.startActivities(1)
				run.signal()
				run.poll()
				wantEvent := enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED
				if path == "request" {
					run.must(run.respond(cancelActivityCommand(5)))
					wantEvent = enumspb.EVENT_TYPE_ACTIVITY_TASK_CANCEL_REQUESTED
				} else {
					run.must(run.respond(completeCommand()))
				}
				history, err := cancelHistory(runCtx, api, name, run.id)
				run.must(err)
				if !cancelHas(history, wantEvent) {
					t.Fatalf("missing %v", wantEvent)
				}
				var started tokens.Task
				run.must(proto.Unmarshal(run.activities["a"], &started))
				if started.Clock == nil || started.ScheduledEventId != 5 || started.WorkflowId != run.id || started.NamespaceId != desc.NamespaceInfo.Id {
					t.Fatal("missing started activity identity")
				}
				count := 0
				for _, encoded := range strings.Fields(sql(`SELECT encode(data,'hex') FROM eval_cancel_tasks`)) {
					data, err := hex.DecodeString(encoded)
					run.must(err)
					var task persistence.OutboundTaskInfo
					run.must(proto.Unmarshal(data, &task))
					if task.WorkflowId != run.id || task.TaskType != serverenums.TASK_TYPE_WORKER_COMMANDS {
						continue
					}
					commands := task.GetWorkerCommandsTask().GetCommands()
					if task.NamespaceId != started.NamespaceId || task.RunId != started.RunId || task.TaskId <= 0 || task.Destination != run.control || len(commands) != 1 || !bytes.Equal(commands[0].GetCancelActivity().GetTaskToken(), run.activities["a"]) {
						t.Fatalf("wrong persisted worker command task %d", task.TaskId)
					}
					count++
				}
				t.Logf("history=%s namespace=%s path=%s persisted=%d", side, name, path, count)
				if (enabled && count != 1) || (!enabled && count != 0) {
					t.Fatalf("enabled=%t persisted=%d", enabled, count)
				}
			})
		}
	}
}
