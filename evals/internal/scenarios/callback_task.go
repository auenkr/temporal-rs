package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"slices"
	"strings"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/client"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	callbackpb "go.temporal.io/server/chasm/lib/callback/gen/callbackpb/v1"
	workflowpb "go.temporal.io/server/chasm/lib/workflow/gen/workflowpb/v1"
	"google.golang.org/protobuf/proto"
)

// Inspect the physical task while the HTTP receiver has not acknowledged
// delivery yet. Success removes the logical task from the callback node.
func inspectInvocation(ctx context.Context, ns string, run client.WorkflowRun, destination, route string, attempt int32) error {
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-F", " ", "-v", "ON_ERROR_STOP=1",
		"-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"),
		"-d", os.Getenv("DBNAME"), "-v", "ns="+ns, "-v", "wid="+run.GetID(), "-v", "rid="+run.GetRunID())
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stdin = strings.NewReader(`SELECT encode(c.chasm_path,'hex'),encode(c.metadata,'hex'),encode(t.data,'hex'),encode(c.data,'hex')
FROM chasm_node_maps c JOIN history_immediate_tasks t USING (shard_id)
WHERE c.namespace_id=uuid_send(:'ns'::uuid) AND c.workflow_id=:'wid' AND c.run_id=uuid_send(:'rid'::uuid)
AND starts_with(convert_from(c.chasm_path,'UTF8'),'Callbacks#') AND t.category_id=7;`)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("inspect outbound tasks: %w (%s)", err, out)
	}
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 4 {
			continue
		}
		state, err := decodeCallback(fields[3])
		if err != nil {
			return err
		}
		if state.GetCallback().GetNexus().GetUrl() != destination+route || state.Attempt != attempt || state.Status != callbackpb.CALLBACK_STATUS_SCHEDULED {
			continue
		}
		raw, err := hex.DecodeString(fields[2])
		if err != nil {
			return err
		}
		var physical persistencepb.OutboundTaskInfo
		if err := proto.Unmarshal(raw, &physical); err != nil {
			return err
		}
		if physical.NamespaceId != ns || physical.WorkflowId != run.GetID() || physical.RunId != run.GetRunID() {
			continue
		}
		info := physical.GetChasmTaskInfo()
		if info.GetTypeId() != chasm.GenerateTypeID("callback.invoke") {
			continue
		}
		key, err := hex.DecodeString(fields[0])
		if err != nil {
			return err
		}
		path, err := chasm.DefaultPathEncoder.Decode(string(key))
		if err != nil {
			return err
		}
		raw, err = hex.DecodeString(fields[1])
		if err != nil {
			return err
		}
		var node persistencepb.ChasmNodeMetadata
		if err := proto.Unmarshal(raw, &node); err != nil {
			return err
		}
		if len(path) != 2 || !slices.Equal(path, info.Path) || physical.Destination != destination ||
			node.InitialVersionedTransition == nil || !proto.Equal(node.InitialVersionedTransition, info.ComponentInitialVersionedTransition) ||
			info.TaskVersionedTransition == nil {
			continue
		}
		for _, logical := range node.GetComponentAttributes().GetSideEffectTasks() {
			if logical.TypeId != info.TypeId || logical.Destination != destination ||
				!proto.Equal(logical.VersionedTransition, info.TaskVersionedTransition) ||
				logical.VersionedTransitionOffset != info.TaskVersionedTransitionOffset {
				continue
			}
			var task callbackpb.InvocationTask
			if err := proto.Unmarshal(logical.Data.GetData(), &task); err != nil {
				return err
			}
			if task.Attempt != attempt {
				return fmt.Errorf("unexpected invocation attempt %d", task.Attempt)
			}
			fmt.Printf("verified callback.invoke task %d transition %v offset %d before HTTP acknowledgement\n", physical.TaskId, info.TaskVersionedTransition, info.TaskVersionedTransitionOffset)
			return nil
		}
	}
	return fmt.Errorf("no matching logical and physical callback invocation for %s", run.GetRunID())
}

func inspectStatuses(ctx context.Context, ns string, run client.WorkflowRun, primary, sibling string, terminal bool) (time.Time, error) {
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-v", "ON_ERROR_STOP=1",
		"-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"),
		"-d", os.Getenv("DBNAME"), "-v", "ns="+ns, "-v", "wid="+run.GetID(), "-v", "rid="+run.GetRunID())
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stdin = strings.NewReader(`SELECT encode(data,'hex') FROM chasm_node_maps
WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid' AND run_id=uuid_send(:'rid'::uuid)
AND starts_with(convert_from(chasm_path,'UTF8'),'Callbacks#');`)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return time.Time{}, fmt.Errorf("inspect callback: %w (%s)", err, out)
	}
	states := map[string]*callbackpb.CallbackState{}
	for _, encoded := range strings.Fields(string(out)) {
		state, err := decodeCallback(encoded)
		if err != nil {
			return time.Time{}, err
		}
		url := state.GetCallback().GetNexus().GetUrl()
		if states[url] != nil || (url != primary && (sibling == "" || url != sibling)) {
			return time.Time{}, fmt.Errorf("unexpected or duplicate callback URL for %s", run.GetRunID())
		}
		states[url] = state
	}
	if sibling != "" {
		if err := verifySuccess(states[sibling], 1); err != nil {
			return time.Time{}, fmt.Errorf("successful sibling: %w", err)
		}
	}
	state := states[primary]
	if terminal {
		return time.Time{}, verifySuccess(state, 2)
	}
	if state.GetStatus() != callbackpb.CALLBACK_STATUS_BACKING_OFF || state.Attempt != 1 ||
		state.LastAttemptFailure == nil || state.NextAttemptScheduleTime == nil {
		return time.Time{}, fmt.Errorf("callback status %v attempt %d, expected durable first backoff", state.GetStatus(), state.GetAttempt())
	}
	return state.NextAttemptScheduleTime.AsTime(), nil
}

func decodeCallback(encoded string) (*callbackpb.CallbackState, error) {
	raw, err := hex.DecodeString(encoded)
	if err != nil {
		return nil, err
	}
	var state callbackpb.CallbackState
	if err := proto.Unmarshal(raw, &state); err != nil {
		return nil, err
	}
	return &state, nil
}

func verifySuccess(state *callbackpb.CallbackState, attempts int32) error {
	if state.GetStatus() != callbackpb.CALLBACK_STATUS_SUCCEEDED || state.Attempt != attempts ||
		state.LastAttemptFailure != nil || state.NextAttemptScheduleTime != nil || state.LastAttemptCompleteTime == nil {
		return fmt.Errorf("callback status %v attempt %d, expected success after %d", state.GetStatus(), state.GetAttempt(), attempts)
	}
	return nil
}

func inspectCallbackTimer(ctx context.Context, run client.WorkflowRun, due time.Time) error {
	rows, err := chainSQL(ctx, run.GetRunID(), timersInQueue)
	if err != nil {
		return err
	}
	for _, row := range strings.Fields(rows) {
		data, err := hex.DecodeString(row)
		if err != nil {
			return err
		}
		var timer persistencepb.TimerTaskInfo
		if err := proto.Unmarshal(data, &timer); err != nil {
			return err
		}
		if timer.GetTaskType() != enumsspb.TASK_TYPE_CHASM_PURE || timer.GetRunId() != run.GetRunID() {
			continue
		}
		physical := timer.GetVisibilityTime().AsTime()
		fmt.Printf("callback timer logical=%s physical=%s delta=%s\n", due, physical, physical.Sub(due))
		if physical.UnixMilli() <= due.UnixMilli() {
			return fmt.Errorf("expected the physical key to round forward")
		}
		return nil
	}
	return fmt.Errorf("missing physical callback timer for %s", run.GetRunID())
}

// Check the root accounting and original request identity before a worker can close the run.
func callbackRows(ctx context.Context, ns string, run client.WorkflowRun) (map[string]string, error) {
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-F", " ", "-v", "ON_ERROR_STOP=1",
		"-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"),
		"-d", os.Getenv("DBNAME"), "-v", "ns="+ns, "-v", "wid="+run.GetID(), "-v", "rid="+run.GetRunID())
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stdin = strings.NewReader(`SELECT coalesce(nullif(convert_from(chasm_path,'UTF8'),''),'root'),encode(data,'hex')
FROM chasm_node_maps WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid' AND run_id=uuid_send(:'rid'::uuid)
AND data IS NOT NULL;`)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("inspect registration: %w (%s)", err, out)
	}
	rows := map[string]string{}
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		key, data, ok := strings.Cut(line, " ")
		if ok {
			rows[key] = data
		}
	}
	return rows, nil
}

func inspectRegistration(ctx context.Context, ns string, run client.WorkflowRun, requestID string, callbacks []*commonpb.Callback) error {
	rows, err := callbackRows(ctx, ns, run)
	if err != nil {
		return err
	}
	var size int64
	for i, cb := range callbacks {
		size += int64(proto.Size(cb))
		key := fmt.Sprintf("Callbacks#%s-%d", requestID, i)
		state, err := decodeCallback(rows[key])
		if err != nil {
			return err
		}
		if state.GetRequestId() != requestID || state.GetRegistrationTime() == nil || state.GetStatus() != callbackpb.CALLBACK_STATUS_STANDBY ||
			state.GetAttempt() != 0 || state.GetCallback().GetNexus().GetUrl() != cb.GetNexus().GetUrl() ||
			!maps.Equal(state.GetCallback().GetNexus().GetHeader(), cb.GetNexus().GetHeader()) {
			return fmt.Errorf("unexpected standby callback at %s: %v", key, state)
		}
	}
	raw, err := hex.DecodeString(rows["root"])
	if err != nil {
		return err
	}
	var root workflowpb.WorkflowState
	if err := proto.Unmarshal(raw, &root); err != nil {
		return err
	}
	meta := root.GetCallbackMetadata()
	if meta.GetTotalCallbacksCount() != int64(len(callbacks)) || meta.GetTotalCallbacksSize() != size {
		return fmt.Errorf("callback accounting %v, want %d callbacks and %d bytes", meta, len(callbacks), size)
	}
	return nil
}
