package scenarios

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"

	workflowpb "go.temporal.io/api/workflow/v1"
	callbackpb "go.temporal.io/server/chasm/lib/callback/gen/callbackpb/v1"
	"google.golang.org/protobuf/proto"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

// Read the independent sender database, even if Describe omits the callback.
func (a *automaticCallback) readSender(ctx context.Context, url string) (*callbackpb.CallbackState, error) {
	if _, err := cluster.NexusClientTLS(); err != nil {
		return nil, err
	}
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-v", "ON_ERROR_STOP=1",
		"-h", "127.0.0.1", "-p", "15432", "-U", os.Getenv("SQL_USER"),
		"-d", os.Getenv("DBNAME")+"_sender", "-v", "wid="+a.workflow, "-v", "rid="+a.run)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"), "PGOPTIONS=-c default_transaction_read_only=on")
	cmd.Stdin = strings.NewReader(`SELECT encode(data,'hex') FROM chasm_node_maps
WHERE workflow_id=:'wid' AND run_id=uuid_send(:'rid'::uuid)
AND starts_with(convert_from(chasm_path,'UTF8'),'Callbacks#');`)
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("sender SQL: %w", err)
	}
	rows := strings.Fields(string(out))
	if len(rows) != 1 {
		return nil, fmt.Errorf("sender SQL callback count=%d", len(rows))
	}
	state, err := decodeCallback(rows[0])
	if err != nil {
		return nil, err
	}
	nexus := state.GetCallback().GetNexus()
	if nexus.GetUrl() != url || nexus.GetHeader()["temporal-callback-token"] != a.op.token ||
		state.RequestId == "" || state.RegistrationTime == nil {
		return nil, fmt.Errorf("sender SQL registration or attempt incomplete, status=%v", state.Status)
	}
	return state, nil
}

func (a *automaticCallback) stored(ctx context.Context, attempt int32) (*callbackpb.CallbackState, error) {
	state, err := a.readSender(ctx, a.op.receiver.callback)
	if err != nil {
		return nil, err
	}
	if state.LastAttemptCompleteTime == nil {
		return nil, fmt.Errorf("sender SQL missing completed attempt")
	}
	if attempt == 1 {
		if state.Status != callbackpb.CALLBACK_STATUS_BACKING_OFF || state.Attempt != 1 ||
			state.LastAttemptFailure == nil || state.NextAttemptScheduleTime == nil {
			return nil, fmt.Errorf("sender SQL backoff status=%v attempt=%d", state.Status, state.Attempt)
		}
	} else if err := verifySuccess(state, 2); err != nil {
		return nil, err
	}
	return state, nil
}

func compareSenderState(state *callbackpb.CallbackState, cb *workflowpb.CallbackInfo) error {
	if cb.GetTrigger().GetWorkflowClosed() == nil || cb.RequestId != state.RequestId ||
		cb.GetCallback().GetNexus().GetUrl() != state.GetCallback().GetNexus().GetUrl() ||
		!proto.Equal(cb.RegistrationTime, state.RegistrationTime) ||
		!proto.Equal(cb.LastAttemptCompleteTime, state.LastAttemptCompleteTime) ||
		!proto.Equal(cb.NextAttemptScheduleTime, state.NextAttemptScheduleTime) ||
		!proto.Equal(cb.LastAttemptFailure, state.LastAttemptFailure) {
		return fmt.Errorf("sender Describe and SQL differ at attempt %d", state.Attempt)
	}
	return nil
}
