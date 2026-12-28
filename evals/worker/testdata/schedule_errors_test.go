package scheduler

import (
	"encoding/json"
	"errors"
	"os"
	"testing"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/temporal"
	"google.golang.org/protobuf/proto"
)

// Installed in the pinned scheduler package only on the Actions runner.
func TestExportScheduleErrors(t *testing.T) {
	var rows []map[string]any
	for _, label := range []string{"StartWorkflowExecution", "WatchWorkflow", "RequestCancelWorkflowExecution", "TerminateWorkflowExecution"} {
		for _, err := range []error{
			serviceerror.NewWorkflowExecutionAlreadyStarted("exists", "request", "run"),
			serviceerror.NewAlreadyExists("exists"),
			serviceerror.NewNamespaceNotActive("namespace", "local", "active"),
			serviceerror.NewFailedPrecondition("condition"),
			serviceerror.NewNotFound("missing"),
			serviceerror.NewNamespaceNotFound("namespace"),
			serviceerror.NewInvalidArgument("invalid"),
			serviceerror.NewCanceled("canceled"),
			serviceerror.NewDeadlineExceeded("deadline"),
			serviceerror.NewUnavailable("unavailable"),
			serviceerror.NewInternal("internal"),
			errWrongChain,
		} {
			var app *temporal.ApplicationError
			translated := translateError(err, label)
			if !errors.As(translated, &app) {
				t.Fatal(translated)
			}
			if isUserScheduleError(translated) != (app.Type() == "serviceerror.WorkflowExecutionAlreadyStarted") {
				t.Fatal(app.Type())
			}
			status := serviceerror.ToStatus(err)
			wire, marshalErr := proto.Marshal(status.Proto())
			if marshalErr != nil {
				t.Fatal(marshalErr)
			}
			rows = append(rows, map[string]any{
				"label": label, "code": int(status.Code()), "message": status.Message(), "status": wire,
				"application": app.Message(), "kind": app.Type(), "permanent": app.NonRetryable(),
			})
		}
	}
	data, err := json.Marshal(rows)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(os.Getenv("SCHEDULE_ERRORS"), data, 0600); err != nil {
		t.Fatal(err)
	}
}
