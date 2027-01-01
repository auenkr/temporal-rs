package main

import (
	"testing"

	common "go.temporal.io/api/common/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/protobuf/proto"
)

// Revisit the no-replay policy if the pinned public request, target or
// internal wrapper gains a precondition. Also inspect the Rust API proto.
func TestResetGuardSurface(t *testing.T) {
	for message, names := range map[proto.Message][]string{
		&wf.ResetWorkflowExecutionRequest{}: {"namespace", "workflow_execution", "reason", "workflow_task_finish_event_id", "request_id", "reset_reapply_type", "reset_reapply_exclude_types", "post_reset_operations", "identity"},
		&common.WorkflowExecution{}:         {"workflow_id", "run_id"},
		&hs.ResetWorkflowExecutionRequest{}: {"namespace_id", "reset_request"},
	} {
		fields := message.ProtoReflect().Descriptor().Fields()
		if fields.Len() != len(names) {
			t.Fatalf("review %T reset preconditions: %v", message, fields)
		}
		for i, name := range names {
			if string(fields.Get(i).Name()) != name {
				t.Fatalf("review %T field %d: %s", message, i, fields.Get(i).Name())
			}
		}
	}
}
