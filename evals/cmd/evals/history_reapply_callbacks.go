package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"maps"
	"strings"

	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	history "go.temporal.io/api/history/v1"
	callbackpb "go.temporal.io/server/chasm/lib/callback/gen/callbackpb/v1"
	workflowpb "go.temporal.io/server/chasm/lib/workflow/gen/workflowpb/v1"
	"google.golang.org/protobuf/proto"
)

func optionCallbacks(id int64) []*common.Callback {
	var callbacks []*common.Callback
	for _, route := range []string{"primary", "secondary"} {
		nexus := &common.Callback_Nexus{Url: fmt.Sprintf("http://127.0.0.1:18988/%d/%s", id, route), Header: map[string]string{"X-Probe": route}}
		callbacks = append(callbacks, &common.Callback{Variant: &common.Callback_Nexus_{Nexus: nexus}})
	}
	return callbacks
}

func reapplyCallbackNodes(ctx context.Context, db *workerCluster, run uuid.UUID) (map[string][]byte, error) {
	rows, err := db.sql(ctx, fmt.Sprintf(`SELECT convert_from(chasm_path,'UTF8'),encode(data,'hex')
FROM chasm_node_maps WHERE run_id=decode('%x','hex') AND data IS NOT NULL`, run[:]))
	if err != nil {
		return nil, err
	}
	nodes := map[string][]byte{}
	for _, row := range strings.Split(strings.TrimSpace(rows), "\n") {
		path, raw, ok := strings.Cut(row, "|")
		data, err := hex.DecodeString(raw)
		if !ok || err != nil {
			return nil, fmt.Errorf("invalid callback row %q", row)
		}
		nodes[path] = data
	}
	return nodes, nil
}

func checkOptionCallbacks(ctx context.Context, db *workerCluster, run uuid.UUID, events []*history.HistoryEvent) error {
	nodes, err := reapplyCallbackNodes(ctx, db, run)
	if err != nil {
		return err
	}
	var root workflowpb.WorkflowState
	if err := proto.Unmarshal(nodes[""], &root); err != nil {
		return err
	}
	var count, size int64
	for _, event := range events {
		attr := event.GetWorkflowExecutionOptionsUpdatedEventAttributes()
		for i, cb := range attr.GetAttachedCompletionCallbacks() {
			path := fmt.Sprintf("Callbacks#%s-%d", attr.AttachedRequestId, i)
			var state callbackpb.CallbackState
			if err := proto.Unmarshal(nodes[path], &state); err != nil {
				return err
			}
			nexus := state.GetCallback().GetNexus()
			if state.GetStatus() != callbackpb.CALLBACK_STATUS_STANDBY || state.Attempt != 0 || state.RequestId != attr.AttachedRequestId || !proto.Equal(state.RegistrationTime, event.EventTime) || nexus.GetUrl() != cb.GetNexus().GetUrl() || !maps.Equal(nexus.GetHeader(), cb.GetNexus().GetHeader()) {
				return fmt.Errorf("callback %s state=%v event=%v", path, &state, event)
			}
			size += int64(proto.Size(cb))
			count++
		}
	}
	meta := root.GetCallbackMetadata()
	if count == 0 || meta.GetTotalCallbacksCount() != count || meta.GetTotalCallbacksSize() != size || int64(len(nodes)) != count+1 {
		return fmt.Errorf("callback root=%v nodes=%d want=%d bytes=%d", meta, len(nodes), count, size)
	}
	fmt.Printf("callback SQL run=%s count=%d bytes=%d\n", run, count, size)
	return nil
}
