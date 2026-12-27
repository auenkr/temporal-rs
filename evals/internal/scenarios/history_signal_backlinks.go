package scenarios

import (
	"context"
	"fmt"

	"go.temporal.io/sdk/client"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	workflowpb "go.temporal.io/server/chasm/lib/workflow/gen/workflowpb/v1"
	"google.golang.org/protobuf/proto"
)

func signalOwner(ctx context.Context, ns string, run client.WorkflowRun) (storedRun, error) {
	var row storedRun
	values, err := repairRows(ctx, ns, run, `SELECT shard_id,range_id FROM executions JOIN shards USING (shard_id)
		WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid' AND run_id=uuid_send(:'rid'::uuid);`)
	if err != nil {
		return row, err
	}
	_, err = fmt.Sscan(values, &row.shard, &row.epoch)
	return row, err
}

func checkSignalBacklinks(ctx context.Context, ns string, run client.WorkflowRun, db *persistencepb.WorkflowMutableState, events []string, saved *string) error {
	nodes := db.GetChasmNodes()
	if nodes[""].GetMetadata().GetComponentAttributes() == nil || nodes["IncomingSignals"].GetMetadata().GetCollectionAttributes() == nil {
		return fmt.Errorf("missing workflow root or IncomingSignals collection (%d nodes)", len(nodes))
	}
	for index, id := range events {
		path := "IncomingSignals#" + id
		node := nodes[path]
		var signal workflowpb.IncomingSignalData
		if err := proto.Unmarshal(node.GetData().GetData(), &signal); err != nil || node.GetMetadata().GetDataAttributes() == nil || signal.EventId != int64(index+3) {
			return fmt.Errorf("%s event=%d want=%d: %v", path, signal.EventId, index+3, err)
		}
		fmt.Printf("CHASM %s event=%d\n", path, signal.EventId)
	}
	value, err := repairRows(ctx, ns, run, `SELECT e.db_record_version,e.next_event_id,encode(e.data,'hex'),encode(e.state,'hex'),
		(SELECT jsonb_agg(to_jsonb(node) ORDER BY node.chasm_path) FROM chasm_node_maps node
		WHERE (node.shard_id,node.namespace_id,node.workflow_id,node.run_id)=(e.shard_id,e.namespace_id,e.workflow_id,e.run_id))
		FROM executions e WHERE namespace_id=uuid_send(:'ns'::uuid) AND workflow_id=:'wid' AND run_id=uuid_send(:'rid'::uuid);`)
	if err != nil || value == "" || (*saved != "" && value != *saved) {
		return fmt.Errorf("removal, duplicate or takeover changed execution or CHASM rows: %v", err)
	}
	*saved = value
	return nil
}
