package scenarios

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strings"

	commonpb "go.temporal.io/api/common/v1"
	historypb "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	admin "go.temporal.io/server/api/adminservice/v1"
	h "go.temporal.io/server/api/historyservice/v1"
	token "go.temporal.io/server/api/token/v1"
	"google.golang.org/protobuf/proto"
)

var HistorySuperseded = Scenario{Name: "history_superseded", Once: true, Run: supersededPages}

func supersededPages(ctx context.Context, env *Env) error {
	db := os.Getenv("DBNAME")
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || (db != "temporal_baseline" && db != "temporal_rust_history") {
		return fmt.Errorf("requires disposable Actions PostgreSQL")
	}
	desc, err := env.Client.WorkflowService().DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	ns := desc.GetNamespaceInfo().GetId()
	run, err := env.start(ctx, completeWorkflow, "pages")
	if err != nil {
		return err
	}
	if err := wantResult(ctx, run, "completed:pages"); err != nil {
		return err
	}
	ex := &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()}
	query := func(sql string, args ...string) (string, error) {
		cmd := exec.CommandContext(ctx, "psql", append([]string{"-XAtq", "-v", "ON_ERROR_STOP=1", "-h", "127.0.0.1", "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"), "-d", db, "-v", "rid=" + ex.RunId}, args...)...)
		cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
		cmd.Stdin = strings.NewReader(sql)
		out, err := cmd.CombinedOutput()
		if err != nil {
			return "", fmt.Errorf("history SQL: %w %s", err, out)
		}
		return strings.TrimSpace(string(out)), nil
	}
	const tree = " WHERE tree_id=uuid_send(:'rid'::uuid)"
	nodes := map[int64][]byte{}
	var events []*historypb.HistoryEvent
	var args []string
	for _, id := range []int64{1, 3, 4} {
		data, err := query("SELECT encode(data,'hex') FROM history_node"+tree+" AND node_id=:id AND txn_id < -2", "-v", fmt.Sprintf("id=%d", id))
		if err != nil {
			return err
		}
		raw, err := hex.DecodeString(data)
		batch := &historypb.History{}
		if err != nil || proto.Unmarshal(raw, batch) != nil || len(batch.Events) == 0 || batch.Events[0].EventId != id {
			return fmt.Errorf("unexpected original node %d", id)
		}
		nodes[id] = raw
		events = append(events, batch.Events...)
		stale := proto.Clone(batch).(*historypb.History)
		stale.Events[0].TaskId = -99
		encoded, err := proto.Marshal(stale)
		if err != nil || bytes.Equal(encoded, raw) {
			return fmt.Errorf("invalid stale batch %d", id)
		}
		args = append(args, "-v", fmt.Sprintf("old%d=%x", id, encoded))
	}
	// SQL negates transaction IDs. Leave the real chain and mutable state untouched.
	const layout = "SELECT string_agg(node_id::text || CASE WHEN txn_id IN (-1,-2) THEN 's' ELSE 'v' END, ',' ORDER BY node_id,txn_id) FROM history_node" + tree
	rows, err := query(`INSERT INTO history_node (shard_id,tree_id,branch_id,node_id,txn_id,prev_txn_id,data,data_encoding)
SELECT shard_id,tree_id,branch_id,node_id,-n,prev_txn_id,
decode(CASE node_id WHEN 1 THEN :'old1' WHEN 3 THEN :'old3' ELSE :'old4' END,'hex'),data_encoding
FROM history_node CROSS JOIN generate_series(1,2) AS n`+tree+` AND (n=1 OR node_id=1);
`+layout, args...)
	if err != nil || rows != "1v,1s,1s,3v,3s,4v,4s" || len(events) != 5 {
		return fmt.Errorf("physical layout %q events=%d: %v", rows, len(events), err)
	}
	fmt.Printf("owner=%s run=%s SQL=%s\n", os.Getenv("HISTORY_IMPL"), ex.RunId, rows)
	ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(os.Stdout))
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	host := h.NewHistoryServiceClient(conn)
	for _, size := range []int32{1, 2} {
		lengths := []int{2, 1, 2}
		want := []int64{1, 0, 0, 3, 0, 4, 0, 0}
		if size == 2 {
			lengths = []int{2, 3}
			want = []int64{1, 3, 4, 0}
		}
		var cursor []byte
		left := len(events)
		for page, count := range lengths {
			reply, err := host.GetWorkflowExecutionHistoryReverse(ctx, &h.GetWorkflowExecutionHistoryReverseRequest{NamespaceId: ns, Request: &wf.GetWorkflowExecutionHistoryReverseRequest{Namespace: env.Namespace, Execution: ex, MaximumPageSize: size, NextPageToken: cursor}})
			got := reply.GetResponse()
			if err != nil || len(got.GetHistory().GetEvents()) != count {
				return fmt.Errorf("reverse size=%d page=%d got=%d: %v", size, page, len(got.GetHistory().GetEvents()), err)
			}
			for _, event := range got.History.Events {
				left--
				if event.EventId != int64(left+1) || !proto.Equal(event, events[left]) {
					return fmt.Errorf("reverse mismatch at event %d", left+1)
				}
			}
			next := got.NextPageToken
			c := &token.HistoryContinuation{}
			if (len(next) == 0) != (left == 0) || (left > 0 && (proto.Unmarshal(next, c) != nil || c.RunId != ex.RunId || c.NextEventId != int64(left) || len(c.PersistenceToken) == 0 || bytes.Equal(next, cursor))) {
				return fmt.Errorf("reverse cursor at %d", left)
			}
			cursor = next
		}
		fmt.Printf("reverse size=%d counts=%v exact SQL events\n", size, lengths)
		for _, version := range []int{1, 2} {
			cursor = nil
			for page, id := range want {
				var ids []int64
				var blobs []*commonpb.DataBlob
				var next []byte
				if version == 1 {
					r, e := host.GetWorkflowExecutionRawHistory(ctx, &h.GetWorkflowExecutionRawHistoryRequest{NamespaceId: ns, Request: &admin.GetWorkflowExecutionRawHistoryRequest{NamespaceId: ns, Execution: ex, StartEventId: 1, EndEventId: 5, MaximumPageSize: size, NextPageToken: cursor}})
					if e != nil {
						return e
					}
					ids, blobs, next = r.Response.HistoryNodeIds, r.Response.HistoryBatches, r.Response.NextPageToken
				} else {
					r, e := host.GetWorkflowExecutionRawHistoryV2(ctx, &h.GetWorkflowExecutionRawHistoryV2Request{NamespaceId: ns, Request: &admin.GetWorkflowExecutionRawHistoryV2Request{NamespaceId: ns, Execution: ex, EndEventId: 6, MaximumPageSize: size, NextPageToken: cursor}})
					if e != nil {
						return e
					}
					ids, blobs, next = r.Response.HistoryNodeIds, r.Response.HistoryBatches, r.Response.NextPageToken
				}
				fmt.Printf("raw V%d size=%d page=%d ids=%v more=%t\n", version, size, page, ids, len(next) > 0)
				if len(ids) != len(blobs) || (id == 0 && len(ids) != 0) || (id != 0 && (len(ids) != 1 || ids[0] != id || !bytes.Equal(blobs[0].Data, nodes[id]))) {
					return fmt.Errorf("expected SQL node %d (0 means empty)", id)
				}
				c := &token.RawHistoryContinuation{}
				if (len(next) == 0) != (page == len(want)-1) || (len(next) > 0 && (proto.Unmarshal(next, c) != nil || c.NamespaceId != ns || c.WorkflowId != ex.WorkflowId || c.RunId != ex.RunId || len(c.PersistenceToken) == 0 || bytes.Equal(next, cursor))) {
					return fmt.Errorf("raw V%d invalid cursor page %d", version, page)
				}
				cursor = next
			}
		}
	}
	if after, err := query(layout); err != nil || after != rows {
		return fmt.Errorf("physical layout changed %q: %v", after, err)
	}
	return nil
}
