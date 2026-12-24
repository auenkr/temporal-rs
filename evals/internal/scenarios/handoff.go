package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/server/api/historyservice/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

type storedRun struct {
	shard     int32
	epoch     int64
	nodes     int
	next      int64
	root      *persistencepb.ChasmNodeMetadata
	nodeBytes string
}

// Read the authoritative PostgreSQL row without altering ownership or CHASM.
func inspectRun(ctx context.Context, ns string, run client.WorkflowRun) (storedRun, error) {
	return inspectNodes(ctx, ns, run, 0)
}

func inspectNodes(ctx context.Context, ns string, run client.WorkflowRun, expectedCallbacks int) (storedRun, error) {
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-F", " ", "-v", "ON_ERROR_STOP=1",
		"-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"),
		"-d", os.Getenv("DBNAME"), "-v", "ns="+ns, "-v", "wid="+run.GetID(), "-v", "rid="+run.GetRunID())
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stdin = strings.NewReader(`SELECT e.shard_id, s.range_id, count(c.chasm_path), e.next_event_id,
coalesce(max(encode(c.metadata,'hex')) FILTER (WHERE octet_length(c.chasm_path)=0),'-'),
encode(convert_to(jsonb_agg(to_jsonb(c) ORDER BY c.chasm_path)::text,'UTF8'),'hex'),
count(*) FILTER (WHERE starts_with(convert_from(c.chasm_path,'UTF8'),'Callbacks#'))
FROM executions e JOIN shards s USING (shard_id)
LEFT JOIN chasm_node_maps c USING (shard_id, namespace_id, workflow_id, run_id)
WHERE e.namespace_id=uuid_send(:'ns'::uuid) AND e.workflow_id=:'wid' AND e.run_id=uuid_send(:'rid'::uuid)
GROUP BY e.shard_id,s.range_id,e.next_event_id;`)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return storedRun{}, fmt.Errorf("read execution: %w (%s)", err, out)
	}
	var row storedRun
	var metadata string
	var callbacks int
	if _, err := fmt.Sscan(string(out), &row.shard, &row.epoch, &row.nodes, &row.next, &metadata, &row.nodeBytes, &callbacks); err != nil {
		return row, fmt.Errorf("invalid execution row %q: %w", out, err)
	}
	if metadata == "-" || (expectedCallbacks == 0 && row.nodes != 1) || callbacks != expectedCallbacks {
		return row, fmt.Errorf("unexpected CHASM tree: nodes=%d callbacks=%d root present=%t", row.nodes, callbacks, metadata != "-")
	}
	data, err := hex.DecodeString(metadata)
	if err != nil {
		return row, err
	}
	row.root = &persistencepb.ChasmNodeMetadata{}
	if err := proto.Unmarshal(data, row.root); err != nil {
		return row, err
	}
	if row.root.GetComponentAttributes() == nil {
		return row, fmt.Errorf("workflow root has no component attributes")
	}
	fmt.Printf("namespace=%s workflow=%s run=%s shard=%d range=%d chasm_nodes=%d next=%d root=%v\n", ns, run.GetID(), run.GetRunID(), row.shard, row.epoch, row.nodes, row.next, row.root)
	return row, nil
}

func HistoryHandoff(original string) Scenario {
	return Scenario{Name: "history_handoff", Once: true, Run: func(ctx context.Context, env *Env) error {
		ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
		if err != nil {
			return err
		}
		id := ns.GetNamespaceInfo().GetId()
		input := uuid.NewString()
		run, err := env.start(ctx, completeWorkflow, input)
		if err != nil {
			return err
		}
		var result string
		if err := run.Get(ctx, &result); err != nil {
			return err
		}
		if result != "completed:"+input {
			return fmt.Errorf("initial result %q", result)
		}
		swap := func(impl string, run client.WorkflowRun) (storedRun, error) {
			before, err := inspectRun(ctx, id, run)
			if err != nil {
				return before, err
			}
			if err := env.Cluster.SwapHistory(ctx, impl); err != nil {
				return before, err
			}
			after, err := inspectRun(ctx, id, run)
			if err != nil {
				return after, err
			}
			if before.shard != after.shard || after.epoch <= before.epoch || before.next != after.next || !proto.Equal(before.root, after.root) {
				return after, fmt.Errorf("invalid shard handoff %+v -> %+v", before, after)
			}
			return after, nil
		}
		for _, impl := range []string{original, cluster.Go} {
			row, err := swap(impl, run)
			if err != nil {
				return err
			}
			if err := reread(ctx, env.Namespace, id, run, impl, row, result); err != nil {
				return err
			}
		}
		// Go owns the shard now. Each pass starts a run without a worker,
		// lets the next host finish it and reloads on the original creator.
		var goRoot *persistencepb.ChasmNodeMetadata
		for _, pair := range [][2]string{{original, cluster.Go}, {cluster.Go, original}} {
			if goRoot != nil {
				if err := env.Cluster.SwapHistory(ctx, original); err != nil {
					return err
				}
			}
			queue := "takeover-" + uuid.NewString()
			input = uuid.NewString()
			run, err = env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: uuid.NewString(), TaskQueue: queue}, completeWorkflow, input)
			if err != nil {
				return err
			}
			open, err := swap(pair[0], run)
			if err != nil {
				return err
			}
			if open.next != 3 {
				return fmt.Errorf("unexpected next event before first poll: %d", open.next)
			}
			if goRoot == nil {
				goRoot = open.root
			} else if !proto.Equal(goRoot, open.root) {
				return fmt.Errorf("new run root differs: Go %v, candidate %v", goRoot, open.root)
			}
			w := worker.New(env.Client, queue, worker.Options{})
			w.RegisterWorkflow(completeWorkflow)
			if err := w.Start(); err != nil {
				return err
			}
			defer w.Stop()
			if err := run.Get(ctx, &result); err != nil {
				return err
			}
			row, err := swap(pair[1], run)
			if err != nil {
				return err
			}
			if row.next != 6 || !proto.Equal(open.root, row.root) {
				return fmt.Errorf("unexpected completion next=%d, root before=%v after=%v", row.next, open.root, row.root)
			}
			if err := reread(ctx, env.Namespace, id, run, pair[1], row, "completed:"+input); err != nil {
				return err
			}
		}
		return nil
	}}
}

func reread(ctx context.Context, namespace, ns string, run client.WorkflowRun, impl string, row storedRun, want string) error {
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	h := historyservice.NewHistoryServiceClient(conn)
	if impl == cluster.Go {
		host, err := h.DescribeHistoryHost(ctx, &historyservice.DescribeHistoryHostRequest{ShardId: row.shard})
		if err != nil {
			return err
		}
		if !slices.Contains(host.ShardIds, row.shard) {
			return fmt.Errorf("Go host missing shard %d", row.shard)
		}
	}
	request := &workflowservice.GetWorkflowExecutionHistoryRequest{
		Namespace:       namespace,
		Execution:       &commonpb.WorkflowExecution{WorkflowId: run.GetID(), RunId: run.GetRunID()},
		MaximumPageSize: 1, HistoryEventFilterType: enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT,
	}
	var events []*historypb.HistoryEvent
	for page := 1; ; page++ {
		if page > 10 {
			return fmt.Errorf("history pagination did not finish")
		}
		response, err := h.GetWorkflowExecutionHistory(ctx, &historyservice.GetWorkflowExecutionHistoryRequest{NamespaceId: ns, Request: request})
		if err != nil {
			return err
		}
		history := response.GetHistory()
		if history == nil {
			history = response.GetResponse().GetHistory()
		}
		events = append(events, history.GetEvents()...)
		request.NextPageToken = response.GetResponse().GetNextPageToken()
		if len(request.NextPageToken) == 0 {
			break
		}
	}
	wantTypes := []enumspb.EventType{enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_STARTED, enumspb.EVENT_TYPE_WORKFLOW_TASK_SCHEDULED, enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED, enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED, enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED}
	if len(events) != len(wantTypes) {
		return fmt.Errorf("reread got %d events", len(events))
	}
	for i, event := range events {
		if event.EventId != int64(i+1) || event.EventType != wantTypes[i] {
			return fmt.Errorf("reread unexpected event %d: %v", i, event.EventType)
		}
	}
	var got string
	if err := converter.GetDefaultDataConverter().FromPayloads(events[4].GetWorkflowExecutionCompletedEventAttributes().GetResult(), &got); err != nil {
		return err
	}
	if got != want {
		return fmt.Errorf("reread result %q, want %q", got, want)
	}
	fmt.Printf("direct %s history reread verified five ordered events and payload for %s\n", impl, run.GetRunID())
	return nil
}
