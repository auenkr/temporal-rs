package scenarios

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"time"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/api/serviceerror"
	ws "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	versionpb "go.temporal.io/server/api/history/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

var HistoryReplicateV2Disabled = Scenario{Name: "history_replicate_v2_disabled", Once: true, Run: historyReplicateV2Disabled}

func historyReplicateV2Disabled(ctx context.Context, env *Env) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("SQL_PORT") != "5432" {
		return fmt.Errorf("requires disposable Actions postgres")
	}
	desc, err := env.Client.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	ns := desc.GetNamespaceInfo().GetId()
	id := uuid.NewString()
	run, err := env.Client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{ID: id, TaskQueue: id, WorkflowRunTimeout: 5 * time.Minute}, waitWorkflow)
	if err != nil {
		return err
	}
	execution := &commonpb.WorkflowExecution{WorkflowId: id, RunId: run.GetRunID()}
	workflow := resetWorkflow{env: env, id: id}
	events, err := workflow.history(ctx, run.GetRunID())
	if err != nil || len(events) != 2 {
		return fmt.Errorf("initial history length %d: %v", len(events), err)
	}
	batch := &historypb.History{Events: events}
	data, err := proto.Marshal(batch)
	if err != nil {
		return err
	}
	before, err := readRepair(ctx, ns, run)
	if err != nil || before.next != 3 {
		return fmt.Errorf("initial next event %d: %v", before.next, err)
	}
	ctx = context.WithValue(ctx, historyWindow{}, json.NewEncoder(os.Stdout))
	conn, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	service := hs.NewHistoryServiceClient(conn)
	const disabled = "The cluster has global namespace disabled. The operation is not supported."
	for index, request := range []*hs.ReplicateEventsV2Request{
		{},
		{NamespaceId: ns},
		{NamespaceId: ns, WorkflowExecution: execution, Events: &commonpb.DataBlob{EncodingType: enums.ENCODING_TYPE_PROTO3, Data: []byte{0xff}}},
		{NamespaceId: ns, WorkflowExecution: execution, Events: &commonpb.DataBlob{EncodingType: enums.ENCODING_TYPE_PROTO3, Data: data},
			VersionHistoryItems: []*versionpb.VersionHistoryItem{{EventId: events[1].EventId, Version: events[1].Version}}},
	} {
		_, err := service.ReplicateEventsV2(ctx, request)
		if status.Code(err) != codes.Unavailable || status.Convert(err).Message() != disabled {
			return fmt.Errorf("replication case %d expected disabled cluster: %v", index, err)
		}
		if _, ok := serviceerror.FromStatus(status.Convert(err)).(*serviceerror.Unavailable); !ok {
			return fmt.Errorf("replication case %d expected typed Unavailable: %v", index, err)
		}
		after, err := readRepair(ctx, ns, run)
		if err != nil || before.version != after.version || before.next != after.next || !proto.Equal(before.info, after.info) {
			return fmt.Errorf("replication case %d execution version %d -> %d next %d: %v", index, before.version, after.version, after.next, err)
		}
	}
	final, err := workflow.history(ctx, run.GetRunID())
	if err != nil || !proto.Equal(batch, &historypb.History{Events: final}) {
		return fmt.Errorf("history changed after rejected replication: %v", err)
	}
	return nil
}
