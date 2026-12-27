package scenarios

import (
	"context"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"strings"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func rawHistoryV1(ctx context.Context, client historyservice.HistoryServiceClient, ns string, execution *commonpb.WorkflowExecution, state *historyservice.GetMutableStateResponse, row storedRun) error {
	histories := state.GetVersionHistories()
	index := int(histories.GetCurrentVersionHistoryIndex())
	if index < 0 || index >= len(histories.GetHistories()) {
		return fmt.Errorf("invalid version histories: %v", histories)
	}
	version := histories.Histories[index]
	branch := &persistencepb.HistoryBranch{}
	if err := proto.Unmarshal(version.BranchToken, branch); err != nil {
		return err
	}
	cmd := exec.CommandContext(ctx, "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-h", os.Getenv("SQL_HOST"), "-p", os.Getenv("SQL_PORT"), "-U", os.Getenv("SQL_USER"), "-d", os.Getenv("DBNAME"), "-v", fmt.Sprintf("shard=%d", row.shard), "-v", "tree="+branch.TreeId, "-v", "branch="+branch.BranchId)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	cmd.Stdin = strings.NewReader(`SELECT node_id,encode(data,'hex') FROM history_node WHERE shard_id=:shard AND tree_id=uuid_send(:'tree'::uuid) AND branch_id=uuid_send(:'branch'::uuid) ORDER BY node_id;`)
	stored, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("read persisted nodes: %w: %s", err, stored)
	}
	request := &adminservice.GetWorkflowExecutionRawHistoryRequest{NamespaceId: ns, Execution: execution}
	call := func() (*adminservice.GetWorkflowExecutionRawHistoryResponse, error) {
		response, err := client.GetWorkflowExecutionRawHistory(ctx, &historyservice.GetWorkflowExecutionRawHistoryRequest{NamespaceId: ns, Request: request})
		return response.GetResponse(), err
	}
	for size, message := range []string{"Invalid PageSize.", "Invalid event query range."} {
		request.MaximumPageSize = int32(size)
		if _, err := call(); status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != message {
			return fmt.Errorf("raw V1 expected %q, got %v", message, err)
		}
	}
	request.StartEventId = 1
	var actual strings.Builder
	next := int64(1)
	for page := 0; page < 10; page++ {
		response, err := call()
		if err != nil {
			return err
		}
		if !proto.Equal(response.GetVersionHistory(), version) || len(response.HistoryBatches) != len(response.HistoryNodeIds) || len(response.HistoryBatches) > 1 {
			return fmt.Errorf("raw V1 invalid page %d: %v", page, response)
		}
		for index, blob := range response.HistoryBatches {
			batch := &historypb.History{}
			if blob.EncodingType != enumspb.ENCODING_TYPE_PROTO3 || proto.Unmarshal(blob.Data, batch) != nil || len(batch.Events) == 0 || response.HistoryNodeIds[index] != next {
				return fmt.Errorf("raw V1 invalid batch at %d", next)
			}
			fmt.Fprintf(&actual, "%d|%s\n", next, hex.EncodeToString(blob.Data))
			for _, event := range batch.Events {
				if event.EventId != next {
					return fmt.Errorf("raw V1 unexpected event %d, want %d", event.EventId, next)
				}
				next++
			}
		}
		if len(response.NextPageToken) == 0 {
			if page == 0 || next != row.next || actual.String() != string(stored) {
				return fmt.Errorf("raw V1 disagrees with persisted history at page %d next %d", page, next)
			}
			fmt.Printf("raw V1 verified %d pages and %d events byte-for-byte against PostgreSQL\n", page+1, next-1)
			if os.Getenv("EVALS_SCENARIO") == "history_handoff" {
				// V2 uses exclusive bounds. Omit both for the full current branch.
				reply, err := client.GetWorkflowExecutionRawHistoryV2(ctx, &historyservice.GetWorkflowExecutionRawHistoryV2Request{
					NamespaceId: ns, Request: &adminservice.GetWorkflowExecutionRawHistoryV2Request{NamespaceId: ns, Execution: execution, MaximumPageSize: 100},
				})
				v2 := reply.GetResponse()
				if err != nil || !proto.Equal(v2.GetVersionHistory(), version) || len(v2.GetNextPageToken()) != 0 || len(v2.GetHistoryNodeIds()) != len(v2.GetHistoryBatches()) {
					return fmt.Errorf("unexpected raw V2 branch or page: %v", err)
				}
				var nodes strings.Builder
				for i, blob := range v2.HistoryBatches {
					if blob.GetEncodingType() != enumspb.ENCODING_TYPE_PROTO3 {
						return fmt.Errorf("unexpected raw V2 encoding at %d", i)
					}
					fmt.Fprintf(&nodes, "%d|%s\n", v2.HistoryNodeIds[i], hex.EncodeToString(blob.Data))
				}
				if nodes.String() != string(stored) {
					return fmt.Errorf("raw V2 disagrees with persisted history")
				}
			}
			return nil
		}
		token := &tokenspb.RawHistoryContinuation{}
		if proto.Unmarshal(response.NextPageToken, token) != nil || token.StartEventId != 1 || token.EndEventId != row.next-1 || !proto.Equal(token.VersionHistories, histories) || len(token.PersistenceToken) == 0 {
			return fmt.Errorf("raw V1 invalid continuation at page %d", page)
		}
		request.NextPageToken = response.NextPageToken
		if page == 0 {
			request.NamespaceId = "mismatched"
			if _, err := call(); status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "Invalid pagination token." {
				return fmt.Errorf("raw V1 mismatched token: %v", err)
			}
			request.NamespaceId = ns
		}
	}
	return fmt.Errorf("raw V1 pagination did not finish")
}
