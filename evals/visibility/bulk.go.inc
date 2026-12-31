package elasticsearch

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/common/future"
	"go.temporal.io/server/common/persistence/visibility/manager"
	"go.temporal.io/server/common/persistence/visibility/store"
	"go.temporal.io/server/common/persistence/visibility/store/elasticsearch/client"
	"go.temporal.io/server/common/searchattribute/sadefs"
	"go.uber.org/mock/gomock"
)

func (s *ESVisibilitySuite) TestBulkParity() {
	f, err := os.Create(os.Getenv("BULK_OUTPUT"))
	s.NoError(err)
	defer f.Close()
	out := json.NewEncoder(f)
	s.mockProcessor.EXPECT().Add(gomock.Any(), gomock.Any()).Times(5).
		DoAndReturn(func(r *client.BulkableRequest, key string) future.Future[bool] {
			s.NoError(out.Encode(map[string]any{"key": key, "request": r}))
			ack := future.NewFuture[bool]()
			ack.Set(true, nil)
			return ack
		})
	ctx := context.Background()
	v := s.visibilityStore
	base := &store.InternalVisibilityRequestBase{}
	start := &store.InternalRecordWorkflowExecutionStartedRequest{InternalVisibilityRequestBase: base}
	s.NoError(v.RecordWorkflowExecutionStarted(ctx, start))
	parent, empty := "parent", ""
	*base = store.InternalVisibilityRequestBase{
		NamespaceID: "ns", WorkflowID: strings.Repeat("猫", 171), RunID: "run",
		WorkflowTypeName: "type", TaskQueue: "queue", ShardID: -7, TaskID: 9007199254740993,
		StartTime: time.Unix(1, 123400000).UTC(), ExecutionTime: time.Unix(2, 4).UTC(),
		CreateTime: time.Unix(0, 0).UTC(), Status: enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING,
		RootWorkflowID: "root", RootRunID: "root-run", ParentWorkflowID: &parent,
		Memo: &commonpb.DataBlob{Data: []byte{0, 255, 1, 2}, EncodingType: enumspb.ENCODING_TYPE_PROTO3},
	}
	s.NoError(v.RecordWorkflowExecutionStarted(ctx, start))
	base.ParentRunID = &empty
	base.SearchAttributes = &commonpb.SearchAttributes{IndexedFields: map[string]*commonpb.Payload{
		"CustomTextField":     sadefs.MustEncodeValue([]string{"one", "two"}, enumspb.INDEXED_VALUE_TYPE_TEXT),
		"CustomIntField":      sadefs.MustEncodeValue(int64(-12), enumspb.INDEXED_VALUE_TYPE_INT),
		"CustomKeywordField":  sadefs.MustEncodeValue([]string{"ok", strings.Repeat("猫", 10923)}, enumspb.INDEXED_VALUE_TYPE_KEYWORD),
		"CustomDatetimeField": sadefs.MustEncodeValue(time.Unix(-1, 0).UTC(), enumspb.INDEXED_VALUE_TYPE_DATETIME),
		"Empty":               sadefs.MustEncodeValue([]string{}, enumspb.INDEXED_VALUE_TYPE_KEYWORD_LIST),
		"NewField":            sadefs.MustEncodeValue("fallback", enumspb.INDEXED_VALUE_TYPE_KEYWORD),
	}}
	s.NoError(v.UpsertWorkflowExecution(ctx, &store.InternalUpsertWorkflowExecutionRequest{InternalVisibilityRequestBase: base}))
	base.Status = enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED
	s.NoError(v.RecordWorkflowExecutionClosed(ctx, &store.InternalRecordWorkflowExecutionClosedRequest{
		InternalVisibilityRequestBase: base, CloseTime: time.Unix(3, 0).UTC(),
		HistoryLength: 21, HistorySizeBytes: 222, StateTransitionCount: 5, ExecutionDuration: -17,
	}))
	s.NoError(v.DeleteWorkflowExecution(ctx, &manager.VisibilityDeleteWorkflowExecutionRequest{
		WorkflowID: base.WorkflowID, RunID: base.RunID, TaskID: base.TaskID,
	}))
}
