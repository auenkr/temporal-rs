package frontend

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/api/adminservice/v1"
	rep "go.temporal.io/server/api/replication/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/persistence"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"
)

// Record a strict Admin transcript for both Worker implementations. Only the
// source queue storage is mocked. A fresh fetch has to consult its ack level.
func TestSeedAdminTranscript(t *testing.T) {
	var tasks []*rep.ReplicationTask
	for id := 6; id <= 10; id++ {
		raw, err := os.ReadFile(filepath.Join(os.Getenv("SEEDS"), fmt.Sprintf("partial-go-go-after-%d.pb", id)))
		require.NoError(t, err)
		task := new(rep.ReplicationTask)
		require.NoError(t, proto.Unmarshal(raw, task))
		task.SourceTaskId = int64(id)
		task.GetTaskQueueUserDataAttributes().NamespaceId = "7d3b1a52-6f0e-4c0b-9d53-0a5f6f1f0a01"
		tasks = append(tasks, task)
	}
	for _, mode := range []string{"boundary", "mid"} {
		q := persistence.NewMockNamespaceReplicationQueue(gomock.NewController(t))
		h := &AdminHandler{namespaceReplicationQueue: q, logger: log.NewNoopLogger()}
		ack := int64(5)
		q.EXPECT().GetAckLevels(gomock.Any()).Times(3).DoAndReturn(func(context.Context) (map[string]int64, error) { return map[string]int64{"standby": ack}, nil })
		q.EXPECT().UpdateAckLevel(gomock.Any(), int64(10), "standby").DoAndReturn(func(_ context.Context, id int64, _ string) error { ack = id; return nil })
		for step, cursor := range []int64{-1, -1, 10, -1} {
			last := int64(10)
			if step == 0 && mode == "boundary" {
				last = 9
			}
			after := int64(5)
			if step >= 2 {
				after = 10
			}
			q.EXPECT().GetReplicationMessages(gomock.Any(), after, gomock.Any()).Return(tasks[after-5:last-5], last, nil)
			req := &adminservice.GetNamespaceReplicationMessagesRequest{ClusterName: "standby", LastRetrievedMessageId: cursor, LastProcessedMessageId: cursor}
			resp, err := h.GetNamespaceReplicationMessages(t.Context(), req)
			require.NoError(t, err)
			if step < 2 {
				require.EqualValues(t, 5, ack)
			} else {
				require.EqualValues(t, 10, ack)
			}
			t.Logf("%s step=%d cursor=%d after=%d last=%d ack=%d", mode, step, cursor, after, last, ack)
			for suffix, msg := range map[string]proto.Message{"request": req, "response": resp} {
				raw, err := proto.Marshal(msg)
				require.NoError(t, err)
				require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESULTS"), fmt.Sprintf("%s-%d-%s.pb", mode, step, suffix)), raw, 0600))
			}
		}
	}
}
