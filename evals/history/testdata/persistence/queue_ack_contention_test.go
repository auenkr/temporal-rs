package tests

import (
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	p "go.temporal.io/server/common/persistence"
)

func TestRustQueueAckContention(t *testing.T) {
	f := newDLQFixture(t, unprotected).reset(t)
	goQueue, err := f.env.factory.goFactory.NewQueue(p.NamespaceReplicationQueueType)
	require.NoError(t, err)
	defer goQueue.Close()
	stores := []p.Queue{goQueue, f.store}
	wins := [2]int{}
	const stale = "UpdateAckLevel operation encountered concurrent write."
	for version := int64(0); version < 24; version++ {
		var writes [2]*p.InternalQueueMetadata
		var results [2]error
		start := make(chan struct{})
		var ready, done sync.WaitGroup
		ready.Add(len(stores))
		done.Add(len(stores))
		for i, store := range stores {
			writes[i] = &p.InternalQueueMetadata{
				Version: version,
				Blob: &commonpb.DataBlob{
					EncodingType: enumspb.ENCODING_TYPE_PROTO3,
					Data:         fmt.Appendf(nil, "writer=%d version=%d", i, version),
				},
			}
			go func() {
				defer done.Done()
				ready.Done()
				<-start
				results[i] = store.UpdateAckLevel(f.ctx, writes[i])
			}()
		}
		ready.Wait()
		close(start)
		done.Wait()

		require.NotEqual(t, results[0] == nil, results[1] == nil, "version %d: %v", version, results)
		winner := 0
		if results[1] == nil {
			winner = 1
		}
		wins[winner]++
		require.ErrorAs(t, results[1-winner], new(*serviceerror.Unavailable))
		require.EqualError(t, results[1-winner], stale)

		// Exercise both stale paths even if one runtime always wins the race.
		for i, store := range stores {
			err := store.UpdateAckLevel(f.ctx, writes[i])
			require.ErrorAs(t, err, new(*serviceerror.Unavailable))
			require.EqualError(t, err, stale)
		}
		for _, store := range stores {
			got, err := store.GetAckLevels(f.ctx)
			require.NoError(t, err)
			require.Equal(t, version+1, got.Version)
			require.Equal(t, writes[winner].Blob.Data, got.Blob.Data)
			require.Equal(t, writes[winner].Blob.EncodingType, got.Blob.EncodingType)
		}
	}
	t.Logf("Go won %d rounds, Rust won %d", wins[0], wins[1])
}
