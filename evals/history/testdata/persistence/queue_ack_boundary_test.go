package tests

import (
	"math"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	p "go.temporal.io/server/common/persistence"
)

func TestRustQueueAckBoundary(t *testing.T) {
	f := newDLQFixture(t, unprotected).reset(t)
	goQueue, err := f.env.factory.goFactory.NewQueue(p.NamespaceReplicationQueueType)
	require.NoError(t, err)
	defer goQueue.Close()

	// Go writes the initial value. Seed only the counter to avoid billions of updates.
	metadata := &p.InternalQueueMetadata{
		Blob: &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: []byte("initial")},
	}
	require.NoError(t, goQueue.UpdateAckLevel(f.ctx, metadata))
	require.NoError(t, f.admin.Exec("UPDATE queue_metadata SET version = 9223372036854775806 WHERE queue_type = 1"))
	before, err := f.store.GetAckLevels(f.ctx)
	require.NoError(t, err)
	require.Equal(t, int64(math.MaxInt64-1), before.Version)
	require.Equal(t, metadata.Blob.Data, before.Blob.Data)

	metadata.Version = math.MaxInt64
	metadata.Blob.Data = []byte("stale")
	for _, writer := range []p.Queue{goQueue, f.store} {
		require.ErrorAs(t, writer.UpdateAckLevel(f.ctx, metadata), new(*serviceerror.Unavailable))
		for _, reader := range []p.Queue{goQueue, f.store} {
			got, err := reader.GetAckLevels(f.ctx)
			require.NoError(t, err)
			require.Equal(t, before.Version, got.Version)
			require.Equal(t, before.Blob.Data, got.Blob.Data)
		}
	}
	before.Blob.Data = []byte("last valid write")
	require.NoError(t, f.store.UpdateAckLevel(f.ctx, before))
	if os.Getenv("RUST_STORE_DB") == "sqlite" {
		// SQLite commits the payload and promotes the counter to REAL.
		// Repair only that counter so each reader can inspect the payload
		// and the next writer starts at the same boundary.
		for i, writer := range []p.Queue{goQueue, f.store} {
			metadata.Blob.Data = []byte{byte(i + 1)}
			require.NoError(t, writer.UpdateAckLevel(f.ctx, metadata))
			for _, reader := range []p.Queue{goQueue, f.store} {
				_, err := reader.GetAckLevels(f.ctx)
				require.ErrorAs(t, err, new(*serviceerror.Unavailable))
			}
			require.NoError(t, f.admin.Exec(`UPDATE queue_metadata SET version = 9223372036854775807
				WHERE queue_type = 1 AND typeof(version) = 'real' AND version > 9223372036854775807`))
			for _, reader := range []p.Queue{goQueue, f.store} {
				got, err := reader.GetAckLevels(f.ctx)
				require.NoError(t, err)
				require.Equal(t, int64(math.MaxInt64), got.Version)
				require.Equal(t, metadata.Blob.Data, got.Blob.Data)
			}
		}
		return
	}
	metadata.Blob.Data = []byte("must roll back")
	for _, writer := range []p.Queue{goQueue, f.store} {
		require.ErrorAs(t, writer.UpdateAckLevel(f.ctx, metadata), new(*serviceerror.Unavailable))
		for _, reader := range []p.Queue{goQueue, f.store} {
			got, err := reader.GetAckLevels(f.ctx)
			require.NoError(t, err)
			require.Equal(t, int64(math.MaxInt64), got.Version)
			require.Equal(t, before.Blob.Data, got.Blob.Data)
			require.Equal(t, before.Blob.EncodingType, got.Blob.EncodingType)
		}
	}
}
