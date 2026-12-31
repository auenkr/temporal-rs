package temporal_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/cluster"
	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/temporal"
	"go.uber.org/mock/gomock"
)

func TestMigrationStartupProviderFailure(t *testing.T) {
	store := persistence.NewMockClusterMetadataManager(gomock.NewController(t))
	cfg := &config.Config{ClusterMetadata: &cluster.Config{ClusterInformation: map[string]cluster.ClusterInformation{}}}
	cfg.Persistence.NumHistoryShards = 4
	down := errors.New("second page unavailable")
	gomock.InOrder(
		store.EXPECT().ListClusterMetadata(gomock.Any(), gomock.Any()).Return(&persistence.ListClusterMetadataResponse{
			ClusterMetadata: []*persistence.GetClusterMetadataResponse{
				{ClusterMetadata: &persistencespb.ClusterMetadata{ClusterName: "west"}},
			},
			NextPageToken: []byte{1},
		}, nil),
		store.EXPECT().ListClusterMetadata(gomock.Any(), gomock.Any()).Return(nil, down),
	)
	loader := temporal.NewClusterMetadataLoader(store, log.NewNoopLogger())
	require.ErrorIs(t, loader.LoadAndMergeWithStaticConfig(t.Context(), cfg), down)
}
