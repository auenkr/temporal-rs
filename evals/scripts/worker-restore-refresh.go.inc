package restorenamespace

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	common "go.temporal.io/api/common/v1"
	"go.temporal.io/api/serviceerror"
	admin "go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/client"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/metrics/metricstest"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/quotas"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
)

func TestRestoreRefreshTrace(t *testing.T) {
	var out, counters strings.Builder
	for _, mode := range []string{"ok", "gone", "invalid", "loss", "both", "retry", "retry-both", "retry-after-skip", "lookup", "removed", "namespace", "cancel", "dial-retry", "dial-removed", "switch-active"} {
		t.Run(mode, func(t *testing.T) {
			te := newActivityTestEnv(t, testActive)
			handler := metricstest.NewCaptureHandler()
			capture := handler.StartCapture()
			te.activities.metricsHandler = handler
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			ctx = headers.SetCallerInfo(ctx, headers.NewPreemptableCallerInfo("ns"))
			input := testInput
			input.RestoreVersion = 9007199254740993
			ex := &common.WorkflowExecution{WorkflowId: "wf", RunId: "run"}
			var calls []string
			if strings.HasPrefix(mode, "dial-") {
				bean := client.NewMockBean(gomock.NewController(t))
				te.activities.clientBean = bean
				down := true
				bean.EXPECT().GetRemoteAdminClient(gomock.Any()).DoAndReturn(func(cluster string) (admin.AdminServiceClient, error) {
					calls = append(calls, "dial-"+cluster)
					if cluster == testStandby && down {
						down = false
						return nil, serviceerror.NewUnavailable("no connection")
					}
					return te.clients[cluster], nil
				}).AnyTimes()
			}
			reads := 0
			te.registry.EXPECT().GetNamespaceByID(namespace.ID(testNamespaceID)).DoAndReturn(func(namespace.ID) (*namespace.Namespace, error) {
				reads++
				if mode == "lookup" && reads == 1 {
					return nil, serviceerror.NewUnavailable("registry")
				}
				if mode == "switch-active" && reads >= 2 {
					return testNamespace(t, input.RestoreVersion, runningRestore()).Clone(namespace.WithActiveCluster(testStandby)), nil
				}
				if (mode == "removed" || mode == "dial-removed") && reads >= 3 {
					return testNamespace(t, input.RestoreVersion, runningRestore(), testActive), nil
				}
				return testNamespace(t, input.RestoreVersion, runningRestore()), nil
			}).AnyTimes()
			for _, cluster := range []string{testActive, testStandby} {
				attempt := 0
				te.clients[cluster].EXPECT().RefreshWorkflowTasks(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, req *admin.RefreshWorkflowTasksRequest, _ ...grpc.CallOption) (*admin.RefreshWorkflowTasksResponse, error) {
					require.Equal(t, testNamespaceID, req.NamespaceId)
					require.Equal(t, ex, req.Execution)
					require.Equal(t, input.RestoreVersion, req.MinNamespaceConfigVersion)
					require.EqualValues(t, 77, req.ArchetypeId)
					require.Equal(t, headers.NewPreemptableCallerInfo("ns"), headers.GetCallerInfo(ctx))
					attempt++
					calls = append(calls, cluster)
					if mode == "both" || (cluster == testActive && (mode == "invalid" || mode == "retry-after-skip")) {
						return nil, serviceerror.NewInvalidArgument("bad execution")
					}
					if cluster == testActive && mode == "gone" {
						return nil, serviceerror.NewNotFound("gone")
					}
					if cluster == testStandby && mode == "loss" {
						return nil, serviceerror.NewDataLoss("bad data")
					}
					if mode == "cancel" {
						cancel()
						return nil, serviceerror.NewUnavailable("down")
					}
					if attempt == 1 {
						if mode == "namespace" && cluster == testActive {
							return nil, serviceerror.NewNamespaceNotFound("ns")
						}
						if mode == "retry-both" || ((mode == "retry" || mode == "switch-active") && cluster == testActive) ||
							((mode == "removed" || mode == "retry-after-skip") && cluster == testStandby) {
							return nil, serviceerror.NewUnavailable("down")
						}
					}
					return &admin.RefreshWorkflowTasksResponse{}, nil
				}).AnyTimes()
			}
			skipped := te.activities.refreshExecution(ctx, input, quotas.NewRateLimiter(1000, 100), ex, 77)
			require.Equal(t, mode == "cancel", ctx.Err() != nil)
			var recorded []string
			for name, rows := range capture.Snapshot() {
				for _, row := range rows {
					require.Equal(t, int64(1), row.Value)
					require.Len(t, row.Tags, 1)
					recorded = append(recorded, name+":"+row.Tags["target_cluster"])
				}
			}
			sort.Strings(recorded)
			fmt.Fprintf(&counters, "%s [%s]\n", mode, strings.Join(recorded, ","))
			fmt.Fprintf(&out, "%s %d %s %t %t\n", mode, reads, strings.Join(calls, ","), skipped, ctx.Err() != nil)
		})
	}
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESTORE_RESULTS"), "go-refresh.txt"), []byte(out.String()), 0600))
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESTORE_RESULTS"), "go-counters.txt"), []byte(counters.String()), 0600))
}
