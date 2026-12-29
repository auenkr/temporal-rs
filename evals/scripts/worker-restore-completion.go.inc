package restorenamespace

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	enum "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/temporal"
	admin "go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/common/namespace"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
)

func TestCompletionTrace(t *testing.T) {
	var out strings.Builder
	for _, mode := range []string{"ok", "completed", "failed", "superseded", "missing", "behind", "lookup", "first-error", "close-race", "unavailable", "failover", "failover-race", "failover-down", "changed", "absent"} {
		t.Run(mode, func(t *testing.T) {
			current := testActive
			if strings.HasPrefix(mode, "failover") {
				current = testStandby
			}
			te := newActivityTestEnv(t, current)
			reads, state, target := 0, 0, "-"
			te.registry.EXPECT().GetNamespaceByID(namespace.ID(testNamespaceID)).DoAndReturn(func(namespace.ID) (*namespace.Namespace, error) {
				reads++
				r, version := runningRestore(), testConfigVersion
				switch mode {
				case "completed":
					r.State = enum.NAMESPACE_RESTORE_STATE_COMPLETED
					version--
				case "failed":
					r.State = enum.NAMESPACE_RESTORE_STATE_FAILED
				case "superseded":
					r.RestoreId = "other"
				case "changed":
					if reads == 2 {
						r.RestoreId = "other"
					}
				case "absent":
					r = nil
				case "missing":
					return nil, serviceerror.NewNamespaceNotFound("ns")
				case "behind":
					version--
				case "lookup", "first-error":
					if reads == 1 || mode == "lookup" {
						return nil, serviceerror.NewUnavailable("down")
					}
				}
				return testNamespace(t, version, r), nil
			}).AnyTimes()
			te.clients[testActive].EXPECT().CloseNamespaceRestore(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, req *admin.CloseNamespaceRestoreRequest, _ ...grpc.CallOption) (*admin.CloseNamespaceRestoreResponse, error) {
				require.Equal(t, testNamespaceID, req.NamespaceId)
				require.Equal(t, testRestoreID, req.RestoreId)
				state, target = int(req.State), testActive
				switch mode {
				case "close-race", "failover-race":
					return nil, serviceerror.NewFailedPrecondition("superseded")
				case "unavailable", "failover-down":
					return nil, serviceerror.NewUnavailable("down")
				}
				return &admin.CloseNamespaceRestoreResponse{}, nil
			}).MaxTimes(1)
			err := te.activities.CompleteRestore(context.Background(), testInput)
			outcome := "ok"
			if err != nil {
				outcome = "retry"
				var app *temporal.ApplicationError
				if errors.As(err, &app) && app.NonRetryable() {
					outcome = app.Type() + "/" + app.Message()
				}
			}
			fmt.Fprintf(&out, "%s %d %s %d %s\n", mode, reads, target, state, outcome)
		})
	}
	require.NoError(t, os.WriteFile(filepath.Join(os.Getenv("RESTORE_RESULTS"), "go.txt"), []byte(out.String()), 0600))
}
