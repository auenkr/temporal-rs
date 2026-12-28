package deletenamespace

import (
    "context"
    "encoding/json"
    "os"
    "reflect"
    "testing"

    "github.com/stretchr/testify/require"
    enumspb "go.temporal.io/api/enums/v1"
    "go.temporal.io/api/serviceerror"
    persistencespb "go.temporal.io/server/api/persistence/v1"
    "go.temporal.io/server/common/headers"
    "go.temporal.io/server/common/log"
    "go.temporal.io/server/common/persistence"
    "go.uber.org/mock/gomock"
)

func TestDeletedMarkParity(t *testing.T) {
    data, err := os.ReadFile(os.Getenv("MARK_CASES"))
    require.NoError(t, err)
    var cases [][]json.RawMessage
    require.NoError(t, json.Unmarshal(data, &cases))
    out, err := os.Create(os.Getenv("MARK_TRACE"))
    require.NoError(t, err)
    defer out.Close()
    for _, c := range cases {
        var global bool
        var state enumspb.NamespaceState
        var version int64
        var outcome string
        for i, v := range []any{&global, &state, &version, &outcome} {
            require.NoError(t, json.Unmarshal(c[i], v))
        }
        steps := [][]any{}
        store := persistence.NewMockMetadataManager(gomock.NewController(t))
        store.EXPECT().GetMetadata(gomock.Any()).DoAndReturn(func(ctx context.Context) (*persistence.GetMetadataResponse, error) {
            steps = append(steps, []any{"metadata", headers.GetCallerInfo(ctx).CallerName})
            if outcome == "metadata" { return nil, serviceerror.NewUnavailable("metadata") }
            return &persistence.GetMetadataResponse{NotificationVersion: version}, nil
        })
        if outcome != "metadata" {
            store.EXPECT().GetNamespace(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, req *persistence.GetNamespaceRequest) (*persistence.GetNamespaceResponse, error) {
                steps = append(steps, []any{"read", headers.GetCallerInfo(ctx).CallerName, req.Name, req.ID})
                if outcome == "read" { return nil, serviceerror.NewNamespaceNotFound(req.Name) }
                detail := &persistencespb.NamespaceDetail{Info: &persistencespb.NamespaceInfo{Id:"abcde123", Name:"test", State:state, Owner:"owner"}, ConfigVersion: 17, FailoverVersion: 23}
                return &persistence.GetNamespaceResponse{Namespace:detail, IsGlobalNamespace:global, NotificationVersion:7}, nil
            })
        }
        if outcome == "ok" || outcome == "write" {
            store.EXPECT().UpdateNamespace(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, req *persistence.UpdateNamespaceRequest) error {
                d := req.Namespace
                steps = append(steps, []any{"write", headers.GetCallerInfo(ctx).CallerName, req.NotificationVersion, req.IsGlobalNamespace, d.Info.Id, d.Info.Name, int32(d.Info.State), d.Info.Owner, d.ConfigVersion, d.FailoverVersion})
                if outcome == "write" { return serviceerror.NewUnavailable("write") }
                return nil
            })
        }
        a := &localActivities{metadataManager:store, logger:log.NewNoopLogger()}
        err := a.MarkNamespaceDeletedActivity(context.Background(), "test")
        if err != nil { steps = append(steps, []any{"error", reflect.TypeOf(err).Elem().String(), err.Error()}) }
        require.NoError(t, json.NewEncoder(out).Encode(steps))
    }
}
