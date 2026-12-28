package deletenamespace

import (
    "context"
    "encoding/json"
    "os"
    "strings"
    "testing"

    "github.com/stretchr/testify/require"
    "go.temporal.io/api/serviceerror"
    "go.temporal.io/server/common/headers"
    "go.temporal.io/server/common/log"
    "go.temporal.io/server/common/namespace"
    "go.temporal.io/server/common/persistence"
    "go.uber.org/mock/gomock"
)

func TestDeletedNameParity(t *testing.T) {
    data, err := os.ReadFile(os.Getenv("NAME_CASES"))
    require.NoError(t, err)
    var cases [][3]string
    require.NoError(t, json.Unmarshal(data, &cases))
    out, err := os.Create(os.Getenv("NAME_TRACE"))
    require.NoError(t, err)
    defer out.Close()
    for _, c := range cases {
        store := persistence.NewMockMetadataManager(gomock.NewController(t))
        calls := [][2]string{}
        var replies []string
        if c[2] != "" { replies = strings.Split(c[2], ",") }
        store.EXPECT().GetNamespace(gomock.Any(), gomock.Any()).Times(len(replies)).DoAndReturn(
            func(ctx context.Context, req *persistence.GetNamespaceRequest) (*persistence.GetNamespaceResponse, error) {
                require.Empty(t, req.ID)
                reply := replies[len(calls)]
                calls = append(calls, [2]string{headers.GetCallerInfo(ctx).CallerName, req.Name})
                switch reply {
                case "taken": return &persistence.GetNamespaceResponse{}, nil
                case "missing": return nil, serviceerror.NewNamespaceNotFound(req.Name)
                case "generic": return nil, serviceerror.NewNotFound("missing")
                case "unavailable": return nil, serviceerror.NewUnavailable("offline")
                default: panic(reply)
                }
            })
        a := &localActivities{metadataManager: store, logger: log.NewNoopLogger()}
        result, err := a.GenerateDeletedNamespaceNameActivity(context.Background(), namespace.ID(c[0]), namespace.Name(c[1]))
        message := ""
        if err != nil { message = err.Error() }
        require.NoError(t, json.NewEncoder(out).Encode([]any{calls, result, message}))
    }
}
