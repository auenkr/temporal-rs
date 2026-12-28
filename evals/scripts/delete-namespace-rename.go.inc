package deletenamespace

import (
    "context"
    "encoding/json"
    "os"
    "reflect"
    "testing"

    "github.com/stretchr/testify/require"
    "go.temporal.io/api/serviceerror"
    "go.temporal.io/server/common/headers"
    "go.temporal.io/server/common/log"
    "go.temporal.io/server/common/namespace"
    "go.temporal.io/server/common/persistence"
    "go.uber.org/mock/gomock"
)

func TestDeletedRenameParity(t *testing.T) {
    data, err := os.ReadFile(os.Getenv("RENAME_CASES"))
    require.NoError(t, err)
    var cases [][4]string
    require.NoError(t, json.Unmarshal(data, &cases))
    out, err := os.Create(os.Getenv("RENAME_TRACE"))
    require.NoError(t, err)
    defer out.Close()
    store := persistence.NewMockMetadataManager(gomock.NewController(t))
    logger := &captureEventLogger{}
    a := &localActivities{metadataManager: store, logger: log.NewNoopLogger(), eventLogger: logger}
    for _, c := range cases {
        steps := [][]string{}
        logger.records = nil
        a.emitNamespaceLifecycleEvents = nil
        if c[2] != "unset" {
            a.emitNamespaceLifecycleEvents = func() bool {
                steps = append(steps, []string{"gate"})
                return c[2] == "on"
            }
        }
        if c[3] != "noop" {
            store.EXPECT().RenameNamespace(gomock.Any(), gomock.Any()).DoAndReturn(
                func(ctx context.Context, req *persistence.RenameNamespaceRequest) error {
                    steps = append(steps, []string{"rename", headers.GetCallerInfo(ctx).CallerName, req.PreviousName, req.NewName})
                    switch c[3] {
                    case "ok": return nil
                    case "missing": return serviceerror.NewNamespaceNotFound(req.PreviousName)
                    case "unavailable": return serviceerror.NewUnavailable("offline")
                    default: panic(c[3])
                    }
                })
        }
        err := a.RenameNamespaceActivity(context.Background(), "abcde123", namespace.Name(c[0]), namespace.Name(c[1]))
        for _, rec := range logger.records {
            var details map[string]string
            require.NoError(t, json.Unmarshal([]byte(attrString(rec, "details")), &details))
            steps = append(steps, []string{attrString(rec, "phase"), attrString(rec, "namespace"), attrString(rec, "namespace_id"), details["renamed_to"]})
        }
        if err != nil { steps = append(steps, []string{"error", reflect.TypeOf(err).Elem().String(), err.Error()}) }
        require.NoError(t, json.NewEncoder(out).Encode(steps))
    }
}
