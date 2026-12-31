package visibility

import (
    "context"
    "errors"
    "testing"

    "github.com/stretchr/testify/require"
    "go.temporal.io/server/common/dynamicconfig"
    "go.temporal.io/server/common/persistence/visibility/manager"
    "go.uber.org/mock/gomock"
)

// Exercise the pinned manager itself with a successful primary and a failed
// secondary. History must replay the same request to both before acknowledging it.
func TestHistoryDualReplay(t *testing.T) {
    ctrl := gomock.NewController(t)
    sql, es := manager.NewMockVisibilityManager(ctrl), manager.NewMockVisibilityManager(ctrl)
    selector := newDefaultManagerSelector(sql, es, dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false), dynamicconfig.GetStringPropertyFn(SecondaryVisibilityWritingModeDual))
    dual := NewVisibilityManagerDual(sql, es, selector, dynamicconfig.GetBoolPropertyFn(false))
    sql.EXPECT().Close()
    es.EXPECT().Close()
    defer dual.Close()
    req := &manager.RecordWorkflowExecutionStartedRequest{}
    down := errors.New("secondary unavailable")
    sql.EXPECT().RecordWorkflowExecutionStarted(gomock.Any(), req).Return(nil).Times(2)
    gomock.InOrder(es.EXPECT().RecordWorkflowExecutionStarted(gomock.Any(), req).Return(down), es.EXPECT().RecordWorkflowExecutionStarted(gomock.Any(), req).Return(nil))
    require.ErrorIs(t, dual.RecordWorkflowExecutionStarted(context.Background(), req), down)
    require.NoError(t, dual.RecordWorkflowExecutionStarted(context.Background(), req))
}
