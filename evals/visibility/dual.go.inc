package visibility

import (
	"context"
	"errors"
    "fmt"
    "go.temporal.io/api/serviceerror"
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

func TestHistoryDualErrors(t *testing.T) {
    for _, primaryFirst := range []bool{true, false} {
        for _, primaryPermanent := range []bool{false, true} {
            for _, secondaryPermanent := range []bool{false, true} {
                ctrl := gomock.NewController(t)
                sql, es := manager.NewMockVisibilityManager(ctrl), manager.NewMockVisibilityManager(ctrl)
                selector := newDefaultManagerSelector(sql, es, dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false), dynamicconfig.GetStringPropertyFn(SecondaryVisibilityWritingModeDual))
                dual := NewVisibilityManagerDual(sql, es, selector, dynamicconfig.GetBoolPropertyFn(false))
                failure := func(store string, permanent bool) error {
                    if permanent { return serviceerror.NewInvalidArgument(store+" invalid") }
                    return serviceerror.NewUnavailable(store+" unavailable")
                }
                p, s := failure("sql", primaryPermanent), failure("es", secondaryPermanent)
                ready := make(chan struct{})
                fail := func(first bool, cause error) func(context.Context, *manager.VisibilityDeleteWorkflowExecutionRequest) error {
                    return func(context.Context, *manager.VisibilityDeleteWorkflowExecutionRequest) error {
                        if first { close(ready) } else { <-ready }
                        return cause
                    }
                }
                req := &manager.VisibilityDeleteWorkflowExecutionRequest{}
                sql.EXPECT().DeleteWorkflowExecution(gomock.Any(),req).DoAndReturn(fail(primaryFirst,p))
                es.EXPECT().DeleteWorkflowExecution(gomock.Any(),req).DoAndReturn(fail(!primaryFirst,s))
                err := dual.DeleteWorkflowExecution(context.Background(),req)
                require.ErrorIs(t,err,p)
                require.ErrorIs(t,err,s)
                require.Equal(t,p.Error()+"\n"+s.Error(),err.Error())
                fmt.Printf("dual-case %t %q\n", primaryFirst, err.Error())
                sql.EXPECT().Close()
                es.EXPECT().Close()
                dual.Close()
            }
        }
    }
}
