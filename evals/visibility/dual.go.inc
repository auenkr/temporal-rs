package visibility

import (
	"context"
	"errors"
	"fmt"
	"go.temporal.io/api/serviceerror"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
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
					if permanent {
						return serviceerror.NewInvalidArgument(store + " invalid")
					}
					return serviceerror.NewUnavailable(store + " unavailable")
				}
				p, s := failure("sql", primaryPermanent), failure("es", secondaryPermanent)
				ready := make(chan struct{})
				fail := func(first bool, cause error) func(context.Context, *manager.VisibilityDeleteWorkflowExecutionRequest) error {
					return func(context.Context, *manager.VisibilityDeleteWorkflowExecutionRequest) error {
						if first {
							close(ready)
						} else {
							<-ready
						}
						return cause
					}
				}
				req := &manager.VisibilityDeleteWorkflowExecutionRequest{}
				sql.EXPECT().DeleteWorkflowExecution(gomock.Any(), req).DoAndReturn(fail(primaryFirst, p))
				es.EXPECT().DeleteWorkflowExecution(gomock.Any(), req).DoAndReturn(fail(!primaryFirst, s))
				err := dual.DeleteWorkflowExecution(context.Background(), req)
				require.ErrorIs(t, err, p)
				require.ErrorIs(t, err, s)
				require.Equal(t, p.Error()+"\n"+s.Error(), err.Error())
				fmt.Printf("dual-case %t %q\n", primaryFirst, err.Error())
				sql.EXPECT().Close()
				es.EXPECT().Close()
				dual.Close()
			}
		}
	}
}

// One manager sees every change of the setting. Values that the converter rejects mean off.
func TestHistoryDualLiveMode(t *testing.T) {
	ctrl := gomock.NewController(t)
	primary, secondary := manager.NewMockVisibilityManager(ctrl), manager.NewMockVisibilityManager(ctrl)
	client := dynamicconfig.NewMemoryClient()
	mode := dynamicconfig.SecondaryVisibilityWritingMode.Get(dynamicconfig.NewCollection(client, log.NewNoopLogger()))
	dual := NewVisibilityManagerDual(primary, secondary, newDefaultManagerSelector(primary, secondary, dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false), mode), dynamicconfig.GetBoolPropertyFn(false))
	var calls [2]atomic.Int32
	for i, m := range []*manager.MockVisibilityManager{primary, secondary} {
		m.EXPECT().DeleteWorkflowExecution(gomock.Any(), gomock.Any()).DoAndReturn(func(context.Context, *manager.VisibilityDeleteWorkflowExecutionRequest) error {
			calls[i].Add(1)
			return nil
		}).AnyTimes()
	}
	for _, value := range []string{"unset", "dual", "on", "bogus", "dual", "off", "on"} {
		restore := func() {}
		if value != "unset" {
			restore = client.OverrideValue(dynamicconfig.SecondaryVisibilityWritingMode.Key(), value)
		}
		before := [2]int32{calls[0].Load(), calls[1].Load()}
		require.NoError(t, dual.DeleteWorkflowExecution(context.Background(), &manager.VisibilityDeleteWorkflowExecutionRequest{}))
		fmt.Printf("mode-case %s primary=%d secondary=%d\n", value, calls[0].Load()-before[0], calls[1].Load()-before[1])
		restore()
	}
}

func TestHistoryDualShadowDeadlines(t *testing.T) {
	const unit = 600 * time.Millisecond
	for _, c := range []struct {
		name        string
		limit, hold time.Duration
		close       bool
	}{
		{"expires", unit, 5 * time.Second, false},
		{"outlives-request", 5 * time.Second, unit, false},
		{"unbounded", 0, 2 * unit, false},
		{"closed", 0, 5 * time.Second, true},
		{"closed-before-deadline", 5 * time.Second, 5 * time.Second, true},
	} {
		ctrl := gomock.NewController(t)
		primary, secondary := manager.NewMockVisibilityManager(ctrl), manager.NewMockVisibilityManager(ctrl)
		dual := NewVisibilityManagerDual(primary, secondary, newDefaultManagerSelector(primary, secondary, dynamicconfig.GetBoolPropertyFnFilteredByNamespace(false), dynamicconfig.GetStringPropertyFn(SecondaryVisibilityWritingModeOff)), dynamicconfig.GetBoolPropertyFn(true))
		ended := make(chan string, 1)
		primary.EXPECT().CountWorkflowExecutions(gomock.Any(), gomock.Any()).Return(&manager.CountWorkflowExecutionsResponse{}, nil)
		secondary.EXPECT().CountWorkflowExecutions(gomock.Any(), gomock.Any()).DoAndReturn(func(ctx context.Context, _ *manager.CountWorkflowExecutionsRequest) (*manager.CountWorkflowExecutionsResponse, error) {
			select {
			case <-ctx.Done():
				ended <- "canceled"
			case <-time.After(c.hold):
				ended <- "completed"
			}
			return nil, ctx.Err()
		})
		primary.EXPECT().Close()
		secondary.EXPECT().Close()
		start := time.Now()
		ctx, cancel := context.WithCancel(context.Background())
		if c.limit > 0 {
			ctx, cancel = context.WithDeadline(context.Background(), start.Add(c.limit))
		}
		_, err := dual.CountWorkflowExecutions(ctx, &manager.CountWorkflowExecutionsRequest{})
		// The request ends here, long before its deadline.
		cancel()
		require.NoError(t, err)
		main := time.Since(start) < 300*time.Millisecond
		early := false
		select {
		case end := <-ended:
			early = true
			ended <- end
		case <-time.After(300 * time.Millisecond):
		}
		if c.close {
			dual.Close()
		}
		select {
		case end := <-ended:
			fmt.Printf("shadow-case %s main=%t early=%t end=%s units=%d\n", c.name, main, early, end, time.Since(start)/unit)
		case <-time.After(4 * time.Second):
			t.Fatal("shadow read did not end")
		}
		if !c.close {
			dual.Close()
		}
	}
}
