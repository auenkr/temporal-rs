package main

import (
	"context"
	"os"
	"time"

	"github.com/stretchr/testify/require"
	instance "go.temporal.io/auto-scaled-workers/wci/workflow"
	wci "go.temporal.io/auto-scaled-workers/wci/workflow/iface"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/worker"
    "go.temporal.io/server/common/sdk"
)

func timerMode() bool { return os.Getenv("CONTROLLER_TIMERS") == "1" }

func (s *controllerSwitch) dump() wci.WorkerControllerInstanceLocalState {
	r, err := s.cli.QueryWorkflow(s.ctx, s.id, "", wci.QueryDumpWorkerControllerInstanceLocalState)
	require.NoError(s.t, err)
	var state wci.WorkerControllerInstanceLocalState
	require.NoError(s.t, r.Get(&state))
	require.NotNil(s.t, state.NextPollTime)
	return state
}

func (s *controllerSwitch) waitFired(run string) {
	t := s.t
	for deadline := time.Now().Add(65 * time.Second); ; {
		for _, ev := range s.history(run).Events {
			if ev.GetTimerFiredEventAttributes() != nil {
				return
			}
		}
		require.True(t, time.Now().Before(deadline), "stats timer did not fire while stopped")
		time.Sleep(500 * time.Millisecond)
	}
}

func (s *controllerSwitch) verifyTimers(run string, prior wci.WorkerControllerInstanceLocalState) {
	t := s.t
	var fired, armed, signals int
	var calls []string
	for deadline := time.Now().Add(75 * time.Second); ; {
		fired, armed, signals = 0, 0, 0
		calls = nil
		var completed int
		var pullID,resizeID int64
		for _, ev := range s.history(run).Events {
			require.Nil(t, ev.GetWorkflowTaskFailedEventAttributes())
			if a:=ev.GetActivityTaskFailedEventAttributes();a!=nil{
                require.True(t,driftResize())
                require.NotZero(t,resizeID)
                require.Equal(t,resizeID,a.ScheduledEventId)
                require.Equal(t,"StaleResize",a.Failure.GetApplicationFailureInfo().GetType())
            }
			require.Nil(t, ev.GetActivityTaskTimedOutEventAttributes())
			if ev.GetTimerStartedEventAttributes() != nil {
				armed++
			}
			if ev.GetTimerFiredEventAttributes() != nil {
				fired++
			}
			if a := ev.GetActivityTaskScheduledEventAttributes(); a != nil {
				calls = append(calls, a.ActivityType.Name)
                if a.ActivityType.Name=="UpdateWorkerSetSize"{resizeID=ev.EventId}
				if a.ActivityType.Name == "PullStats" {
					pullID = ev.EventId
				}
				if resizeMode() && a.ActivityType.Name == "UpdateWorkerSetSize" || actionMode() && a.ActivityType.Name == "InvokeWorker" {
					require.EqualValues(t, 2, a.RetryPolicy.GetMaximumAttempts())
					require.Equal(t, 2*time.Minute, a.StartToCloseTimeout.AsDuration())
				} else if a.ActivityType.Name == "PullStats" {
					require.EqualValues(t, 1, a.RetryPolicy.GetMaximumAttempts())
				} else {
					require.EqualValues(t, 3, a.RetryPolicy.GetMaximumAttempts())
				}
			}
			if a := ev.GetActivityTaskCompletedEventAttributes(); a != nil {
				expected := s.identity
				if a.ScheduledEventId == pullID {
					expected = resizeOrigin(expected)
				}
				require.Equal(t, expected, a.Identity)
				completed++
			}
			if a := ev.GetSignalExternalWorkflowExecutionInitiatedEventAttributes(); a != nil {
				require.Equal(t, "sync-validation-status", a.SignalName)
                if driftResize(){
                    var status wci.ValidationStatus
                    require.NoError(t,sdk.PreferProtoDataConverter.FromPayloads(a.Input,&status))
                    if signals==0{
                        require.Equal(t,"failed",string(status.Status))
                        require.Equal(t,"observed capacity changed",status.ErrMessage)
                    }else{
                        require.Equal(t,"success",string(status.Status))
                        require.Empty(t,status.ErrMessage)
                    }
                }
				signals++
			}
		}
		if armed >= 4 && completed >= 2 {
			break
		}
		require.True(t, time.Now().Before(deadline), "timer work incomplete %v fires=%d starts=%d", calls, fired, armed)
		time.Sleep(500 * time.Millisecond)
	}
	require.Equal(t, 4, armed)
	require.Equal(t, 2, fired)
	if driftResize(){require.Equal(t,2,signals)}else{require.Equal(t,1,signals)}
	require.Equal(t, timerCalls(), calls)
	after := s.dump()
	require.Equal(t, prior.Spec, after.Spec)
	require.Equal(t, prior.ConflictToken, after.ConflictToken)
	require.True(t, after.NextPollTime.AsTime().After(prior.NextPollTime.AsTime()))
	require.Equal(t, "success", string(after.ValidationStatus.Status))
	require.True(t, after.ValidationStatus.LastValidationTime.After(prior.ValidationStatus.LastValidationTime))
	require.Len(t, after.ScalingStatus, len(prior.Spec.ScalingGroupSpecs))
	for name := range prior.Spec.ScalingGroupSpecs {
		want := float64(1)
		if name == "primary" && (len(prior.Spec.ScalingGroupSpecs) == 2 || resizeMode() && resizeOrigin(s.identity) == downWorker()) {
			want = 2
		}
		require.Equal(t, want, after.ScalingStatus[name]["polls"])
	}
	if actionMode() {
		s.checkEffect(run, prior, after)
	} else if resizeMode() {
		s.verifyResizeEffect(run, prior, after)
	}
	t.Logf("verified fired timers worker=%s groups=%d status=%v actions=%v registration=0", s.identity, len(after.ScalingStatus), after.ScalingStatus, calls)
}

func timerCalls() []string {
	if resizeMode() {
		return []string{"PullStats", "UpdateWorkerSetSize", "ValidateSpec"}
	}
	if actionMode() {
		return []string{"PullStats", "InvokeWorker", "ValidateSpec"}
	}
	return []string{"PullStats", "ValidateSpec"}
}

func registerPoll(w worker.Worker) {
	if resizeMode() {
		registerResize(w)
	}
	if actionMode() {
		registerInvoke(w)
	}
	w.RegisterActivityWithOptions(func(ctx context.Context, r *instance.PullStatsActivityRequest) (*instance.PullStatsActivityResponse, error) {
		if _, err := assignments(*r.Spec); err != nil {
			return nil, err
		}
		if resizeMode() {
			return resizePoll(ctx, r)
		}
		status := map[string]wci.ScalingAlgorithmStatus{}
		result := &instance.PullStatsActivityResponse{UpdatedScalingStatus: status, NextPollSeconds: 80}
		for name := range r.Spec.ScalingGroupSpecs {
			v, _ := r.ScalingStatus[name]["polls"].(float64)
			if actionMode() {
				backlog := int64(3)
				if name == "secondary" {
					backlog = 1000000
				} else if v > 0 {
					backlog = 2
				}
				resp, err := decision(ctx, backlog, r.ScalingStatus[name], name == "secondary")
				if err != nil {
					return nil, err
				}
				for _, a := range resp.Actions {
					a.ScalingGroupKey = name
					result.Actions = append(result.Actions, a)
				}
				status[name] = resp.Status
				status[name]["polls"] = v + 1
			} else {
				status[name] = wci.ScalingAlgorithmStatus{"polls": v + 1}
			}
		}
		return result, nil
	}, activity.RegisterOptions{Name: "PullStats"})
}
