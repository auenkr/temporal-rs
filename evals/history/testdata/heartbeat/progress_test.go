package workflow

import (
	"fmt"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/common/clock"
	"go.uber.org/mock/gomock"
)

type heartbeatClock struct {
	clock.TimeSource
	at time.Time
}

func (c *heartbeatClock) Now() time.Time {
	now := c.at
	c.at = now.Add(time.Second)
	return now
}

func (s *mutableStateSuite) TestFailureHeartbeatClock() {
	s.mockEventsCache.EXPECT().PutEvent(gomock.Any(), gomock.Any()).AnyTimes()
	ms := s.mutableState
	original := ms.timeSource
	for _, final := range []bool{false, true} {
		ai := s.scheduleAndStartActivity(fmt.Sprint(final))
		base := ai.StartedTime.AsTime()
		c := &heartbeatClock{TimeSource: original, at: base}
		ms.timeSource = c
		progress := func(value string) {
			ms.UpdateActivityProgress(ai, &workflowservice.RecordActivityTaskHeartbeatRequest{
				Details: &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte(value)}}},
			})
		}
		progress("prior")
		c.at = base.Add(2 * time.Second)
		if final {
			progress("final")
		}
		ms.RecordLastActivityCompleteTime(ai)
		ms.timeSource = original
		result, err := ms.RetryActivity(ai, stackHeavyActivityFailure(8))
		s.NoError(err)
		s.Equal(enumspb.RETRY_STATE_IN_PROGRESS, result)
		fmt.Printf("CHECKPOINT %t %d %s %d %d\n", final, ai.Attempt, ai.LastHeartbeatDetails.Payloads[0].Data,
			ai.LastHeartbeatUpdateTime.AsTime().Sub(base)/time.Second, ai.LastAttemptCompleteTime.AsTime().Sub(base)/time.Second)
	}
}
