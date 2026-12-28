package matching

import (
	"context"
	"fmt"
	"time"

	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/persistence"
	"go.temporal.io/server/common/primitives/timestamp"
	"go.temporal.io/server/common/testing/await"
)

func (s *BacklogManagerTestSuite) TestSyntheticFIFORestartGap() {
	s.cfgcli.OverrideSetting(dynamicconfig.MatchingTaskDeleteInterval, time.Hour)
	s.setupToCaptureTasks()
	first := s.blm.(*priBacklogManagerImpl)
	q := first.db.queue
	rows := func() int { return s.taskMgr.getTaskCount(q) }
	check := func(phase string, lease, level int64, count int) {
		stored, err := s.taskMgr.GetTaskQueue(s.T().Context(), &persistence.GetTaskQueueRequest{
			NamespaceID: q.NamespaceId(), TaskQueue: q.PersistenceName(), TaskType: q.TaskType(),
		})
		s.Require().NoError(err)
		s.Require().Equal(lease, stored.RangeID)
		s.Require().Equal(level, stored.TaskQueueInfo.AckLevel)
		s.Require().Equal(level, stored.TaskQueueInfo.Subqueues[0].AckLevel)
		s.Require().Equal(count, rows())
		fmt.Printf("FIFO phase=%s lease=%d watermark=%d rows=%d\n", phase, lease, level, count)
	}
	first.Start()
	s.Require().NoError(first.WaitUntilInitialized(s.T().Context()))
	for range 2 {
		s.Require().NoError(first.SpoolTask(&persistencespb.TaskInfo{
			CreateTime: timestamp.TimeNowPtrUtc(), ExpiryTime: timestamp.TimeNowPtrUtcAddSeconds(3000),
		}))
	}
	await.RequireTrue(s.T(), func() bool { return s.capturedTasksLen() == 2 }, awaitQuickly)
	original := s.capturedTasks()
	s.Require().EqualValues(1, original[0].event.TaskId)
	s.Require().EqualValues(2, original[1].event.TaskId)
	original[1].finish(nil)
	first.Stop()
	s.cancelCtx()
	check("stopped-after-2", 1, 0, 2)

	ctx, cancel := context.WithCancel(s.T().Context())
	defer cancel()
	next := newPriBacklogManager(ctx, s.ptqMgr, first.config, s.taskMgr, s.logger, s.logger, nil, s.metricsCap, false)
	next.Start()
	s.Require().NoError(next.WaitUntilInitialized(ctx))
	reader := next.subqueues[0]
	await.RequireTrue(s.T(), func() bool {
		read, _ := reader.getLevels()
		return read == 100000 && s.capturedTasksLen() == 4
	}, awaitQuickly)
	replay := s.capturedTasks()[2:]
	s.Require().EqualValues(1, replay[0].event.TaskId)
	s.Require().EqualValues(2, replay[1].event.TaskId)
	_, ack := reader.getLevels()
	s.Require().Zero(ack)
	check("reloaded-1-2", 2, 0, 2)
	replay[0].finish(nil)
	s.Require().NoError(next.db.SyncState(ctx))
	check("after-1", 2, 1, 2)
	replay[1].finish(nil)
	await.RequireTrue(s.T(), func() bool { return rows() == 0 }, awaitQuickly)
	next.Stop()
	check("stopped-after-replay-2", 2, 100000, 0)
}
