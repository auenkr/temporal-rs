package matching

import (
	"fmt"
	"time"

	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/testlogger"
)

func (s *BacklogManagerTestSuite) TestSyntheticFIFOSecondFirst() {
	s.setupToCaptureTasks()
	blm, tr, start := s.initPriReaderAtEnd()
	s.Require().Zero(start)
	tr.signalNewTasks(s.createTasksAt(blm, 1, 2))
	tr.lastGCTime = time.Now().Add(-16 * time.Second)
	rows := func() int { return s.taskMgr.getTaskCount(blm.db.queue) }
	s.Require().Equal(2, rows())
	for step, id := range []int64{2, 2, 1, 2} {
		tr.lock.Lock()
		passed := tr.ackTaskLocked(id)
		tr.maybeGCLocked()
		level, loaded, deleting := tr.ackLevel, tr.loadedTasks, tr.inGC
		tr.lock.Unlock()
		s.Require().Equal(step == 2, deleting)
		if deleting {
			await.RequireTrue(s.T(), func() bool {
				tr.lock.Lock()
				defer tr.lock.Unlock()
				return !tr.inGC && tr.gcAckLevel == 2
			}, awaitQuickly)
		}
		count := rows()
		s.Require().Equal([]int64{0, 0, 2, 0}[step], passed)
		s.Require().Equal([]int64{0, 0, 2, 2}[step], level)
		s.Require().Equal([]int{1, 1, 0, 0}[step], loaded)
		s.Require().Equal([]int{2, 2, 0, 0}[step], count)
		fmt.Printf("FIFO id=%d passed=%d watermark=%d loaded=%d delete=%t rows=%d\n", id, passed, level, loaded, deleting, count)
		if step == 0 {
			s.logger.Expect(testlogger.Error, "failed assertion: completed task was already acked")
		}
		if step == 2 {
			s.logger.Expect(testlogger.Error, "failed assertion: completed task not found in oustandingTasks")
		}
	}
}
