package history

import (
	"os"
	"strings"
	"time"

	p "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/persistence"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (s *ScavengerTestSuite) TestLiveMinimumAge() {
	minimum := time.Hour
	s.scavenger.historyDataMinAge = func() time.Duration { return minimum }
	var eligible []string
	for _, row := range []struct {
		name string
		age  time.Duration
	}{
		{"raise", 2 * time.Hour},
		{"protected", 2 * time.Hour},
		{"lower", 5 * time.Hour},
		{"orphan", 2 * time.Hour},
	} {
		task := s.scavenger.filterTask(persistence.HistoryBranchDetail{
			BranchInfo: &p.HistoryBranch{TreeId: treeID1, BranchId: branchID1},
			ForkTime:   timestamppb.New(time.Now().Add(-row.age)),
			Info:       "ns:" + row.name + ":run",
		})
		if task != nil {
			eligible = append(eligible, task.workflowID)
			switch task.workflowID {
			case "raise":
				minimum = 4 * time.Hour
			case "lower":
				minimum = time.Hour
			}
		}
	}
	s.Require().Equal([]string{"raise", "lower", "orphan"}, eligible)
	s.Require().EqualValues(1, s.scavenger.hbd.SkipCount)
	s.Require().NoError(os.WriteFile(os.Getenv("SCANNER_AGE_RESULT"), []byte(strings.Join(eligible, ",")), 0600))
}
