package history

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"

	"go.temporal.io/server/api/historyservice/v1"
	p "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/persistence"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (s *ScavengerTestSuite) TestInspectionPool() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var rows []persistence.HistoryBranchDetail
	for i := range 11 {
		rows = append(rows, persistence.HistoryBranchDetail{
			BranchInfo: &p.HistoryBranch{TreeId: treeID1, BranchId: branchID1},
			ForkTime:   timestamppb.New(time.Now().Add(-72 * time.Hour)),
			Info:       fmt.Sprintf("ns:row-%d:run", i),
		})
	}
	s.mockExecutionManager.EXPECT().GetAllHistoryTreeBranches(gomock.Any(), gomock.Any()).Return(
		&persistence.GetAllHistoryTreeBranchesResponse{Branches: rows}, nil)
	entered := make(chan string, len(rows))
	release := make(chan struct{}, 1)
	s.mockHistoryClient.EXPECT().DescribeMutableState(gomock.Any(), gomock.Any()).Times(len(rows)).DoAndReturn(
		func(ctx context.Context, req *historyservice.DescribeMutableStateRequest, _ ...grpc.CallOption) (*historyservice.DescribeMutableStateResponse, error) {
			entered <- req.Execution.WorkflowId
			select {
			case <-release:
				return &historyservice.DescribeMutableStateResponse{}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		})
	done := make(chan ScavengerHeartbeatDetails, 1)
	go func() {
		counts, _ := s.scavenger.Run(ctx)
		done <- counts
	}()
	seen := map[string]bool{}
	read := func() {
		select {
		case id := <-entered:
			s.Require().False(seen[id])
			seen[id] = true
		case <-ctx.Done():
			s.T().Fatal("timed out waiting for an inspector")
		}
	}
	s.Require().Equal(10, numWorker)
	for range numWorker {
		read()
	}
	s.Require().False(seen["row-10"])
	release <- struct{}{}
	read()
	close(release)
	select {
	case counts := <-done:
		s.Require().Equal(ScavengerHeartbeatDetails{SuccessCount: 11, CurrentPage: 1}, counts)
	case <-ctx.Done():
		s.T().Fatal("inspection pool did not drain")
	}
}

func (s *ScavengerTestSuite) TestCrossPageInspection() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for page := range 2 {
		response := &persistence.GetAllHistoryTreeBranchesResponse{NextPageToken: []byte{byte(page + 1)}}
		for i := range 100 {
			response.Branches = append(response.Branches, persistence.HistoryBranchDetail{
				BranchInfo: &p.HistoryBranch{TreeId: treeID1, BranchId: branchID1},
				ForkTime:   timestamppb.New(time.Now().Add(-72 * time.Hour)),
				Info:       fmt.Sprintf("ns:row-%d:run", page*100+i),
			})
		}
		s.mockExecutionManager.EXPECT().GetAllHistoryTreeBranches(gomock.Any(), gomock.Any()).Return(response, nil)
	}
	s.mockExecutionManager.EXPECT().GetAllHistoryTreeBranches(gomock.Any(), gomock.Any()).Return(
		&persistence.GetAllHistoryTreeBranchesResponse{}, nil)
	blocked, release := make(chan struct{}), make(chan struct{})
	second := make(chan string, 100)
	s.mockHistoryClient.EXPECT().DescribeMutableState(gomock.Any(), gomock.Any()).Times(200).DoAndReturn(
		func(ctx context.Context, req *historyservice.DescribeMutableStateRequest, _ ...grpc.CallOption) (*historyservice.DescribeMutableStateResponse, error) {
			id := req.Execution.WorkflowId
			if id == "row-99" {
				close(blocked)
				select {
				case <-release:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			} else if len(id) == len("row-100") {
				second <- id
			}
			return &historyservice.DescribeMutableStateResponse{}, nil
		})
	done := make(chan ScavengerHeartbeatDetails, 1)
	go func() {
		counts, _ := s.scavenger.Run(ctx)
		done <- counts
	}()
	select {
	case <-blocked:
	case <-ctx.Done():
		s.T().Fatal("page one never blocked")
	}
	seen := map[string]bool{}
	for range 100 {
		select {
		case id := <-second:
			s.Require().False(seen[id])
			seen[id] = true
		case <-ctx.Done():
			s.T().Fatal("page two stalled behind page one")
		}
	}
	s.scavenger.Lock()
	pending := s.scavenger.hbd
	s.scavenger.Unlock()
	s.T().Logf("100 second-page calls before release, Go progress %+v", pending)
	s.Require().GreaterOrEqual(pending.CurrentPage, 2)
	s.Require().Less(pending.SuccessCount, 200)
	close(release)
	select {
	case counts := <-done:
		s.Require().Equal(ScavengerHeartbeatDetails{SuccessCount: 200, CurrentPage: 3}, counts)
	case <-ctx.Done():
		s.T().Fatal("pending row did not drain")
	}
}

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
