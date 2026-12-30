package history

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/api/historyservice/v1"
	p "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common/persistence"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Exchange the scanner's JSON heartbeat details with the Rust activity.
// Hold the third fetch so it cannot overwrite the page-two cursor.
func (s *ScavengerTestSuite) TestTransientHandoff() {
	dir := os.Getenv("RETENTION_DIR")
	s.Require().NotEmpty(dir)
	source := os.Getenv("CHECKPOINT_SOURCE")
	sender := source == ""
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	start := 0
	if !sender {
		data, err := os.ReadFile(filepath.Join(dir, source+".json"))
		s.Require().NoError(err)
		s.Require().NoError(json.Unmarshal(data, &s.scavenger.hbd))
		if source != "rust-open" {
			start = 200
		}
	}
	release := make(chan struct{})
	var mu sync.Mutex
	var calls []string
	s.mockExecutionManager.EXPECT().GetAllHistoryTreeBranches(gomock.Any(), gomock.Any()).Times(3 - start/100).DoAndReturn(
		func(ctx context.Context, req *persistence.GetAllHistoryTreeBranchesRequest) (*persistence.GetAllHistoryTreeBranchesResponse, error) {
			page := 0
			if len(req.NextPageToken) != 0 {
				page = int(req.NextPageToken[0])
			}
			if sender && page == 2 {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			response := &persistence.GetAllHistoryTreeBranchesResponse{}
			if page < 2 {
				response.NextPageToken = []byte{byte(page + 1)}
			}
			for i := page * 100; i < min(201, (page+1)*100); i++ {
				response.Branches = append(response.Branches, persistence.HistoryBranchDetail{
					BranchInfo: &p.HistoryBranch{TreeId: treeID1, BranchId: branchID1},
					ForkTime:   timestamppb.New(time.Now().Add(-72 * time.Hour)),
					Info:       fmt.Sprintf("ns:row-%03d:run", i),
				})
			}
			return response, nil
		})
	end := 201
	if sender {
		end = 200
	}
	s.mockHistoryClient.EXPECT().DescribeMutableState(gomock.Any(), gomock.Any()).Times(end - start).DoAndReturn(
		func(ctx context.Context, req *historyservice.DescribeMutableStateRequest, _ ...grpc.CallOption) (*historyservice.DescribeMutableStateResponse, error) {
			id := req.Execution.WorkflowId
			mu.Lock()
			calls = append(calls, id)
			mu.Unlock()
			if sender && id == "row-000" {
				return nil, serviceerror.NewUnavailable("transient")
			}
			if sender && id == "row-099" {
				select {
				case <-release:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return &historyservice.DescribeMutableStateResponse{}, nil
		})
	done := make(chan ScavengerHeartbeatDetails, 1)
	go func() {
		result, _ := s.scavenger.Run(ctx)
		done <- result
	}()
	if sender {
		for _, phase := range []string{"open", "closed"} {
			expected := 198
			if phase == "closed" {
				close(release)
				expected++
			}
			var snapshot ScavengerHeartbeatDetails
			s.Require().Eventually(func() bool {
				s.scavenger.Lock()
				snapshot = s.scavenger.hbd
				s.scavenger.Unlock()
				return snapshot.SuccessCount == expected && snapshot.ErrorCount == 1 && snapshot.CurrentPage == 2
			}, 6*time.Second, 5*time.Millisecond)
			s.Require().Equal([]byte{2}, snapshot.NextPageToken)
			data, err := json.Marshal(snapshot)
			s.Require().NoError(err)
			s.Require().NoError(os.WriteFile(filepath.Join(dir, "go-"+phase+".json"), data, 0600))
			s.T().Logf("Go %s snapshot %s", phase, data)
		}
		cancel()
	}
	select {
	case counts := <-done:
		if !sender {
			want := ScavengerHeartbeatDetails{CurrentPage: 3, SuccessCount: 200, ErrorCount: 1}
			switch source {
			case "go-open":
				want.SuccessCount-- // The advertised cursor skips unfinished row 99.
			case "rust-open":
				want.SuccessCount, want.ErrorCount = 201, 0
			}
			s.Require().Equal(want, counts)
			s.T().Logf("%s -> Go inspected [%d,%d), totals %+v", source, start, end, counts)
		}
	case <-time.After(10 * time.Second):
		s.T().Fatal("scanner failed to drain")
	}
	mu.Lock()
	defer mu.Unlock()
	slices.Sort(calls)
	s.Require().Len(calls, end-start)
	for i, id := range calls {
		s.Require().Equal(fmt.Sprintf("row-%03d", start+i), id)
	}
}
