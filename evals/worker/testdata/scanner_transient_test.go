package history

import (
    "encoding/base64"
    "bytes"
    "go.temporal.io/server/common/config"
    "go.temporal.io/server/common/dynamicconfig"
    "go.temporal.io/server/common/log"
    "go.temporal.io/server/common/metrics"
    "go.temporal.io/server/common/persistence/serialization"
    store "go.temporal.io/server/common/persistence/sql"
    _ "go.temporal.io/server/common/persistence/sql/sqlplugin/postgresql"
    "go.temporal.io/server/common/resolver"
	"context"
	"encoding/json"
	"fmt"
	"github.com/jackc/pgx/v5"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
	"google.golang.org/protobuf/proto"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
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
	release, verify := s.installTransient(sender, start)
	defer verify()
	s.exchangeCheckpoint(ctx, cancel, release, dir, source, sender, start)
}

func (s *ScavengerTestSuite) installTransient(sender bool, start int) (chan struct{}, func()) {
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
	return release, func() {
		mu.Lock()
		defer mu.Unlock()
		slices.Sort(calls)
		s.Require().Len(calls, end-start)
		for i, id := range calls {
			s.Require().Equal(fmt.Sprintf("row-%03d", start+i), id)
		}
	}
}

func (s *ScavengerTestSuite) exchangeCheckpoint(ctx context.Context, cancel context.CancelFunc, release chan struct{}, dir, source string, sender bool, start int) {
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
			if phase == "closed" {
				stale, err := json.Marshal(ScavengerHeartbeatDetails{NextPageToken: snapshot.NextPageToken})
				s.Require().NoError(err)
				s.Require().NoError(os.WriteFile(filepath.Join(dir, "stale.json"), stale, 0600))
			}
			s.T().Logf("Go %s snapshot %s", phase, data)
		}
		cancel()
	}
	select {
	case counts := <-done:
		if !sender {
			want := ScavengerHeartbeatDetails{CurrentPage: 3, SuccessCount: 200, ErrorCount: 1}
			switch source {
			case "stale":
				want = ScavengerHeartbeatDetails{CurrentPage: 1, SuccessCount: 1}
			case "go-open":
				want.SuccessCount-- // The advertised cursor skips unfinished row 99.
			case "rust-open":
				want.SuccessCount, want.ErrorCount = 201, 0
			}
			s.Require().Equal(want, counts)
			s.T().Logf("%s -> Go inspected [%d,201), totals %+v", source, start, counts)
		}
	case <-time.After(10 * time.Second):
		s.T().Fatal("scanner failed to drain")
	}
}

func (s *ScavengerTestSuite) TestLiveScannerOwner() {
	ns := os.Getenv("SCANNER_HANDOFF_NAMESPACE")
	s.Require().Equal("true", os.Getenv("GITHUB_ACTIONS"))
	s.Require().True(strings.HasPrefix(ns, "evals-scanner-resume-") && len(ns) == len("evals-scanner-resume-")+36)
	role := os.Getenv("SCANNER_ROLE")
	s.Require().Contains([]string{"sender", "receiver", "fresh"}, role)
	sender := role == "sender"
	start, err := strconv.Atoi(os.Getenv("SCANNER_START"))
	s.Require().NoError(err)
	cleanup := os.Getenv("SCANNER_PHASE") == "cleanup"
	var verify func()
	if cleanup {
		verify = s.cleanupInventory(ns, role)
	} else {
		var release chan struct{}
		release, verify = s.installTransient(sender, start)
		if os.Getenv("SCANNER_PHASE") == "closed" {
			close(release)
		}
	}
	cli, err := client.Dial(client.Options{HostPort: "127.0.0.1:7233", Namespace: ns})
	s.Require().NoError(err)
	defer cli.Close()
	w := worker.New(cli, "temporal-sys-history-scanner-taskqueue-0", worker.Options{Identity: "scanner-go", MaxHeartbeatThrottleInterval: 200 * time.Millisecond})
    stopped:=make(chan struct{})
	w.RegisterActivityWithOptions(func(ctx context.Context) (ScavengerHeartbeatDetails, error) {
		if role == "fresh" {
			return s.scavenger.Run(ctx)
		}
		if !sender {
			if err := activity.GetHeartbeatDetails(ctx, &s.scavenger.hbd); err != nil {
				return ScavengerHeartbeatDetails{}, err
			}
			return s.scavenger.Run(ctx)
		}
		// Publish the scanner's current snapshot while its third fetch is held.
		// Test mode suppresses automatic per-row heartbeats.
        scanCtx,end:=context.WithCancel(ctx)
        defer end()
        drained:=make(chan struct{})
        go func(){defer close(drained);s.scavenger.Run(scanCtx)}()
		for {
			select {
			case <-ctx.Done():
				return ScavengerHeartbeatDetails{}, ctx.Err()
			case <-time.After(100 * time.Millisecond):
                if os.Getenv("SCANNER_TREE")=="1" {
                    if _,e:=os.Stat(os.Getenv("SCANNER_DONE"));e==nil{
                        end();<-drained;close(stopped)
                        return ScavengerHeartbeatDetails{},activity.ErrResultPending
                    }
                }
				s.scavenger.Lock()
				snapshot := s.scavenger.hbd
				s.scavenger.Unlock()
				if !cleanup || snapshot.CurrentPage == 1 {
					activity.RecordHeartbeat(ctx, snapshot)
				}
			}
		}
	}, activity.RegisterOptions{Name: "temporal-sys-history-scanner-scvg-activity"})
	s.Require().NoError(w.Start())
	defer w.Stop()
	s.Require().Eventually(func() bool { _, e := os.Stat(os.Getenv("SCANNER_DONE")); return e == nil }, 60*time.Second, 100*time.Millisecond)
    if sender && os.Getenv("SCANNER_TREE")=="1" {
        select{case <-stopped:case <-time.After(5*time.Second):s.T().Fatal("scanner did not drain")}
        verify();return
    }
	s.Require().False(sender)
	verify()
	if !cleanup {
		s.T().Logf("Go scanner verified [%d,201)", start)
	}
}

// Exercise the pinned scanner's orphan decision. Only the test persistence
// adapter can write, through the disposable database's scoped function.
func (s *ScavengerTestSuite) cleanupInventory(ns, role string) func() {
	ctx := context.Background()
	db, err := pgx.Connect(ctx, "postgres://temporal:temporal@127.0.0.1:5432/temporal_scanner_orphans?sslmode=disable")
	s.Require().NoError(err)
	retry := role == "receiver"
	fresh := role == "fresh"
    tree:=os.Getenv("SCANNER_TREE")=="1"
    var token []byte
    if tree{
        s.scavenger.numShards=4
        token,err=base64.StdEncoding.DecodeString(os.Getenv("SCANNER_BRANCH"));s.Require().NoError(err);s.Require().NotEmpty(token)
    }
	s.mockExecutionManager.EXPECT().GetAllHistoryTreeBranches(gomock.Any(), gomock.Any()).Times(map[bool]int{true: 1, false: 2}[retry]).DoAndReturn(func(ctx context.Context, req *persistence.GetAllHistoryTreeBranchesRequest) (*persistence.GetAllHistoryTreeBranchesResponse, error) {
		second := len(req.NextPageToken) > 0
		if second && string(req.NextPageToken) != "\x01" {
			return nil, fmt.Errorf("invalid cursor")
		}
		if second && role == "sender" {
			for {
				if _, err := os.Stat(os.Getenv("SCANNER_DONE") + ".release"); err == nil {
					break
				}
				time.Sleep(25 * time.Millisecond)
			}
		}
		rows, e := db.Query(ctx, "SELECT id FROM scan_page($1,$2,$3)", ns, second, fresh)
		if e != nil {
			return nil, e
		}
		defer rows.Close()
		resp := &persistence.GetAllHistoryTreeBranchesResponse{}
		if !second {
			resp.NextPageToken = []byte{1}
		}
		for rows.Next() {
			var id int32
			if e = rows.Scan(&id); e != nil {
				return nil, e
			}
			resp.Branches = append(resp.Branches, persistence.HistoryBranchDetail{Info: fmt.Sprintf("ns:row-%d:run", id), ForkTime: timestamppb.New(time.Now().Add(-72 * time.Hour)), BranchInfo: &p.HistoryBranch{TreeId: ns, BranchId: fmt.Sprint(id)}})
            if tree&&id==100{
                if err:=proto.Unmarshal(token,resp.Branches[len(resp.Branches)-1].BranchInfo);err!=nil{return nil,err}
            }
		}
		return resp, rows.Err()
	})
	count := 102
	if retry {
		count = 2
	}
	if fresh {
		count = 101
	}
	s.mockHistoryClient.EXPECT().DescribeMutableState(gomock.Any(), gomock.Any()).Times(count).DoAndReturn(func(_ context.Context, req *historyservice.DescribeMutableStateRequest, _ ...grpc.CallOption) (*historyservice.DescribeMutableStateResponse, error) {
		if req.Execution.WorkflowId == "row-100" {
			return nil, serviceerror.NewNotFound("synthetic orphan")
		}
		return &historyservice.DescribeMutableStateResponse{}, nil
	})
	if !fresh {
		s.mockExecutionManager.EXPECT().DeleteHistoryBranch(gomock.Any(), gomock.Any()).Times(1).DoAndReturn(func(ctx context.Context, req *persistence.DeleteHistoryBranchRequest) error {
			var branch p.HistoryBranch
            if tree{
                if !bytes.Equal(token,req.BranchToken){return fmt.Errorf("unexpected branch token")}
                if role=="sender"{
                    gate:=os.Getenv("SCANNER_DONE")
                    if e:=os.WriteFile(gate+".deleting",nil,0600);e!=nil{return e}
                    for{if _,e:=os.Stat(gate+".prepared");e==nil{break};time.Sleep(25*time.Millisecond)}
                }
                serializer:=serialization.NewSerializer()
                factory:=store.NewFactory(config.SQL{PluginName:"postgres12",DatabaseName:"temporal_scanner_orphans",User:"temporal",Password:"temporal",ConnectAddr:"127.0.0.1:5432",ConnectProtocol:"tcp",MaxConns:4,MaxIdleConns:4},resolver.NewNoopResolver(),"active",log.NewNoopLogger(),metrics.NoopMetricsHandler,serializer)
                defer factory.Close()
                sql,e:=factory.NewExecutionStore();if e!=nil{return e}
                manager:=persistence.NewExecutionManager(sql,serializer,nil,log.NewNoopLogger(),dynamicconfig.GetIntPropertyFn(4<<20),dynamicconfig.GetBoolPropertyFn(false))
                defer manager.Close()
                if e:=manager.DeleteHistoryBranch(ctx,req);e!=nil{return e}
            }else if proto.Unmarshal(req.BranchToken, &branch) != nil || branch.TreeId != ns || branch.BranchId != "100" {
				return fmt.Errorf("unexpected delete")
			}
			// Use a separate connection so a concurrent page read cannot share a pgx session.
			conn, e := pgx.Connect(ctx, "postgres://temporal:temporal@127.0.0.1:5432/temporal_scanner_orphans?sslmode=disable")
			if e != nil {
				return e
			}
			defer conn.Close(ctx)
			var affected int32
			if e = conn.QueryRow(ctx, "SELECT scan_delete($1,$2)", ns, role).Scan(&affected); e != nil {
				return e
			}
			if role == "sender" {
				<-ctx.Done()
				return ctx.Err()
			}
			if affected != 0 {
				return fmt.Errorf("repeated delete affected %d", affected)
			}
			return nil
		})
	}
	return func() { db.Close(ctx) }
}
