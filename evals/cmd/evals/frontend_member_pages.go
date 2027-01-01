package main

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"os"
	"slices"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	_ "github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	common "go.temporal.io/api/common/v1"
	admin "go.temporal.io/server/api/adminservice/v1"
	clusters "go.temporal.io/server/api/cluster/v1"
	enums "go.temporal.io/server/api/enums/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const memberIP = "127.0.0.77"

// Stale heartbeats keep these rows out of ring bootstrap. The database is
// discarded with the Actions job and the fixture never contacts these hosts.
func seedFrontendMembers(ctx context.Context) (map[int]*clusters.ClusterMember, error) {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("DBNAME") != "temporal_business_ids" || os.Getenv("VISIBILITY_DBNAME") != "temporal_visibility_business_ids" {
		return nil, fmt.Errorf("synthetic membership requires disposable Actions stores")
	}
	const insert = "INSERT INTO cluster_membership (membership_partition,host_id,rpc_address,rpc_port,role,session_start,last_heartbeat,record_expiry) VALUES "
	var add func(...any) error
	if os.Getenv("MIGRATION_MYSQL") == "true" {
		if os.Getenv("SQL_PORT") != "33306" || os.Getenv("SQL_USER") != "root" {
			return nil, fmt.Errorf("unexpected MySQL fixture")
		}
		db, err := sql.Open("mysql", "root:"+os.Getenv("SQL_PASSWORD")+"@tcp(127.0.0.1:33306)/temporal_business_ids")
		if err != nil {
			return nil, err
		}
		defer db.Close()
		add = func(args ...any) error {
			_, err := db.ExecContext(ctx, insert+"(0,?,?,?,?,?,?,?)", args...)
			return err
		}
	} else {
		db, err := workflowEvalDB(ctx)
		if err != nil {
			return nil, err
		}
		defer db.Close(ctx)
		add = func(args ...any) error {
			_, err := db.Exec(ctx, insert+"(0,$1,$2,$3,$4,$5,$6,$7)", args...)
			return err
		}
	}
	now := time.Now().UTC().Truncate(time.Second)
	want := map[int]*clusters.ClusterMember{}
	for _, i := range []int{5, 2, 6, 1, 3, 4} {
		id := uuid.UUID{0: byte(i * 40), 6: 0x40, 8: 0x80, 15: byte(i)}
		start := now.Add(time.Duration(i-24) * time.Hour)
		beat, expiry := now.Add(-time.Hour), now.Add(time.Hour)
		role := enums.CLUSTER_MEMBER_ROLE_WORKER
		if i == 2 {
			beat = now.Add(-6 * time.Hour)
		}
		if i == 3 {
			expiry = now.Add(-time.Minute)
		}
		if i == 4 {
			role = enums.CLUSTER_MEMBER_ROLE_MATCHING
		}
		if err := add(id[:], memberIP, 18000+i, int32(role), start, beat, expiry); err != nil {
			return nil, err
		}
		want[i] = &clusters.ClusterMember{HostId: id.String(), RpcAddress: memberIP, RpcPort: int32(18000 + i), Role: role, SessionStartTime: timestamppb.New(start), LastHeartbitTime: timestamppb.New(beat), RecordExpiryTime: timestamppb.New(expiry)}
	}
	return want, nil
}

func frontendMemberPages(ctx context.Context, ns string, restart func() error) error {
	want, err := seedFrontendMembers(ctx)
	if err != nil {
		return err
	}
	var clients [2]admin.AdminServiceClient
	connect := func() error {
		for i, addr := range []string{cluster.FrontendAddress, signalRustAddress} {
			conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
			if err != nil {
				return err
			}
			context.AfterFunc(ctx, func() { conn.Close() })
			clients[i] = admin.NewAdminServiceClient(conn)
		}
		return nil
	}
	page := func(side int, req *admin.ListClusterMembersRequest, ids ...int) ([]byte, error) {
		res, err := clients[side].ListClusterMembers(ctx, req)
		if err != nil || len(res.GetActiveMembers()) != len(ids) {
			return nil, fmt.Errorf("side %d request %v expected %v got %v: %v", side, req, ids, res, err)
		}
		var token []byte
		for j, id := range ids {
			if !proto.Equal(res.ActiveMembers[j], want[id]) {
				return nil, fmt.Errorf("side %d member %v want %v", side, res.ActiveMembers[j], want[id])
			}
			if j+1 == int(req.PageSize) {
				u := uuid.MustParse(want[id].HostId)
				token = u[:]
			}
		}
		if !bytes.Equal(res.NextPageToken, token) {
			return nil, fmt.Errorf("side %d cursor %x want %x", side, res.NextPageToken, token)
		}
		return res.NextPageToken, nil
	}
	var saved [2][]byte
	for pass := range 2 {
		if pass == 1 {
			if err := restart(); err != nil {
				return err
			}
		}
		if err := connect(); err != nil {
			return err
		}
		for side := range clients {
			if pass == 1 {
				if _, err := page(side, &admin.ListClusterMembersRequest{RpcAddress: memberIP, NextPageToken: saved[1-side]}, 4, 5, 6); err != nil {
					return err
				}
			}
			req := &admin.ListClusterMembersRequest{RpcAddress: memberIP, PageSize: 2}
			first, err := page(side, req, 1, 2)
			if err != nil {
				return err
			}
			if pass == 0 {
				saved[side] = first
			}
			req.NextPageToken = first
			second, err := page(1-side, req, 4, 5)
			if err != nil {
				return err
			}
			req.NextPageToken = second
			if _, err := page(side, req, 6); err != nil {
				return err
			}
			req.HostId = want[1].HostId
			if _, err := page(side, req, 1); err != nil {
				return err
			}
			req.HostId = want[3].HostId
			if _, err := page(side, req); err != nil {
				return err
			}
			req = &admin.ListClusterMembersRequest{RpcAddress: memberIP, Role: enums.CLUSTER_MEMBER_ROLE_WORKER, LastHeartbeatWithin: durationpb.New(3 * time.Hour)}
			if _, err := page(side, req, 1, 5, 6); err != nil {
				return err
			}
			req.SessionStartedAfterTime = want[5].SessionStartTime
			if _, err := page(side, req, 5, 6); err != nil {
				return err
			}
			if err := frontendHostReads(ctx, ns, clients[side]); err != nil {
				return err
			}
		}
		fmt.Printf("Synthetic membership pass=%d verified both cursor directions and host reads\n", pass)
	}
	return nil
}

func frontendHostReads(ctx context.Context, ns string, api admin.AdminServiceClient) error {
	info, err := api.DescribeCluster(ctx, &admin.DescribeClusterRequest{})
	if err != nil {
		return err
	}
	address := ""
	for _, ring := range info.GetMembershipInfo().GetRings() {
		if ring.Role == "history" && len(ring.Members) == 1 {
			address = ring.Members[0].Identity
		}
	}
	if address != "127.0.0.1:7234" {
		return fmt.Errorf("unexpected fixture History address %q", address)
	}
	for _, req := range []*admin.DescribeHistoryHostRequest{{ShardId: 1}, {HostAddress: address}, {Namespace: ns, WorkflowExecution: &common.WorkflowExecution{WorkflowId: "member-read"}}} {
		host, err := api.DescribeHistoryHost(ctx, req)
		if err != nil || host.GetAddress() != address || host.GetShardsNumber() != int32(len(host.GetShardIds())) || !slices.Contains(host.GetShardIds(), int32(1)) {
			return fmt.Errorf("describe host %v got %v: %v", req, host, err)
		}
	}
	_, err = api.DescribeHistoryHost(ctx, &admin.DescribeHistoryHostRequest{ShardId: 1, HostAddress: address})
	if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "must provide one and only one: shard id or namespace & workflow id or host address" {
		return fmt.Errorf("conflicting host selectors: %v", err)
	}
	_, err = api.ResendReplicationTasks(ctx, &admin.ResendReplicationTasksRequest{WorkflowId: "member-read", RemoteCluster: "offline"})
	if status.Code(err) != codes.Unimplemented || status.Convert(err).Message() != "ResendReplicationTasks is not implemented in AdminHandler" {
		return fmt.Errorf("unexpected resend status: %v", err)
	}
	return nil
}
