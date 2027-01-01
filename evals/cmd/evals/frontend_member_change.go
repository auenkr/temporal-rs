package main

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	admin "go.temporal.io/server/api/adminservice/v1"
	clusters "go.temporal.io/server/api/cluster/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Only touch rows created by seedFrontendMembers in this job. All fixture
// heartbeats remain older than the discovery cutoff, even after refresh.
func memberFixtureDB() (*sql.DB, error) {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" || os.Getenv("DBNAME") != "temporal_business_ids" || os.Getenv("VISIBILITY_DBNAME") != "temporal_visibility_business_ids" {
		return nil, fmt.Errorf("membership changes require disposable Actions stores")
	}
	if os.Getenv("MIGRATION_MYSQL") == "true" {
		if os.Getenv("SQL_PORT") != "33306" || os.Getenv("SQL_USER") != "root" {
			return nil, fmt.Errorf("unexpected MySQL fixture")
		}
		return sql.Open("mysql", "root:"+os.Getenv("SQL_PASSWORD")+"@tcp(127.0.0.1:33306)/temporal_business_ids")
	}
	if os.Getenv("SQL_PORT") != "5432" || os.Getenv("SQL_USER") != "temporal" {
		return nil, fmt.Errorf("unexpected PostgreSQL fixture")
	}
	cfg, err := pgx.ParseConfig("host=127.0.0.1 port=5432 dbname=temporal_business_ids sslmode=disable")
	if err != nil {
		return nil, err
	}
	cfg.User, cfg.Password = os.Getenv("SQL_USER"), os.Getenv("SQL_PASSWORD")
	return stdlib.OpenDB(*cfg), nil
}

func memberSQL(query string) string {
	if os.Getenv("MIGRATION_MYSQL") != "true" {
		for i := 1; strings.Contains(query, "?"); i++ {
			query = strings.Replace(query, "?", fmt.Sprintf("$%d", i), 1)
		}
	}
	return query
}

func changingMemberPages(ctx context.Context, ns string, clients [2]admin.AdminServiceClient, m map[int]*clusters.ClusterMember, restart func(func(int) error) error) error {
	db, err := memberFixtureDB()
	if err != nil {
		return err
	}
	defer db.Close()
	var lb *memberBalancer
	readers := clients
	if os.Getenv("EVALS_MEMBER_LB") == "true" {
		b, cleanup, err := newMemberBalancer(ns)
		if err != nil {
			return err
		}
		defer cleanup()
		lb = b
		for i := range readers {
			readers[i] = admin.NewAdminServiceClient(lb.conn)
		}
	}
	var tokens [2][]byte
	for i, api := range readers {
		page, err := api.ListClusterMembers(ctx, &admin.ListClusterMembersRequest{RpcAddress: memberIP, PageSize: 2})
		cursor := uuid.MustParse(m[2].HostId)
		if err != nil || !proto.Equal(page, &admin.ListClusterMembersResponse{ActiveMembers: []*clusters.ClusterMember{m[1], m[2]}, NextPageToken: cursor[:]}) {
			return fmt.Errorf("initial side %d page %v: %v", i, page, err)
		}
		tokens[i] = page.NextPageToken
	}
	if lb != nil && lb.counts() != [2]int64{1, 1} {
		return fmt.Errorf("first pages failed to reach both backends: %v", lb.counts())
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	write := func(query string, args ...any) error {
		result, err := tx.ExecContext(ctx, memberSQL(query), args...)
		if err != nil {
			return err
		}
		if n, err := result.RowsAffected(); err != nil || n != 1 {
			return fmt.Errorf("changed %d rows: %v", n, err)
		}
		return nil
	}
	now := time.Now().UTC().Truncate(time.Second)
	refreshed := proto.Clone(m[4]).(*clusters.ClusterMember)
	refreshed.LastHeartbitTime = timestamppb.New(now.Add(-5 * time.Minute))
	refreshed.RecordExpiryTime = timestamppb.New(now.Add(2 * time.Hour))
	const byID = " WHERE membership_partition=0 AND rpc_address=? AND host_id=?"
	key := func(i int) []byte {
		id := uuid.MustParse(m[i].HostId)
		return id[:]
	}
	if err := write("UPDATE cluster_membership SET last_heartbeat=?,record_expiry=?"+byID, refreshed.LastHeartbitTime.AsTime(), refreshed.RecordExpiryTime.AsTime(), memberIP, key(4)); err != nil {
		return err
	}
	if err := write("UPDATE cluster_membership SET record_expiry=?"+byID, now.Add(-time.Minute), memberIP, key(5)); err != nil {
		return err
	}
	if err := write("DELETE FROM cluster_membership"+byID, memberIP, key(6)); err != nil {
		return err
	}
	// Insert one host before the saved key (80) and one after it.
	for i, prefix := range []byte{60, 100} {
		id := uuid.UUID{0: prefix, 6: 0x40, 8: 0x80}
		row := proto.Clone(m[1]).(*clusters.ClusterMember)
		row.HostId, row.RpcPort = id.String(), int32(18100+i)
		if err := write("INSERT INTO cluster_membership (membership_partition,host_id,rpc_address,rpc_port,role,session_start,last_heartbeat,record_expiry) VALUES (0,?,?,?,?,?,?,?)", id[:], memberIP, row.RpcPort, int32(row.Role), row.SessionStartTime.AsTime(), row.LastHeartbitTime.AsTime(), row.RecordExpiryTime.AsTime()); err != nil {
			return err
		}
		m[7+i] = row
	}
	old := &admin.ListClusterMembersResponse{ActiveMembers: []*clusters.ClusterMember{m[4], m[5], m[6]}}
	updated := &admin.ListClusterMembersResponse{ActiveMembers: []*clusters.ClusterMember{m[8], refreshed}}
	tail := func(call context.Context, side int, allowed ...*admin.ListClusterMembersResponse) error {
		res, err := readers[side].ListClusterMembers(call, &admin.ListClusterMembersRequest{RpcAddress: memberIP, NextPageToken: tokens[1-side], PageSize: 4})
		for _, want := range allowed {
			if err == nil && proto.Equal(res, want) {
				fmt.Printf("Membership continuation side=%d committed=%t\n", side, want == updated)
				return nil
			}
		}
		return fmt.Errorf("side %d inconsistent tail %v: %v", side, res, err)
	}
	for side := range clients {
		if err := tail(ctx, side, old); err != nil {
			return err
		}
	}
	if lb != nil && lb.counts() != [2]int64{2, 2} {
		return fmt.Errorf("cross-listener cursor routing failed: %v", lb.counts())
	}
	// Each RPC sees a complete statement view. There is no cross-page snapshot.
	start := make(chan struct{})
	done := make(chan error, 2)
	for side := range clients {
		go func() {
			<-start
			done <- tail(ctx, side, old, updated)
		}()
	}
	close(start)
	commitErr := tx.Commit()
	for range clients {
		if err := <-done; err != nil {
			return err
		}
	}
	if commitErr != nil {
		return commitErr
	}
	check := func(call context.Context, side int) error {
		if err := tail(call, side, updated); err != nil {
			return err
		}
		for _, recent := range []bool{false, true} {
			req := &admin.ListClusterMembersRequest{RpcAddress: memberIP}
			want := []*clusters.ClusterMember{m[1], m[7], m[2], m[8], refreshed}
			if recent {
				req.LastHeartbeatWithin = durationpb.New(15 * time.Minute)
				want = []*clusters.ClusterMember{refreshed}
			}
			page, err := readers[side].ListClusterMembers(call, req)
			if err != nil || !proto.Equal(page, &admin.ListClusterMembersResponse{ActiveMembers: want}) {
				return fmt.Errorf("side %d recent=%t got %v: %v", side, recent, page, err)
			}
		}
		return frontendHostReads(call, ns, clients[side])
	}
	for side := range clients {
		if err := check(ctx, side); err != nil {
			return err
		}
	}
	if lb != nil {
		if err := lb.replay(ctx, -1); err != nil {
			return err
		}
	}
	if err := restart(func(side int) error {
		address := []string{cluster.FrontendAddress, signalRustAddress}[side]
		if err := awaitRestoreFor(ctx, 45*time.Second, "Sole Frontend verified "+address, func(call context.Context) error {
			info, err := clients[side].DescribeCluster(call, &admin.DescribeClusterRequest{})
			if err != nil {
				return err
			}
			for _, ring := range info.GetMembershipInfo().GetRings() {
				if ring.Role == "frontend" && ring.MemberCount == 1 && len(ring.Members) == 1 && ring.Members[0].Identity == address {
					return nil
				}
			}
			return fmt.Errorf("waiting for sole frontend %s: %v", address, info.GetMembershipInfo())
		}); err != nil {
			return err
		}
		if err := check(ctx, side); err != nil {
			return err
		}
		if lb != nil {
			return lb.replay(ctx, side)
		}
		return nil
	}); err != nil {
		return err
	}
	for side := range clients {
		if err := check(ctx, side); err != nil {
			return err
		}
	}
	if lb != nil {
		if err := lb.replay(ctx, -1); err != nil {
			return err
		}
		if err := lb.finish(ctx); err != nil {
			return err
		}
		if os.Getenv("EVALS_MEMBER_LOSS") == "true" {
			if err := lb.verifyInterruptions(ctx, ns); err != nil {
				return err
			}
			if os.Getenv("EVALS_SDK_LOSS") == "true" {
				if err := lb.verifySDKLoss(ctx, ns); err != nil {
					return err
				}
			}
		}
	}
	fmt.Println("Membership mutation and sequential failover verified")
	return nil
}
