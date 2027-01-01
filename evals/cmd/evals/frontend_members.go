package main

import (
	"context"
	"fmt"
	"math"

	operator "go.temporal.io/api/operatorservice/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	admin "go.temporal.io/server/api/adminservice/v1"
	enums "go.temporal.io/server/api/enums/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Both public listeners share the same disposable cluster and membership table.
func pairedFrontendMembers(ctx context.Context, goConn *grpc.ClientConn) error {
	rustConn, err := grpc.NewClient("passthrough:///"+signalRustAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer rustConn.Close()
	var system *wf.GetSystemInfoResponse
	var clusters *operator.ListClustersResponse
	var members *admin.ListClusterMembersResponse
	for _, conn := range []*grpc.ClientConn{goConn, rustConn} {
		info, err := wf.NewWorkflowServiceClient(conn).GetSystemInfo(ctx, &wf.GetSystemInfoRequest{})
		if err != nil || info.GetCapabilities() == nil || system != nil && !proto.Equal(system, info) {
			return fmt.Errorf("GetSystemInfo %v vs %v: %v", system, info, err)
		}
		system = info
		list, err := operator.NewOperatorServiceClient(conn).ListClusters(ctx, &operator.ListClustersRequest{PageSize: 1})
		if err != nil || len(list.GetClusters()) != 1 || clusters != nil && !proto.Equal(clusters, list) {
			return fmt.Errorf("ListClusters %v vs %v: %v", clusters, list, err)
		}
		clusters = list
		client := admin.NewAdminServiceClient(conn)
		for _, seconds := range []int64{0, -1, 315576000000, math.MaxInt64} {
			req := &admin.ListClusterMembersRequest{Role: enums.CLUSTER_MEMBER_ROLE_HISTORY, LastHeartbeatWithin: &durationpb.Duration{Seconds: seconds}, PageSize: 1}
			page, err := client.ListClusterMembers(ctx, req)
			if err != nil || len(page.GetActiveMembers()) != 1 || len(page.GetNextPageToken()) != 16 {
				return fmt.Errorf("heartbeat %d page %v: %v", seconds, page, err)
			}
			member := page.ActiveMembers[0]
			member.LastHeartbitTime, member.RecordExpiryTime = nil, nil
			if members != nil && !proto.Equal(members, page) {
				return fmt.Errorf("heartbeat %d changed member %v vs %v", seconds, members, page)
			}
			members = page
		}
		peer := rustConn
		if conn == rustConn {
			peer = goConn
		}
		reader := admin.NewAdminServiceClient(peer)
		for _, role := range []enums.ClusterMemberRole{enums.CLUSTER_MEMBER_ROLE_HISTORY, 77} {
			for _, length := range []int{1, 15, 16, 17} {
				token := append(append([]byte(nil), members.NextPageToken...), 0)[:length]
				page, err := reader.ListClusterMembers(ctx, &admin.ListClusterMembersRequest{Role: role, NextPageToken: token})
				if length == 16 {
					if err != nil || len(page.GetActiveMembers()) != 0 || len(page.GetNextPageToken()) != 0 {
						return fmt.Errorf("role %d tail %v: %v", role, page, err)
					}
				} else if status.Code(err) != codes.Internal || status.Convert(err).Message() != "page token is corrupted." {
					return fmt.Errorf("role %d cursor length %d: %v", role, length, err)
				}
			}
		}
	}
	fmt.Println("Paired public Frontend membership verified")
	return nil
}
