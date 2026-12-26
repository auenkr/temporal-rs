package main

import (
	"context"
	"fmt"
	"os"

	admin "go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Keep the peer fixed. A local namespace read could have different replica metadata.
func compareRemoteNamespace(ctx context.Context, local, peer *restoreCluster, name string) error {
	remote := admin.NewAdminServiceClient(peer.conn)
	want, err := remote.GetNamespace(ctx, &admin.GetNamespaceRequest{Attributes: &admin.GetNamespaceRequest_Namespace{Namespace: name}})
	if err != nil {
		return err
	}
	byName := func(cluster, ns string) *admin.GetRemoteClusterNamespaceRequest {
		return &admin.GetRemoteClusterNamespaceRequest{ClusterName: cluster, Selector: &admin.GetRemoteClusterNamespaceRequest_RemoteNamespaceName{RemoteNamespaceName: ns}}
	}
	byID := func(id string) *admin.GetRemoteClusterNamespaceRequest {
		return &admin.GetRemoteClusterNamespaceRequest{ClusterName: peer.name, Selector: &admin.GetRemoteClusterNamespaceRequest_RemoteNamespaceId{RemoteNamespaceId: id}}
	}
	cases := []struct {
		req  *admin.GetRemoteClusterNamespaceRequest
		code codes.Code
	}{
		{byName(peer.name, name), codes.OK}, {byID(want.GetInfo().GetId()), codes.OK},
		{byName("", name), codes.InvalidArgument}, {&admin.GetRemoteClusterNamespaceRequest{ClusterName: peer.name}, codes.InvalidArgument},
		{byName(peer.name, ""), codes.InvalidArgument}, {byID(""), codes.InvalidArgument},
		{byName(local.name, name), codes.InvalidArgument}, {byName("unknown", name), codes.FailedPrecondition},
		{byName(peer.name, name+"-absent"), codes.NotFound},
	}
	baseline := make([]string, len(cases))
	var previous *adminEffects
	for i, impl := range []string{"go", "rust", "go-return"} {
		if i > 0 {
			binary := os.Getenv("RUST_SERVER")
			if i == 2 {
				binary = os.Getenv("GO_SERVER")
			}
			if err := local.swap(ctx, binary, impl); err != nil {
				return err
			}
		}
		if err := adminWindow("admin_remote", impl, local.frontend.Process.Pid, local.config, true); err != nil {
			return err
		}
		client := admin.NewAdminServiceClient(local.conn)
		for j, tc := range cases {
			got, err := client.GetRemoteClusterNamespace(ctx, tc.req)
			if status.Code(err) != tc.code {
				return fmt.Errorf("%s remote case %d expected %s got %v", impl, j, tc.code, err)
			}
			if err == nil {
				if got.ClusterName != peer.name || !proto.Equal(got.Namespace, want) {
					return fmt.Errorf("%s remote case %d got %v want %v", impl, j, got, want)
				}
			} else if i == 0 {
				baseline[j] = status.Convert(err).Message()
			} else if status.Convert(err).Message() != baseline[j] {
				return fmt.Errorf("%s remote case %d got %v want %s", impl, j, err, baseline[j])
			}
			fmt.Printf("%s remote namespace case %d verified %s\n", impl, j, tc.code)
		}
		if err := adminParity(ctx, local, peer, want, impl); err != nil {
			return fmt.Errorf("%s Admin parity: %w", impl, err)
		}
		if err := adminGuards(ctx, client); err != nil {
			return fmt.Errorf("%s: %w", impl, err)
		}
		if err := adminDLQPositives(ctx, local, want, impl); err != nil {
			return fmt.Errorf("%s Admin DLQ: %w", impl, err)
		}
		for round := 1; round <= 2; round++ {
			if err := adminStreamRound(ctx, local, peer, name, want.Info.Id, round); err != nil {
				return fmt.Errorf("%s stream round %d: %w", impl, round, err)
			}
		}
		if err := adminExecutionPositives(ctx, local, peer, name, want.Info.Id, i); err != nil {
			return fmt.Errorf("%s Admin execution: %w", impl, err)
		}
		var current adminEffects
		if err := adminLifecyclePositives(ctx, local, client, impl, &current); err != nil {
			return fmt.Errorf("%s Admin lifecycle: %w", impl, err)
		}
		if previous == nil {
			previous = &current
		}
		if err := previous.verify(ctx, local.workflow, client); err != nil {
			return fmt.Errorf("%s reading %s: %w", impl, previous.name, err)
		}
		fmt.Printf("%s verified persisted schedule, batch and refreshed clock for %s\n", impl, previous.name)
		previous = &current
		if err := adminWindow("admin_remote", impl, local.frontend.Process.Pid, local.config, false); err != nil {
			return err
		}
	}
	return withAdminDLQ(ctx, local, want, adminDLQHandoffs)
}
