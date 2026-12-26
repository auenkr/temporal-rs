package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	op "go.temporal.io/api/operatorservice/v1"
	rep "go.temporal.io/api/replication/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	admin "go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func bootstrapUpsert(ctx context.Context, local, remote *restoreCluster, operator, enabled, replicate bool) error {
	if operator {
		_, err := local.operator.AddOrUpdateRemoteCluster(ctx, &op.AddOrUpdateRemoteClusterRequest{FrontendAddress: remote.address, FrontendHttpAddress: "ignored.invalid:9999", EnableRemoteClusterConnection: enabled, EnableReplication: replicate})
		return err
	}
	_, err := admin.NewAdminServiceClient(local.conn).AddOrUpdateRemoteCluster(ctx, &admin.AddOrUpdateRemoteClusterRequest{FrontendAddress: remote.address, EnableRemoteClusterConnection: enabled, EnableReplication: replicate})
	return err
}

func bootstrapRemove(ctx context.Context, local *restoreCluster, name string, operator bool) error {
	if operator {
		_, err := local.operator.RemoveRemoteCluster(ctx, &op.RemoveRemoteClusterRequest{ClusterName: name})
		return err
	}
	_, err := admin.NewAdminServiceClient(local.conn).RemoveRemoteCluster(ctx, &admin.RemoveRemoteClusterRequest{ClusterName: name})
	return err
}

func bootstrapRows(ctx context.Context, local, remote *restoreCluster, id *admin.DescribeClusterResponse, present, enabled, replicate bool) error {
	rows, err := local.operator.ListClusters(ctx, &op.ListClustersRequest{})
	if err != nil {
		return err
	}
	want := &op.ClusterMetadata{ClusterName: remote.name, ClusterId: id.ClusterId, Address: remote.address, HttpAddress: id.HttpAddress, InitialFailoverVersion: id.InitialFailoverVersion, HistoryShardCount: id.HistoryShardCount, IsConnectionEnabled: enabled, IsReplicationEnabled: replicate}
	found := false
	for _, row := range rows.Clusters {
		if row.ClusterName == remote.name {
			if !proto.Equal(row, want) {
				return fmt.Errorf("%s remote row %v want %v", local.name, row, want)
			}
			found = true
		}
	}
	if present != found || (present && len(rows.Clusters) != 2) || (!present && len(rows.Clusters) != 1) {
		return fmt.Errorf("%s rows %v", local.name, rows)
	}
	if !present {
		return nil
	}
	stored, err := admin.NewAdminServiceClient(local.conn).ListClusters(ctx, &admin.ListClustersRequest{})
	if err != nil {
		return err
	}
	for _, row := range stored.Clusters {
		if row.ClusterName == remote.name && row.ClusterId == id.ClusterId && row.ClusterAddress == remote.address && row.HttpAddress == id.HttpAddress && row.IsConnectionEnabled == enabled && row.IsReplicationEnabled == replicate && row.FailoverVersionIncrement == id.FailoverVersionIncrement && row.IsGlobalNamespaceEnabled && row.InitialFailoverVersion == id.InitialFailoverVersion && row.HistoryShardCount == id.HistoryShardCount {
			return nil
		}
	}
	return fmt.Errorf("%s admin rows %v", local.name, stored)
}

func frontendBootstrap(ctx context.Context, active, standby *restoreCluster) error {
	pair := []*restoreCluster{active, standby}
	var ids [2]*admin.DescribeClusterResponse
	for i, c := range pair {
		id, err := admin.NewAdminServiceClient(c.conn).DescribeCluster(ctx, &admin.DescribeClusterRequest{})
		if err != nil {
			return err
		}
		info, err := c.workflow.GetClusterInfo(ctx, &wf.GetClusterInfoRequest{})
		if err != nil || id.ClusterName != c.name || uuid.Validate(id.ClusterId) != nil || info.GetClusterId() != id.ClusterId || id.InitialFailoverVersion != int64(i+1) || !id.IsGlobalNamespaceEnabled || id.HistoryShardCount <= 0 {
			return fmt.Errorf("invalid identity %v %v: %v", id, info, err)
		}
		ids[i] = id
		fmt.Printf("%s cluster id=%s initial=%d shards=%d\n", c.name, id.ClusterId, id.InitialFailoverVersion, id.HistoryShardCount)
	}
	if ids[0].ClusterId == ids[1].ClusterId || ids[0].FailoverVersionIncrement != ids[1].FailoverVersionIncrement {
		return fmt.Errorf("cluster identity conflict")
	}
	for i, local := range pair {
		remote, id := pair[1-i], ids[1-i]
		if err := bootstrapRows(ctx, local, remote, id, false, false, false); err != nil {
			return err
		}
		for _, operator := range []bool{false, true} {
			if err := bootstrapUpsert(ctx, local, local, operator, true, true); status.Code(err) != codes.InvalidArgument {
				return fmt.Errorf("self upsert operator=%t: %v", operator, err)
			}
		}
		if err := bootstrapRemove(ctx, local, "absent", true); status.Code(err) != codes.NotFound {
			return fmt.Errorf("operator missing: %v", err)
		}
		if err := bootstrapRemove(ctx, local, "absent", false); err != nil {
			return fmt.Errorf("admin missing: %w", err)
		}
		for _, operator := range []bool{false, true} {
			if err := bootstrapUpsert(ctx, local, remote, operator, false, true); err != nil {
				return fmt.Errorf("create operator=%t: %w", operator, err)
			}
			if err := bootstrapRows(ctx, local, remote, id, true, false, true); err != nil {
				return err
			}
			if err := bootstrapUpsert(ctx, local, remote, !operator, true, false); err != nil {
				return err
			}
			if err := bootstrapRows(ctx, local, remote, id, true, true, false); err != nil {
				return err
			}
			if err := awaitRestore(ctx, fmt.Sprintf("%s removed unused remote operator=%t", local.name, operator), func(ctx context.Context) error { return bootstrapRemove(ctx, local, remote.name, operator) }); err != nil {
				return err
			}
			if err := bootstrapRows(ctx, local, remote, id, false, false, false); err != nil {
				return err
			}
		}
		if err := bootstrapUpsert(ctx, local, remote, i == 0, true, true); err != nil {
			return err
		}
		if err := bootstrapRows(ctx, local, remote, id, true, true, true); err != nil {
			return err
		}
	}
	if dir := os.Getenv("BOOTSTRAP_CERT_DIR"); dir != "" {
		if err := bootstrapTrust(ctx, active, standby, ids[1], dir); err != nil {
			return err
		}
	}
	if err := bootstrapConflicts(ctx, active, standby, ids[1]); err != nil {
		return err
	}
	name := "bootstrap-" + uuid.NewString()
	if err := awaitRestore(ctx, "registered replicated namespace", func(ctx context.Context) error {
		_, err := active.workflow.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{Namespace: name, IsGlobalNamespace: true, ActiveClusterName: active.name, Clusters: []*rep.ClusterReplicationConfig{{ClusterName: active.name}, {ClusterName: standby.name}}, WorkflowExecutionRetentionPeriod: durationpb.New(72 * time.Hour)})
		return err
	}); err != nil {
		return err
	}
	var namespaceID string
	for _, c := range pair {
		if err := c.waitState(ctx, name, enums.NAMESPACE_STATE_REGISTERED, ""); err != nil {
			return err
		}
		ns, err := c.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
		if err != nil {
			return err
		}
		policy := ns.GetReplicationConfig()
		if namespaceID == "" {
			namespaceID = ns.GetNamespaceInfo().GetId()
		}
		members := map[string]bool{}
		for _, member := range policy.GetClusters() {
			members[member.GetClusterName()] = true
		}
		if uuid.Validate(namespaceID) != nil || namespaceID != ns.GetNamespaceInfo().GetId() || policy.GetActiveClusterName() != active.name || len(policy.GetClusters()) != 2 || !members[active.name] || !members[standby.name] {
			return fmt.Errorf("%s namespace identity or replication policy mismatch: %v", c.name, ns)
		}
		fmt.Printf("%s namespace id=%s active=%s members=active,standby\n", c.name, namespaceID, policy.GetActiveClusterName())
	}
	for i, c := range pair {
		for _, operator := range []bool{false, true} {
			if err := bootstrapRemove(ctx, c, pair[1-i].name, operator); status.Code(err) != codes.FailedPrecondition {
				return fmt.Errorf("%s referenced removal operator=%t: %v", c.name, operator, err)
			}
		}
		if err := bootstrapRows(ctx, c, pair[1-i], ids[1-i], true, true, true); err != nil {
			return err
		}
		fmt.Println(c.name, "Admin and Operator retained referenced remote with original identity and policy")
	}
	return nil
}

// Only the rejection controls use a synthetic descriptor. Successful bootstrap
// always discovers the other running Frontend directly.
type bootstrapDescriptor struct {
	admin.UnimplementedAdminServiceServer
	response atomic.Pointer[admin.DescribeClusterResponse]
}

func (d *bootstrapDescriptor) DescribeCluster(context.Context, *admin.DescribeClusterRequest) (*admin.DescribeClusterResponse, error) {
	return d.response.Load(), nil
}

func bootstrapConflicts(ctx context.Context, local, remote *restoreCluster, id *admin.DescribeClusterResponse) error {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	server := grpc.NewServer()
	defer server.Stop()
	d := &bootstrapDescriptor{}
	admin.RegisterAdminServiceServer(server, d)
	go server.Serve(listener)
	probe := &restoreCluster{address: listener.Addr().String()}
	for _, test := range []struct {
		name   string
		change func(*admin.DescribeClusterResponse)
	}{
		{"immutable ID", func(r *admin.DescribeClusterResponse) { r.ClusterId = uuid.NewString() }},
		{"increment", func(r *admin.DescribeClusterResponse) { r.FailoverVersionIncrement++ }},
		{"zero shards", func(r *admin.DescribeClusterResponse) { r.HistoryShardCount = 0 }},
		{"nonmultiple", func(r *admin.DescribeClusterResponse) { r.HistoryShardCount = 3 }},
		{"global disabled", func(r *admin.DescribeClusterResponse) { r.IsGlobalNamespaceEnabled = false }},
		{"local version", func(r *admin.DescribeClusterResponse) { r.InitialFailoverVersion = 1 }},
		{"upper bound", func(r *admin.DescribeClusterResponse) { r.InitialFailoverVersion = r.FailoverVersionIncrement }},
		{"empty name", func(r *admin.DescribeClusterResponse) { r.ClusterName = "" }},
	} {
		candidate := proto.Clone(id).(*admin.DescribeClusterResponse)
		test.change(candidate)
		d.response.Store(candidate)
		for _, operator := range []bool{false, true} {
			if err := bootstrapUpsert(ctx, local, probe, operator, false, false); status.Code(err) != codes.InvalidArgument {
				return fmt.Errorf("%s operator=%t: %v", test.name, operator, err)
			}
			if err := bootstrapRows(ctx, local, remote, id, true, true, true); err != nil {
				return err
			}
		}
		fmt.Println("both APIs rejected and preserved original row:", test.name)
	}
	return nil
}
