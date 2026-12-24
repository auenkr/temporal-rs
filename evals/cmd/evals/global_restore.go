package main

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/dgryski/go-farm"
	"github.com/google/uuid"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	historypb "go.temporal.io/api/history/v1"
	persistencepb "go.temporal.io/server/api/persistence/v1"
	enumspb "go.temporal.io/api/enums/v1"
	errorpb "go.temporal.io/api/errordetails/v1"
	namespacepb "go.temporal.io/api/namespace/v1"
	op "go.temporal.io/api/operatorservice/v1"
	replicationpb "go.temporal.io/api/replication/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	"go.temporal.io/server/api/historyservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

// Each cluster owns a distinct database pair and membership ring. Keep the Go
// workers running across swaps so replicated state comes from the real queue.
type restoreCluster struct {
	name, address, config string
	httpPort              int
	env                   []string
	frontend              *exec.Cmd
	peers                 []*exec.Cmd
	conn                  *grpc.ClientConn
	workflow              wf.WorkflowServiceClient
	operator              op.OperatorServiceClient
}

func (c *restoreCluster) launch(ctx context.Context, binary, label string, services ...string) (*exec.Cmd, error) {
	log, err := os.Create(filepath.Join(os.Getenv("RESULTS"), "namespace-logs", c.name+"-"+label+".log"))
	if err != nil {
		return nil, err
	}
	defer log.Close()
	args := []string{"--config-file", c.config, "--allow-no-auth", "start"}
	for _, service := range services {
		args = append(args, "--service", service)
	}
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Env, cmd.Stdout, cmd.Stderr = c.env, log, log
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	return cmd, nil
}

func stopRestoreServer(cmd *exec.Cmd) error {
	if cmd == nil {
		return nil
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		return err
	}
	timer := time.AfterFunc(45*time.Second, func() { _ = cmd.Process.Kill() })
	defer timer.Stop()
	return cmd.Wait()
}

func (c *restoreCluster) close() error {
	if c.conn != nil {
		c.conn.Close()
	}
	errs := []error{stopRestoreServer(c.frontend)}
	for i := len(c.peers) - 1; i >= 0; i-- {
		errs = append(errs, stopRestoreServer(c.peers[i]))
	}
	return errors.Join(errs...)
}

func awaitRestore(ctx context.Context, label string, check func(context.Context) error) error {
	wait, cancel := context.WithTimeout(ctx, 90*time.Second)
	defer cancel()
	for {
		attempt, done := context.WithTimeout(wait, 5*time.Second)
		err := check(attempt)
		done()
		if err == nil {
			fmt.Println(label)
			return nil
		}
		select {
		case <-wait.Done():
			return fmt.Errorf("%s: %w", label, err)
		case <-time.After(time.Second):
		}
	}
}

func (c *restoreCluster) start(ctx context.Context, offset int) error {
	template, err := os.ReadFile("../rust/crates/temporal-config/src/config_template_embedded.yaml")
	if err != nil {
		return err
	}
	config := strings.Replace(string(template), "enableGlobalNamespace: false", "enableGlobalNamespace: true", 1)
	config = strings.Replace(config, `policy: "noop"`, `policy: "selected-apis-forwarding"`, 1)
	if offset != 0 {
		config = strings.NewReplacer(`currentClusterName: "active"`, `currentClusterName: "standby"`, "        active:", "        standby:", "initialFailoverVersion: 1", "initialFailoverVersion: 2").Replace(config)
		// Go validates master membership before the first remote-cluster upsert.
		config = strings.Replace(config, "    clusterInformation:", `    clusterInformation:
        active:
            enabled: true
            initialFailoverVersion: 1
            rpcAddress: "127.0.0.1:7233"`, 1)
	}
	c.config = filepath.Join(os.Getenv("RESULTS"), c.name+".yaml")
	if err := os.WriteFile(c.config, []byte(config), 0600); err != nil {
		return err
	}
	c.env, err = serverEnvironment()
	if err != nil {
		return err
	}
	c.env = append(c.env, "DBNAME=global_"+c.name, "VISIBILITY_DBNAME=visibility_"+c.name, "GOMAXPROCS=2",
		"SQL_MAX_CONNS=6", "SQL_MAX_IDLE_CONNS=2", "SQL_VIS_MAX_CONNS=3", "SQL_VIS_MAX_IDLE_CONNS=1")
	for name, port := range map[string]int{"FRONTEND": 7233, "HISTORY": 7234, "MATCHING": 7235, "WORKER": 7239} {
		c.env = append(c.env, fmt.Sprintf("%s_GRPC_PORT=%d", name, port+offset), fmt.Sprintf("%s_MEMBERSHIP_PORT=%d", name, port+offset-300))
	}
	c.httpPort = 7243 + offset
	c.env = append(c.env, fmt.Sprintf("FRONTEND_HTTP_PORT=%d", c.httpPort))
	c.address = fmt.Sprintf("127.0.0.1:%d", 7233+offset)
	c.conn, err = grpc.NewClient(c.address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	c.workflow, c.operator = wf.NewWorkflowServiceClient(c.conn), op.NewOperatorServiceClient(c.conn)
	c.frontend, err = c.launch(ctx, os.Getenv("GO_SERVER"), "go", "frontend")
	if err != nil {
		return err
	}
	if err := c.ready(ctx); err != nil {
		return err
	}
	mode := os.Getenv("RESTORE_RUST_PEERS")
	if mode == "sender-rust" {
		mode = "history"
	}
	if mode == "sender" || mode == "receiver" || mode == "receiver-reverse" {
		rustHistory := (offset != 0) == (mode == "receiver")
		mode = "go"
		if rustHistory {
			mode = "history"
		}
	}
	if mode != "go" && mode != "history" && mode != "matching" && mode != "both" {
		return fmt.Errorf("unknown RESTORE_RUST_PEERS: %q", mode)
	}
	goServices := []string{"worker"}
	for _, service := range []string{"matching", "history"} {
		if mode != "both" && mode != service {
			goServices = append(goServices, service)
			continue
		}
		peer, err := c.launch(ctx, os.Getenv("RUST_SERVER"), service+"-rust", service)
		if err != nil {
			return err
		}
		c.peers = append(c.peers, peer)
		fmt.Printf("%s Rust %s pid=%d\n", c.name, service, peer.Process.Pid)
	}
	peers, err := c.launch(ctx, os.Getenv("GO_SERVER"), "peers", goServices...)
	if err != nil {
		return err
	}
	c.peers = append(c.peers, peers)
	return nil
}

func (c *restoreCluster) ready(ctx context.Context) error {
	return awaitRestore(ctx, c.name+" frontend ready", func(ctx context.Context) error {
		resp, err := c.workflow.GetClusterInfo(ctx, &wf.GetClusterInfoRequest{})
		if err != nil {
			return err
		}
		if resp.GetClusterName() != c.name {
			return fmt.Errorf("unexpected cluster %s", resp.GetClusterName())
		}
		return nil
	})
}

func (c *restoreCluster) swap(ctx context.Context, binary, label string) error {
	if err := stopRestoreServer(c.frontend); err != nil {
		return err
	}
	var err error
	c.frontend, err = c.launch(ctx, binary, label, "frontend")
	if err != nil {
		return err
	}
	return c.ready(ctx)
}

func (c *restoreCluster) waitState(ctx context.Context, name string, state enumspb.NamespaceState, description string) error {
	return awaitRestore(ctx, fmt.Sprintf("%s saw %s %s", c.name, state, description), func(ctx context.Context) error {
		ns, err := c.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
		if err != nil {
			return err
		}
		if !ns.IsGlobalNamespace || ns.NamespaceInfo.GetState() != state || ns.NamespaceInfo.GetDescription() != description {
			return fmt.Errorf("unexpected namespace: %v", ns)
		}
		return nil
	})
}

func globalRestore() (err error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	if err := os.MkdirAll(filepath.Join(os.Getenv("RESULTS"), "namespace-logs"), 0755); err != nil {
		return err
	}
	active, standby := &restoreCluster{name: "active"}, &restoreCluster{name: "standby"}
	defer func() { err = errors.Join(err, standby.close(), active.close()) }()
	streamEpoch := time.Now()
	if err := active.start(ctx, 0); err != nil {
		return err
	}
	if err := standby.start(ctx, 1000); err != nil {
		return err
	}
	for _, pair := range [][2]*restoreCluster{{active, standby}, {standby, active}} {
		_, err := pair[0].operator.AddOrUpdateRemoteCluster(ctx, &op.AddOrUpdateRemoteClusterRequest{
			FrontendAddress: pair[1].address, EnableRemoteClusterConnection: true, EnableReplication: true,
		})
		if err != nil {
			return fmt.Errorf("connect %s: %w", pair[0].name, err)
		}
	}
	// First prove the failover expectations with both Go frontends.
	if err := awaitRestore(ctx, "active knows standby", func(ctx context.Context) error {
		resp, err := active.operator.ListClusters(ctx, &op.ListClustersRequest{})
		if err != nil {
			return err
		}
		if len(resp.GetClusters()) != 2 {
			return fmt.Errorf("unexpected clusters: %v", resp)
		}
		return nil
	}); err != nil {
		return err
	}
	name := "restore-" + uuid.NewString()
	if err := awaitRestore(ctx, "Go registered replicated namespace", func(ctx context.Context) error {
		_, err := active.workflow.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{
			Namespace: name, IsGlobalNamespace: true, ActiveClusterName: active.name,
			Clusters:                         []*replicationpb.ClusterReplicationConfig{{ClusterName: active.name}, {ClusterName: standby.name}},
			WorkflowExecutionRetentionPeriod: durationpb.New(72 * time.Hour),
		})
		return err
	}); err != nil {
		return err
	}
	if err := standby.waitState(ctx, name, enumspb.NAMESPACE_STATE_REGISTERED, ""); err != nil {
		return err
	}
	// Require actual execution refresh and nonzero final stats, not only the record.
	if err := restoreWorkflow(ctx, active, standby, name, streamEpoch); err != nil {
		return fmt.Errorf("populate restore namespace: %w", err)
	}
	if err := awaitRestore(ctx, "workflow visible before restore", func(ctx context.Context) error {
		count, err := active.workflow.CountWorkflowExecutions(ctx, &wf.CountWorkflowExecutionsRequest{Namespace: name})
		if err != nil {
			return err
		}
		if count.Count != 1 {
			return fmt.Errorf("expected one execution, got %d", count.Count)
		}
		return nil
	}); err != nil {
		return err
	}
	if _, err := active.operator.SoftDeleteNamespace(ctx, &op.SoftDeleteNamespaceRequest{Namespace: name}); err != nil {
		return fmt.Errorf("soft delete: %w", err)
	}
	if err := standby.waitState(ctx, name, enumspb.NAMESPACE_STATE_SOFT_DELETED, ""); err != nil {
		return err
	}
	if _, err := active.operator.RestoreNamespace(ctx, &op.RestoreNamespaceRequest{Namespace: name}); err != nil {
		return fmt.Errorf("restore: %w", err)
	}
	if os.Getenv("IMMEDIATE_FAILBACK") == "true" {
		for i := 0; i < 3; i++ {
			fmt.Printf("immediate failback trial %d\n", i+1)
			if err := compareFailover(ctx, active, standby); err != nil {
				return err
			}
		}
		return nil
	}
	if err := compareFailover(ctx, active, standby); err != nil {
		return fmt.Errorf("Go failover: %w", err)
	}
	var want *op.DescribeNamespaceRestoreResponse
	var previousRun string
	expectedExecutions := int64(1)
	check := func(c *restoreCluster) error {
		return awaitRestore(ctx, c.name+" returned the completed restore job", func(ctx context.Context) error {
			progress, err := c.operator.DescribeNamespaceRestore(ctx, &op.DescribeNamespaceRestoreRequest{Namespace: name})
			if err != nil {
				return err
			}
			if progress.State != enumspb.NAMESPACE_RESTORE_STATE_COMPLETED || progress.RunId == "" || progress.RunId == previousRun || progress.HostCluster != active.name {
				return fmt.Errorf("missing host progress: %v", progress)
			}
			if progress.TotalExecutionCount != expectedExecutions || progress.ProcessedExecutionCount != expectedExecutions {
				return fmt.Errorf("expected %d refreshed executions: %v", expectedExecutions, progress)
			}
			if want == nil {
				want = progress
				fmt.Println("restore", want)
			}
			if !proto.Equal(want, progress) {
				return fmt.Errorf("want %v, got %v", want, progress)
			}
			return nil
		})
	}
	if err := check(active); err != nil {
		return err
	}
	if err := check(standby); err != nil {
		return err
	}
	baseline, err := restoreRejections(ctx, active, standby, name, want)
	if err != nil {
		return err
	}
	if err := standby.swap(ctx, os.Getenv("RUST_SERVER"), "rust"); err != nil {
		return err
	}
	if err := check(standby); err != nil {
		return err
	}
	// Idle shards may retain the first acknowledgement for the same task ID.
	streamEpoch = time.Now()
	if err := active.swap(ctx, os.Getenv("RUST_SERVER"), "rust"); err != nil {
		return err
	}
	if err := check(active); err != nil {
		return err
	}
	if err := check(standby); err != nil {
		return err
	}
	candidate, err := restoreRejections(ctx, active, standby, name, want)
	if err != nil {
		return err
	}
	if err := compareAnswers("restore rejections", 0, baseline, candidate); err != nil {
		return err
	}
	_, err = active.workflow.UpdateNamespace(ctx, &wf.UpdateNamespaceRequest{Namespace: name, UpdateInfo: &namespacepb.UpdateNamespaceInfo{Description: "via-rust"}})
	if err != nil {
		return fmt.Errorf("global update: %w", err)
	}
	if err := standby.waitState(ctx, name, enumspb.NAMESPACE_STATE_REGISTERED, "via-rust"); err != nil {
		return err
	}
	// A second restore runs through Rust on both clusters. Go still executes
	// the job and must be able to close it through the Rust Admin service.
	previousRun, want = want.RunId, nil
	if err := restoreWorkflow(ctx, active, standby, name, streamEpoch); err != nil {
		return fmt.Errorf("Rust standby start: %w", err)
	}
	expectedExecutions++
	if err := awaitRestore(ctx, "Rust standby start visible on active", func(ctx context.Context) error {
		count, err := active.workflow.CountWorkflowExecutions(ctx, &wf.CountWorkflowExecutionsRequest{Namespace: name})
		if err != nil {
			return err
		}
		if count.Count != expectedExecutions {
			return fmt.Errorf("expected %d executions, got %d", expectedExecutions, count.Count)
		}
		return nil
	}); err != nil {
		return err
	}
	if _, err := active.operator.SoftDeleteNamespace(ctx, &op.SoftDeleteNamespaceRequest{Namespace: name}); err != nil {
		return fmt.Errorf("Rust soft delete: %w", err)
	}
	if err := standby.waitState(ctx, name, enumspb.NAMESPACE_STATE_SOFT_DELETED, "via-rust"); err != nil {
		return err
	}
	if _, err := active.operator.RestoreNamespace(ctx, &op.RestoreNamespaceRequest{Namespace: name}); err != nil {
		return fmt.Errorf("Rust restore: %w", err)
	}
	if err := check(active); err != nil {
		return err
	}
	if err := check(standby); err != nil {
		return err
	}
	if err := compareFailover(ctx, active, standby); err != nil {
		return err
	}
	for _, c := range []*restoreCluster{active, standby} {
		if err := c.swap(ctx, os.Getenv("GO_SERVER"), "go-return"); err != nil {
			return err
		}
		if err := check(c); err != nil {
			return err
		}
	}
	return nil
}

// Promotion starts in the active cell at version 1. Failover to the peer
// advances to 2 and switching back uses the next increment (11).
func compareFailover(ctx context.Context, active, standby *restoreCluster) error {
	name := "promote-" + uuid.NewString()
	if _, err := active.workflow.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{
		Namespace: name, WorkflowExecutionRetentionPeriod: durationpb.New(72 * time.Hour),
	}); err != nil {
		return err
	}
	_, err := active.workflow.UpdateNamespace(ctx, &wf.UpdateNamespaceRequest{
		Namespace: name, PromoteNamespace: true, ReplicationConfig: &replicationpb.NamespaceReplicationConfig{
			Clusters: []*replicationpb.ClusterReplicationConfig{{ClusterName: active.name}, {ClusterName: standby.name}},
		},
	})
	if err != nil {
		return fmt.Errorf("promote: %w", err)
	}
	var takeover, competing *commonpb.WorkflowExecution
	var prior *historypb.History
	var namespaceID string
	var terminatedAt time.Time
	mode := os.Getenv("RESTORE_RUST_PEERS")
	sourceIndex := 0
	if mode == "receiver-reverse" {
		sourceIndex = 1
		if err := waitForReplicationAcks(ctx, active.name, time.Now(), time.Time{}); err != nil {
			return err
		}
	}
	versions := []int64{1, 2, 11}
	for i, version := range versions {
		target := []*restoreCluster{active, standby, active}[i]
		if i > 0 {
			if i == 2 && !terminatedAt.IsZero() {
				fmt.Printf("failback after %s run=%s ns=%s\n", time.Since(terminatedAt), takeover.RunId, namespaceID)
			}
			if _, err := active.workflow.UpdateNamespace(ctx, &wf.UpdateNamespaceRequest{
				Namespace: name, ReplicationConfig: &replicationpb.NamespaceReplicationConfig{ActiveClusterName: target.name},
			}); err != nil {
				return fmt.Errorf("failover to %s: %w", target.name, err)
			}
		}
		for _, c := range []*restoreCluster{active, standby} {
			if err := awaitRestore(ctx, fmt.Sprintf("%s saw failover version %d", c.name, version), func(ctx context.Context) error {
				ns, err := c.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
				if err != nil {
					return err
				}
				namespaceID = ns.NamespaceInfo.Id
				if !ns.IsGlobalNamespace || ns.FailoverVersion != version || ns.GetReplicationConfig().GetActiveClusterName() != target.name ||
					len(ns.FailoverHistory) != i+1 || ns.FailoverHistory[i].FailoverVersion != version {
					return fmt.Errorf("unexpected failover state %v", ns)
				}
				return nil
			}); err != nil {
				return err
			}
		}
		if i > 0 {
			previous := []*restoreCluster{active, standby}[i-1]
			if err := checkFailoverRouting(ctx, name, previous, target, version, &competing, &prior); err != nil {
				return fmt.Errorf("routing at version %d: %w", version, err)
			}
			if i == sourceIndex+1 && takeover != nil {
				local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
				// Pause only the Go Frontend carrying the reverse Admin stream.
				// Terminate on the local History service while that stream cannot
				// deliver the event. The original cluster remains reachable.
				conn, err := grpc.NewClient("127.0.0.1:8234", grpc.WithTransportCredentials(insecure.NewCredentials()))
				if err != nil {
					return err
				}
				defer conn.Close()
				_, err = historyservice.NewHistoryServiceClient(conn).TerminateWorkflowExecution(local, &historyservice.TerminateWorkflowExecutionRequest{
					NamespaceId: namespaceID,
					TerminateRequest: &wf.TerminateWorkflowExecutionRequest{Namespace: name, WorkflowExecution: takeover, Reason: "replication takeover"},
				})
				if err != nil {
					return fmt.Errorf("direct takeover termination: %w", err)
				}
				terminatedAt = time.Now()
				fmt.Println("reverse stream paused for five seconds, terminated via History")
			}
		}
		if i == sourceIndex && (mode == "receiver" || mode == "receiver-reverse" || mode == "go" || strings.HasPrefix(mode, "sender")) {
			replica := []*restoreCluster{standby, active}[i]
			request := smokeStartRequest(name)
			if os.Getenv("IMMEDIATE_FAILBACK") == "true" {
				request.WorkflowId = shardOneWorkflow(namespaceID)
			}
			if err := awaitRestore(ctx, "start open run on original owner", func(ctx context.Context) error {
				started, err := target.workflow.StartWorkflowExecution(ctx, request)
				if err != nil {
					return err
				}
				takeover = &commonpb.WorkflowExecution{WorkflowId: request.WorkflowId, RunId: started.RunId}
				return nil
			}); err != nil {
				return err
			}
			if err := awaitRestore(ctx, "standby has open run before promotion", func(ctx context.Context) error {
				local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
				read := &wf.GetWorkflowExecutionHistoryRequest{Namespace: name, Execution: takeover}
				before, err := target.workflow.GetWorkflowExecutionHistory(local, read)
				if err != nil {
					return err
				}
				replicated, err := replica.workflow.GetWorkflowExecutionHistory(local, read)
				if err != nil {
					return err
				}
				if len(before.History.Events) != 2 || before.History.Events[0].Version != version || !proto.Equal(before.History, replicated.History) {
					return fmt.Errorf("open run differs: %v vs %v", before.History, replicated.History)
				}
				return nil
			}); err != nil {
				return err
			}
		}
	}
	if os.Getenv("IMMEDIATE_FAILBACK") == "true" {
		return observeFailback(ctx, active, standby, name, namespaceID, takeover, competing, prior, terminatedAt)
	}
	return nil
}

// Neither a standby nor a stale worker may supersede a completed job.
func restoreRejections(ctx context.Context, active, standby *restoreCluster, name string, expected *op.DescribeNamespaceRestoreResponse) ([]standaloneAnswer, error) {
	ns, err := active.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
	if err != nil {
		return nil, err
	}
	id := ns.GetNamespaceInfo().GetId()
	_, inactive := standby.operator.RestoreNamespace(ctx, &op.RestoreNamespaceRequest{NamespaceId: id})
	admin := adminservice.NewAdminServiceClient(active.conn)
	_, stale := admin.CloseNamespaceRestore(ctx, &adminservice.CloseNamespaceRestoreRequest{
		NamespaceId: id, RestoreId: "stale-job", State: enumspb.NAMESPACE_RESTORE_STATE_FAILED,
	})
	_, invalid := admin.CloseNamespaceRestore(ctx, &adminservice.CloseNamespaceRestoreRequest{
		NamespaceId: id, RestoreId: "stale-job", State: enumspb.NAMESPACE_RESTORE_STATE_RUNNING,
	})
	if status.Code(inactive) != codes.FailedPrecondition || status.Code(stale) != codes.FailedPrecondition || status.Code(invalid) != codes.InvalidArgument {
		return nil, fmt.Errorf("unexpected restore rejections: standby %v, stale %v, invalid %v", inactive, stale, invalid)
	}
	after, err := active.operator.DescribeNamespaceRestore(ctx, &op.DescribeNamespaceRestoreRequest{NamespaceId: id})
	if err != nil || !proto.Equal(after, expected) {
		return nil, fmt.Errorf("restore changed after rejected calls: %v, %v", after, err)
	}
	return []standaloneAnswer{
		{name: "standby restore", err: inactive},
		{name: "stale completion", err: stale},
		{name: "invalid completion state", err: invalid},
	}, nil
}

// Require local standby state whenever the active History has a stream sender.
func restoreWorkflow(ctx context.Context, active, standby *restoreCluster, name string, streamEpoch time.Time) error {
	mode := os.Getenv("RESTORE_RUST_PEERS")
	if mode == "go" || mode == "matching" || mode == "receiver" || strings.HasPrefix(mode, "sender") {
		if err := waitForReplicationAcks(ctx, standby.name, streamEpoch, time.Time{}); err != nil {
			return err
		}
	}
	// Explicit opt-out must preserve the standby rejection and routing details.
	probe := smokeStartRequest(name)
	if err := awaitRestore(ctx, "standby rejected start with redirection disabled", func(ctx context.Context) error {
		local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
		_, err := standby.workflow.StartWorkflowExecution(local, probe)
		if status.Code(err) == codes.FailedPrecondition {
			for _, detail := range status.Convert(err).Details() {
				if d, ok := detail.(*errorpb.NamespaceNotActiveFailure); ok && d.Namespace == name && d.CurrentCluster == standby.name && d.ActiveCluster == active.name {
					return nil
				}
			}
		}
		return fmt.Errorf("expected NamespaceNotActive on standby, got %v", err)
	}); err != nil {
		return err
	}
	writeEpoch := time.Now()
	execution, history, err := workflowSmokeFrom(ctx, standby.workflow, active.workflow, name, active.httpPort)
	if err != nil {
		return err
	}
	if mode == "history" || mode == "both" || mode == "receiver-reverse" {
		return nil
	}
	conn, err := grpc.NewClient("127.0.0.1:8234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	ns, err := standby.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
	if err != nil {
		return err
	}
	if err := awaitRestore(ctx, "standby stored the same five events with redirection disabled", func(ctx context.Context) error {
		local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
		response, err := standby.workflow.GetWorkflowExecutionHistory(local, &wf.GetWorkflowExecutionHistoryRequest{
			Namespace: name, Execution: execution,
		})
		if err != nil {
			return err
		}
		if !proto.Equal(response.History, history) {
			return fmt.Errorf("standby history differs: %v", response.History)
		}
		state, err := historyservice.NewHistoryServiceClient(conn).GetMutableState(local, &historyservice.GetMutableStateRequest{NamespaceId: ns.NamespaceInfo.Id, Execution: execution})
		if err != nil {
			return err
		}
		if !proto.Equal(state.Execution, execution) || state.NextEventId != 6 || state.WorkflowStatus != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED || len(state.GetVersionHistories().GetHistories()) != 1 {
			return fmt.Errorf("unexpected standby state %v", state)
		}
		items := state.VersionHistories.Histories[0].Items
		if len(items) != 1 || items[0].EventId != 5 || items[0].Version != history.Events[4].Version {
			return fmt.Errorf("unexpected standby version history %v", items)
		}
		return nil
	}); err != nil {
		return err
	}
	return waitForReplicationAcks(ctx, standby.name, streamEpoch, writeEpoch)
}

// Without a persisted reader, Go starts catch-up at the current end of the
// queue. Require a fresh acknowledgement from every shard before writing.
// After the swap this also proves the reverse direction of the Rust bridge.
func waitForReplicationAcks(ctx context.Context, remote string, since, writeEpoch time.Time) error {
	address := "127.0.0.1:7234"
	if remote == "active" {
		address = "127.0.0.1:8234"
	}
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	client := historyservice.NewHistoryServiceClient(conn)
	required := make(map[int32]int64)
	return awaitRestore(ctx, "all active shards received fresh standby acknowledgements", func(ctx context.Context) error {
		resp, err := client.GetReplicationStatus(ctx, &historyservice.GetReplicationStatusRequest{RemoteClusters: []string{remote}})
		if err != nil {
			return err
		}
		if len(resp.Shards) != 4 {
			return fmt.Errorf("expected four active shards, got %d", len(resp.Shards))
		}
		// Go TrackTasks ignores repeated watermarks. Idle shards retain their
		// timestamp while the shard receiving a workflow advances.
		advanced := writeEpoch.IsZero()
		for _, shard := range resp.Shards {
			if _, seen := required[shard.ShardId]; !seen {
				required[shard.ShardId] = shard.MaxReplicationTaskId
			}
			if id := shard.RemoteClusters[remote].GetAckedTaskId(); id < required[shard.ShardId] {
				return fmt.Errorf("waiting for %s shard %d ack %d, have %d", remote, shard.ShardId, required[shard.ShardId], id)
			}
			ack := shard.RemoteClusters[remote].GetAckedTaskVisibilityTime()
			if ack == nil || ack.AsTime().Before(since) {
				return fmt.Errorf("waiting for %s ack on shard %d, last %v", remote, shard.ShardId, ack)
			}
			advanced = advanced || !ack.AsTime().Before(writeEpoch)
		}
		if !advanced {
			return fmt.Errorf("no shard acknowledged the workflow write")
		}
		return nil
	})
}

// DescribeNamespace reads persistence before the History caches converge.
// Signal a nonexistent execution locally to probe ownership without creating
// a workflow on a stale owner, then exercise forwarding from the old active.
func checkFailoverRouting(ctx context.Context, name string, previous, target *restoreCluster, version int64, competing **commonpb.WorkflowExecution, prior **historypb.History) error {
	probe := &wf.SignalWorkflowExecutionRequest{
		Namespace: name, WorkflowExecution: &commonpb.WorkflowExecution{WorkflowId: uuid.NewString()},
		SignalName: "probe", RequestId: uuid.NewString(),
	}
	if err := awaitRestore(ctx, "History observed failover to "+target.name, func(ctx context.Context) error {
		local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
		_, err := previous.workflow.SignalWorkflowExecution(local, probe)
		for _, detail := range status.Convert(err).Details() {
			if d, ok := detail.(*errorpb.NamespaceNotActiveFailure); ok && d.Namespace == name && d.ActiveCluster == target.name && d.CurrentCluster == previous.name {
				_, err = target.workflow.SignalWorkflowExecution(local, probe)
				if status.Code(err) == codes.NotFound {
					return nil
				}
				return fmt.Errorf("expected missing execution on %s, got %v", target.name, err)
			}
		}
		return fmt.Errorf("expected inactive namespace on %s, got %v", previous.name, err)
	}); err != nil {
		return err
	}
	// History ownership and the Frontend routing caches converge separately.
	// Probe the same nonexistent run with forwarding enabled before starting
	// a real workflow. The old owner must now relay the new owner's NotFound.
	if err := awaitRestore(ctx, "Frontend forwards to "+target.name, func(ctx context.Context) error {
		_, err := previous.workflow.SignalWorkflowExecution(ctx, probe)
		if status.Code(err) != codes.NotFound {
			return fmt.Errorf("expected forwarded missing execution from %s, got %v", target.name, err)
		}
		return nil
	}); err != nil {
		return err
	}
	if version == 2 {
		return completeDuringPartition(ctx, previous, target, name, competing, prior)
	}
	_, history, err := workflowSmokeFrom(ctx, target.workflow, target.workflow, name, target.httpPort)
	if err != nil {
		return err
	}
	for _, event := range history.Events {
		if event.Version != version {
			return fmt.Errorf("event %d has version %d, want %d", event.EventId, event.Version, version)
		}
	}
	fmt.Printf("started on %s and completed five events at version %d\n", target.name, version)
	return nil
}

// Match Go common.WorkflowIDToHistoryShard for four shards.
func shardOneWorkflow(ns string) string {
	for {
		id := uuid.NewString()
		if farm.Fingerprint32([]byte(ns+"_"+id))%4 == 0 {
			return id
		}
	}
}

func observeFailback(ctx context.Context, active, standby *restoreCluster, name, ns string, original, competing *commonpb.WorkflowExecution, prior *historypb.History, terminated time.Time) error {
	request := smokeStartRequest(name)
	request.WorkflowId = shardOneWorkflow(ns)
	start, err := active.workflow.StartWorkflowExecution(ctx, request)
	if err != nil {
		return err
	}
	canary := &commonpb.WorkflowExecution{WorkflowId: request.WorkflowId, RunId: start.RunId}
	fmt.Printf("shard 1 original=%s canary=%s\n", original.RunId, canary.RunId)
	var peers []historyservice.HistoryServiceClient
	for _, address := range []string{"127.0.0.1:7234", "127.0.0.1:8234"} {
		conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		peers = append(peers, historyservice.NewHistoryServiceClient(conn))
	}
	var targets [2]int64
	for {
		converged := true
		var observed [2][3]*historypb.History
		for i, c := range []*restoreCluster{active, standby} {
			attempt, cancel := context.WithTimeout(ctx, 4*time.Second)
			local := metadata.AppendToOutgoingContext(attempt, "xdc-redirection", "false")
			remote := []*restoreCluster{standby, active}[i].name
			statuses, err := peers[i].GetReplicationStatus(local, &historyservice.GetReplicationStatusRequest{RemoteClusters: []string{remote}})
			acked := false
			for _, shard := range statuses.GetShards() {
				if shard.ShardId == 1 {
					ack := shard.RemoteClusters[remote].GetAckedTaskId()
					if targets[i] == 0 {
						targets[i] = shard.MaxReplicationTaskId
					}
					acked = ack >= targets[i]
					fmt.Printf("age=%s owner=%s shard=1 ack=%d target=%d max=%d\n", time.Since(terminated), c.name, ack, targets[i], shard.MaxReplicationTaskId)
				}
			}
			if err != nil || !acked {
				converged = false
			}
			for j, run := range []*commonpb.WorkflowExecution{original, canary, competing} {
				h, err := fullLocalHistory(local, c.workflow, name, run)
				observed[i][j] = h
				events := h.GetEvents()
				fmt.Printf("cell=%s run=%s error=%v history=", c.name, run.RunId, err)
				for _, e := range events {
					fmt.Printf("%d@%d:%s ", e.EventId, e.Version, e.EventType)
					if f := e.GetWorkflowTaskFailedEventAttributes(); f != nil {
						fmt.Printf("cause=%s ", f.Cause)
					}
				}
				fmt.Println()
				if j == 0 && (len(events) != 3 || events[2].Version != 2 || events[2].EventType != enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_TERMINATED) {
					converged = false
				}
				if j == 1 && (len(events) != 2 || events[1].Version != 11) {
					converged = false
				}
			}
			cancel()
		}
		for j := range observed[0] {
			if observed[0][j] == nil || !proto.Equal(observed[0][j], observed[1][j]) {
				converged = false
			}
		}
		if converged {
			if proto.Equal(prior, observed[1][2]) {
				return fmt.Errorf("expected higher-version conflict, original branch is still current")
			}
			if !proto.Equal(prior, observed[1][2]) {
				if err := retainedCompletion(ctx, peers[1], ns, competing, prior, observed[1][2]); err != nil {
					return err
				}
			}
			fmt.Println("shard 1 recovered with termination and canary on both cells")
			return nil
		}
		if time.Since(terminated) > 180*time.Second {
			return fmt.Errorf("shard 1 failed to converge after immediate failback")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5*time.Second):
		}
	}
}

func retainedCompletion(ctx context.Context, client historyservice.HistoryServiceClient, ns string, execution *commonpb.WorkflowExecution, prior, current *historypb.History) error {
	state, err := client.GetMutableState(ctx, &historyservice.GetMutableStateRequest{NamespaceId: ns, Execution: execution})
	if err != nil {
		return err
	}
	histories := state.VersionHistories
	if len(histories.GetHistories()) != 2 || len(prior.Events) != 5 || len(current.Events) < 4 || current.Events[3].Version != 11 || state.NextEventId != int64(len(current.Events)+1) {
		return fmt.Errorf("expected one retained fork and version-11 winner, got %v", histories)
	}
	old := histories.Histories[1-histories.CurrentVersionHistoryIndex]
	if len(old.Items) != 1 || old.Items[0].Version != 2 || old.Items[0].EventId != 5 {
		return fmt.Errorf("lost original completion branch: %v", old.Items)
	}
	var branch persistencepb.HistoryBranch
	if err := proto.Unmarshal(old.BranchToken, &branch); err != nil {
		return err
	}
	tree, err := uuid.Parse(branch.TreeId)
	if err != nil {
		return err
	}
	id, err := uuid.Parse(branch.BranchId)
	if err != nil {
		return err
	}
	query := fmt.Sprintf("SELECT encode(data,'hex') FROM history_node WHERE shard_id=1 AND tree_id=decode('%x','hex') AND branch_id=decode('%x','hex') ORDER BY node_id,txn_id", tree[:], id[:])
	cmd := exec.CommandContext(ctx, "psql", "-h", os.Getenv("SQL_HOST"), "-U", os.Getenv("SQL_USER"), "-d", "global_standby", "-Atc", query)
	cmd.Env = append(os.Environ(), "PGPASSWORD="+os.Getenv("SQL_PASSWORD"))
	out, err := cmd.Output()
	if err != nil {
		return err
	}
	retained := &historypb.History{}
	for _, encoded := range strings.Fields(string(out)) {
		raw, err := hex.DecodeString(encoded)
		if err != nil {
			return err
		}
		var batch historypb.History
		if err := proto.Unmarshal(raw, &batch); err != nil {
			return err
		}
		retained.Events = append(retained.Events, batch.Events...)
	}
	if !proto.Equal(retained, prior) {
		return fmt.Errorf("retained completion history mismatch: %v", retained)
	}
	fmt.Println("verified retained five-event completion from original branch and winning history on both cells")
	return nil
}

// Replicate through WorkflowTaskStarted on both implementations. Block only
// the reverse Frontend stream before completing directly through History.
func completeDuringPartition(ctx context.Context, previous, target *restoreCluster, name string, competing **commonpb.WorkflowExecution, prior **historypb.History) error {
	ns, err := target.workflow.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: name})
	if err != nil {
		return err
	}
	req := smokeStartRequest(name)
	req.WorkflowId = shardOneWorkflow(ns.NamespaceInfo.Id)
	started, err := target.workflow.StartWorkflowExecution(ctx, req)
	if err != nil {
		return err
	}
	execution := &commonpb.WorkflowExecution{WorkflowId: req.WorkflowId, RunId: started.RunId}
	task, err := target.workflow.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{
		Namespace: name, TaskQueue: req.TaskQueue, Identity: req.Identity,
	})
	if err != nil || !proto.Equal(task.GetWorkflowExecution(), execution) {
		return fmt.Errorf("poll competing task: %v", err)
	}
	read := &wf.GetWorkflowExecutionHistoryRequest{Namespace: name, Execution: execution, MaximumPageSize: 100}
	if err := awaitRestore(ctx, "shared version-2 prefix through task start", func(ctx context.Context) error {
		local := metadata.AppendToOutgoingContext(ctx, "xdc-redirection", "false")
		h, err := previous.workflow.GetWorkflowExecutionHistory(local, read)
		if err != nil {
			return err
		}
		if len(h.History.Events) != 3 || h.History.Events[2].EventType != enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED || h.History.Events[2].Version != 2 {
			return fmt.Errorf("missing start: %v", h.History)
		}
		return nil
	}); err != nil {
		return err
	}
	conn, err := grpc.NewClient("127.0.0.1:8234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	client := historyservice.NewHistoryServiceClient(conn)
	if err := target.frontend.Process.Signal(syscall.SIGSTOP); err != nil {
		return err
	}
	time.AfterFunc(5*time.Second, func() { _ = target.frontend.Process.Signal(syscall.SIGCONT) })
	_, err = client.RespondWorkflowTaskCompleted(ctx, &historyservice.RespondWorkflowTaskCompletedRequest{
		NamespaceId: ns.NamespaceInfo.Id,
		CompleteRequest: &wf.RespondWorkflowTaskCompletedRequest{
			Namespace: name, TaskToken: task.TaskToken, Identity: req.Identity,
			Commands: []*commandpb.Command{{
				CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
				Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
					CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{
						Result: &commonpb.Payloads{Payloads: []*commonpb.Payload{{Data: []byte("retained completion")}}},
					},
				},
			}},
		},
	})
	if err != nil {
		return err
	}
	h, err := client.GetWorkflowExecutionHistory(ctx, &historyservice.GetWorkflowExecutionHistoryRequest{NamespaceId: ns.NamespaceInfo.Id, Request: read})
	if err != nil {
		return err
	}
	*prior = h.GetResponse().GetHistory()
	if *prior == nil {
		*prior = h.History
	}
	if len((*prior).GetEvents()) != 5 || (*prior).Events[4].EventType != enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_COMPLETED {
		return fmt.Errorf("missing original completion: %v", h)
	}
	*competing = execution
	fmt.Printf("completed competing run %s under partition\n", execution.RunId)
	return nil
}

// A fork can have a separate page for each ancestor even below the page size.
func fullLocalHistory(ctx context.Context, client wf.WorkflowServiceClient, ns string, run *commonpb.WorkflowExecution) (*historypb.History, error) {
	req := &wf.GetWorkflowExecutionHistoryRequest{Namespace: ns, Execution: run}
	history := &historypb.History{}
	for {
		resp, err := client.GetWorkflowExecutionHistory(ctx, req)
		if err != nil {
			return nil, err
		}
		history.Events = append(history.Events, resp.GetHistory().GetEvents()...)
		if len(resp.NextPageToken) == 0 {
			return history, nil
		}
		req.NextPageToken = resp.NextPageToken
	}
}
