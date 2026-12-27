package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	common "go.temporal.io/api/common/v1"
	history "go.temporal.io/api/history/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	admin "go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/protobuf/proto"
)

// Both cells launch History separately so the bootstrap log, executable and
// listener all refer to the same service, including in the all-Go control.
func delayedHistoryReady(ctx context.Context, cells []*restoreCluster) error {
	mode := os.Getenv("RESTORE_RUST_PEERS")
	for i, cell := range cells {
		impl := "go"
		if i == 0 && mode == "receiver-reverse" || i == 1 && mode == "receiver" {
			impl = "rust"
		}
		port := 7234 + 1000*i
		addr := fmt.Sprintf("127.0.0.1:%d", port)
		pid := cell.peers[0].Process.Pid
		if _, err := verifiedExecutable(pid, impl); err != nil {
			return err
		}
		out, err := exec.CommandContext(ctx, "ss", "-H", "-ltnp", fmt.Sprintf("sport = :%d", port)).CombinedOutput()
		if err != nil || bytes.Count(out, []byte("pid=")) != 1 || !bytes.Contains(out, []byte(fmt.Sprintf("pid=%d,", pid))) {
			return fmt.Errorf("unexpected History listener %s pid=%d: %s %v", addr, pid, out, err)
		}
		conn, err := grpc.NewClient("passthrough:///"+addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
		if err != nil {
			return err
		}
		defer conn.Close()
		if err := awaitRestore(ctx, cell.name+" History serving and published", func(ctx context.Context) error {
			h, err := health.NewHealthClient(conn).Check(ctx, &health.HealthCheckRequest{Service: "temporal.api.workflowservice.v1.HistoryService"})
			if err != nil || h.GetStatus() != health.HealthCheckResponse_SERVING {
				return fmt.Errorf("health %v: %v", h, err)
			}
			d, err := admin.NewAdminServiceClient(cell.conn).DescribeCluster(ctx, &admin.DescribeClusterRequest{})
			if err != nil || d.GetClusterName() != cell.name || d.GetHistoryShardCount() != 4 || !d.GetIsGlobalNamespaceEnabled() {
				return fmt.Errorf("cluster %v: %v", d, err)
			}
			for _, ring := range d.GetMembershipInfo().GetRings() {
				if ring.Role == "history" && ring.MemberCount == 1 && len(ring.Members) == 1 && ring.Members[0].Identity == addr {
					return nil
				}
			}
			return fmt.Errorf("missing unique History member %s", addr)
		}); err != nil {
			return err
		}
		data, err := os.ReadFile(filepath.Join(os.Getenv("RESULTS"), "namespace-logs", cell.name+"-history-"+impl+".log"))
		if err != nil {
			return err
		}
		var start, join, ready time.Time
		for _, line := range bytes.Split(data, []byte("\n")) {
			var entry struct {
				Ts  time.Time
				Msg string
			}
			if json.Unmarshal(line, &entry) != nil {
				continue
			}
			switch strings.ToLower(entry.Msg) {
			case "history starting":
				start = entry.Ts
			case "bootstrap hosts fetched", "membership bootstrap hosts fetched":
				if join.IsZero() {
					join = entry.Ts
				}
			case "initial shards ready":
				ready = entry.Ts
			}
		}
		minimum := 2 * time.Second
		if _, err := os.Stat(filepath.Join(os.Getenv("RESULTS"), "rejoin.yaml")); i == 0 && err == nil {
			minimum = 20 * time.Second
		}
		if start.IsZero() || join.Sub(start) < minimum || ready.Before(join) {
			return fmt.Errorf("%s startup=%v bootstrap=%v acquired=%v", cell.name, start, join, ready)
		}
		fmt.Printf("delayed %s %s pid=%d member=%s bootstrap=%s acquired=%s SERVING\n", cell.name, impl, pid, addr, join.Sub(start), ready.Sub(start))
	}
	return nil
}

func delayedHistoryReads(ctx context.Context, cells []*restoreCluster, name string, ex *common.WorkflowExecution) error {
	var want *history.History
	for _, cell := range cells {
		got, err := fullLocalHistory(ctx, cell.workflow, name, ex)
		if err != nil || len(got.GetEvents()) != 8 || want != nil && !proto.Equal(got, want) {
			return fmt.Errorf("%s local history mismatch events=%d: %v", cell.name, len(got.GetEvents()), err)
		}
		want = got
		rev, err := cell.workflow.GetWorkflowExecutionHistoryReverse(ctx, &wf.GetWorkflowExecutionHistoryReverseRequest{Namespace: name, Execution: ex, MaximumPageSize: 100})
		if err != nil || len(rev.GetNextPageToken()) != 0 || len(rev.GetHistory().GetEvents()) != 8 {
			return fmt.Errorf("%s reverse history: %v %v", cell.name, rev, err)
		}
		slices.Reverse(rev.History.Events)
		if !proto.Equal(rev.History, want) {
			return fmt.Errorf("%s reverse history differs", cell.name)
		}
		fmt.Printf("%s local forward and reverse exact run=%s events=8\n", cell.name, ex.RunId)
	}
	return nil
}
