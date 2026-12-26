package main

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	admin "go.temporal.io/server/api/adminservice/v1"
	common "go.temporal.io/server/api/common/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// The client overlay records only calls to the local public port. Verify its
// listener before and after each window, including the returning Go process.
func adminWindow(scenario, phase string, pid int, config string, begin bool) error {
	dir := os.Getenv("FRONTEND_TRACE_DIR")
	if dir == "" {
		return nil
	}
	window := filepath.Join(dir, "window")
	if !begin {
		if err := os.Remove(window); err != nil {
			return err
		}
	}
	impl := "go"
	if phase == "rust" {
		impl = "rust"
	}
	name := scenario + "/" + phase
	cmd := exec.Command("python3", "scripts/frontend-proof.py", dir, name, fmt.Sprint(pid))
	cmd.Env = append(os.Environ(), "FRONTEND_IMPL="+impl, "ADMIN_TRACE_CONFIG="+config)
	if config == "" {
		cmd.Env = append(cmd.Env, "RUST_SERVER="+os.Getenv("NAMESPACE_FRONTEND"))
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		return err
	}
	if begin {
		return os.WriteFile(window, []byte(name), 0600)
	}
	return nil
}

func adminGuards(ctx context.Context, svc admin.AdminServiceClient) error {
	// Invalid keys must fail before starting system workflows or deleting tasks.
	_, purge := svc.PurgeDLQTasks(ctx, &admin.PurgeDLQTasksRequest{DlqKey: &common.HistoryDLQKey{}})
	_, merge := svc.MergeDLQTasks(ctx, &admin.MergeDLQTasksRequest{DlqKey: &common.HistoryDLQKey{}})
	_, describe := svc.DescribeDLQJob(ctx, &admin.DescribeDLQJobRequest{JobToken: []byte{0xff}})
	_, cancelJob := svc.CancelDLQJob(ctx, &admin.CancelDLQJobRequest{JobToken: []byte{0xff}})
	_, closeRestore := svc.CloseNamespaceRestore(ctx, &admin.CloseNamespaceRestoreRequest{})
	_, batch := svc.StartAdminBatchOperation(ctx, &admin.StartAdminBatchOperationRequest{})
	_, migrate := svc.MigrateSchedule(ctx, &admin.MigrateScheduleRequest{})
	_, remove := svc.RemoveTask(ctx, &admin.RemoveTaskRequest{ShardId: 1, Category: -1})
	streamCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	// Go's stream handler bypasses unary error translation. Compare the
	// actual final wire code and message for both missing and malformed IDs.
	for _, tc := range []struct {
		ctx  context.Context
		want string
	}{
		{streamCtx, "missing cluster & shard ID metadata"},
		{metadata.AppendToOutgoingContext(streamCtx, "temporal-client-cluster-id", "bad"), `unable to parse metadata key temporal-client-cluster-id: strconv.Atoi: parsing "bad": invalid syntax`},
	} {
		stream, err := svc.StreamWorkflowReplicationMessages(tc.ctx)
		if err == nil {
			_, err = stream.Recv()
		}
		if status.Code(err) != codes.Unknown || status.Convert(err).Message() != tc.want {
			return fmt.Errorf("Admin stream expected Unknown %q, got %v", tc.want, err)
		}
	}
	for name, err := range map[string]error{"purge": purge, "merge": merge, "describe": describe, "cancel": cancelJob, "restore": closeRestore, "batch": batch, "migrate": migrate, "remove": remove} {
		if status.Code(err) != codes.InvalidArgument {
			return fmt.Errorf("Admin guard %s expected InvalidArgument, got %v", name, err)
		}
	}
	// No shard in this disposable cluster has ID 9999.
	_, err := svc.CloseShard(ctx, &admin.CloseShardRequest{ShardId: 9999})
	return err
}
