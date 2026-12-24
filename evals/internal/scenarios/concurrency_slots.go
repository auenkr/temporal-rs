package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	taskqueuespb "go.temporal.io/server/api/taskqueue/v1"
	fcpb "go.temporal.io/server/chasm/lib/flowcontrol/gen/flowcontrolpb/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

type slotBatch = fcpb.ConcurrencyServiceBatchRequest

func slotClient() (*grpc.ClientConn, error) {
	return grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
}

func applySlots(ctx context.Context, req *slotBatch) (*fcpb.ConcurrencyServiceBatchResponse, error) {
	conn, err := slotClient()
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return fcpb.NewConcurrencyServiceClient(conn).Batch(ctx, req)
}

// ReserveAndCommitSlot fills a one-slot limiter and checks durable commit idempotence.
func ReserveAndCommitSlot(ctx context.Context, namespaceID, key, slotID string, owner *taskqueuespb.SlotOwner) error {
	req := &slotBatch{
		NamespaceId: namespaceID, Key: key, ReserveSlots: []string{slotID},
		ConfigUpdate: &taskqueuepb.ConcurrencyLimit{ConcurrentTasks: 1}, ConfigUpdateVersion: 1,
	}
	if owner != nil {
		req.ReserveSlotOwners = []*taskqueuespb.SlotOwner{owner}
	}
	res, err := applySlots(ctx, req)
	if err != nil {
		return fmt.Errorf("reserve: %w", err)
	}
	if len(res.ReserveSuccess) != 1 || !res.ReserveSuccess[0] || res.AvailableSlotsHint != 0 {
		return fmt.Errorf("unexpected reservation result: %v", res)
	}
	for range 2 {
		res, err = applySlots(ctx, &slotBatch{NamespaceId: namespaceID, Key: key, CommitSlots: []string{slotID, "missing-" + slotID}})
		if err != nil {
			return fmt.Errorf("commit: %w", err)
		}
		if len(res.CommitSuccess) != 2 || !res.CommitSuccess[0] || res.CommitSuccess[1] {
			return fmt.Errorf("unexpected commit result: %v", res)
		}
	}
	return nil
}

// CheckSlotAvailable probes with a new slot and cancels any successful reservation.
func CheckSlotAvailable(ctx context.Context, namespaceID, key string, want bool) error {
	probe := uuid.NewString()
	res, err := applySlots(ctx, &slotBatch{NamespaceId: namespaceID, Key: key, ReserveSlots: []string{probe}})
	if err != nil {
		return err
	}
	if len(res.ReserveSuccess) != 1 {
		return fmt.Errorf("unexpected probe response: %v", res)
	}
	if res.ReserveSuccess[0] {
		if _, err := applySlots(ctx, &slotBatch{NamespaceId: namespaceID, Key: key, CancelReservationSlots: []string{probe}}); err != nil {
			return err
		}
	}
	if res.ReserveSuccess[0] != want {
		return fmt.Errorf("slot availability %t, want %t", res.ReserveSuccess[0], want)
	}
	return nil
}

func ConcurrencySlots(original string) Scenario {
	return Scenario{Name: "concurrency_slots", Once: true, Run: func(ctx context.Context, env *Env) error {
		ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
		if err != nil {
			return err
		}
		id, key, slot := ns.GetNamespaceInfo().GetId(), uuid.NewString(), uuid.NewString()
		_, missing := applySlots(ctx, &slotBatch{NamespaceId: id, Key: key, ReleaseSlots: []string{slot}})
		if status.Code(missing) != codes.NotFound || status.Convert(missing).Message() != "concurrency_limiter not found for ID: "+key {
			return fmt.Errorf("expected a missing limiter on release, got %v", missing)
		}
		if err := ReserveAndCommitSlot(ctx, id, key, slot, nil); err != nil {
			return err
		}
		// A stale generation is retried inside the server. Timeout is a
		// successful response with zero tokens, before the RPC deadline.
		fullConn, err := slotClient()
		if err != nil {
			return err
		}
		fullCtx, stop := context.WithTimeout(ctx, 2*time.Second)
		full, waitErr := fcpb.NewConcurrencyServiceClient(fullConn).Wait(fullCtx, &fcpb.ConcurrencyServiceWaitRequest{NamespaceId: id, Key: key})
		stop()
		fullConn.Close()
		if waitErr != nil || full.GetGeneration() != 1 || full.GetWakeTokens() != 0 {
			return fmt.Errorf("full limiter wait: %v, error %v", full, waitErr)
		}
		if err := env.Cluster.SwapHistory(ctx, cluster.Go); err != nil {
			return err
		}
		if err := CheckSlotAvailable(ctx, id, key, false); err != nil {
			return fmt.Errorf("Go read of committed slot: %w", err)
		}
		goKey, goSlot := uuid.NewString(), uuid.NewString()
		if err := ReserveAndCommitSlot(ctx, id, goKey, goSlot, nil); err != nil {
			return fmt.Errorf("Go-created limiter: %w", err)
		}
		if err := env.Cluster.SwapHistory(ctx, original); err != nil {
			return err
		}
		if err := CheckSlotAvailable(ctx, id, key, false); err != nil {
			return fmt.Errorf("restored History read: %w", err)
		}
		if err := CheckSlotAvailable(ctx, id, goKey, false); err != nil {
			return fmt.Errorf("read of Go-created limiter: %w", err)
		}
		if err := waitForReleasedSlot(ctx, id, goKey, goSlot); err != nil {
			return err
		}
		for range 2 {
			if _, err := applySlots(ctx, &slotBatch{NamespaceId: id, Key: key, ReleaseSlots: []string{slot}}); err != nil {
				return err
			}
		}
		conn, err := slotClient()
		if err != nil {
			return err
		}
		defer conn.Close()
		wait, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		res, err := fcpb.NewConcurrencyServiceClient(conn).Wait(wait, &fcpb.ConcurrencyServiceWaitRequest{NamespaceId: id, Key: key})
		if err != nil {
			return err
		}
		if res.WakeTokens != 1 || res.Generation < 1 {
			return fmt.Errorf("unexpected wake: %v", res)
		}
		return CheckSlotAvailable(ctx, id, key, true)
	}}
}

// Exercise both immediate and staged wakeups. Neither waiter consumes the
// slot, so even the lower priority must eventually observe it as available.
func waitForReleasedSlot(ctx context.Context, id, key, slot string) error {
	conn, err := slotClient()
	if err != nil {
		return err
	}
	defer conn.Close()
	client := fcpb.NewConcurrencyServiceClient(conn)
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	results := make(chan error, 2)
	for _, priority := range []int64{1, 100} {
		go func() {
			res, err := client.Wait(ctx, &fcpb.ConcurrencyServiceWaitRequest{
				NamespaceId: id, Key: key, Generation: 1, WakePriority: priority,
			})
			if err == nil && (res.WakeTokens != 1 || res.Generation != 1) {
				err = fmt.Errorf("unexpected wake at priority %d: %v", priority, res)
			}
			results <- err
		}()
	}
	// Give both long polls time to register. Correctness is independent of
	// registration order, including a late waiter after the release.
	select {
	case err := <-results:
		return fmt.Errorf("wait returned while slot committed: %v", err)
	case <-time.After(250 * time.Millisecond):
	case <-ctx.Done():
		return ctx.Err()
	}
	if _, err := client.Batch(ctx, &slotBatch{NamespaceId: id, Key: key, ReleaseSlots: []string{slot}}); err != nil {
		return err
	}
	for range 2 {
		if err := <-results; err != nil {
			return err
		}
	}
	return nil
}
