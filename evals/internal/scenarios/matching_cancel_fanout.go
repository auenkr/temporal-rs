package scenarios

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	queue "go.temporal.io/server/api/taskqueue/v1"
	"google.golang.org/protobuf/proto"
)

func (e *Env) cancelFanout(ctx context.Context, ns string, pid int, primary, peer matching.MatchingServiceClient, route func(string, int, enums.TaskQueueType) (string, error)) error {
	rustPeer := os.Getenv("MATCHING_CANCEL_RUST_PEER") == "true"
	forward := os.Getenv("MATCHING_CANCEL_FORWARD") == "true"
	expected := "go"
	if rustPeer {
		expected = "rust"
	}
	if os.Getenv("GITHUB_ACTIONS") != "true" || pid <= 0 || os.Getenv("MATCHING_PEER") != expected ||
		((rustPeer || forward) && os.Getenv("MATCHING_CANCEL_LOST_REPLY") == "true") {
		return fmt.Errorf("requires disposable Actions %s peer", expected)
	}
	var arrivals error
	for _, kind := range []enums.TaskQueueType{enums.TASK_QUEUE_TYPE_WORKFLOW, enums.TASK_QUEUE_TYPE_ACTIVITY} {
		var name string
		var remote []*queue.TaskQueuePartition
		if err := eventually(ctx, 45*time.Second, func() error {
			name = "cancel-" + uuid.NewString()
			remote = nil
			for part := range 4 {
				owner, err := route(name, part, kind)
				if err != nil {
					return err
				}
				if owner == "127.0.0.1:7335" {
					remote = append(remote, &queue.TaskQueuePartition{TaskQueue: name, TaskQueueType: kind,
						PartitionId: &queue.TaskQueuePartition_NormalPartitionId{NormalPartitionId: int32(part)}})
				}
			}
			if len(remote) < 2 || remote[0].GetNormalPartitionId() != 1 {
				return fmt.Errorf("need primary root and grouped remote children: %v", remote)
			}
			return nil
		}); err != nil {
			return err
		}
		root := pollProbe{service: primary, namespace: e.Namespace, ns: ns, kind: kind, queue: &tq.TaskQueue{Name: name}}
		child := root
		child.service = peer
		child.queue = &tq.TaskQueue{Name: "/_sys/" + name + "/1"}
		if forward && os.Getenv("MATCHING_CANCEL_ARRIVAL") == "true" {
			if os.Getenv("MATCHING_CANCEL_REJECT") == "true" || os.Getenv("MATCHING_CANCEL_TRANSIENT") == "true" {
				if err := e.cancelArrival(ctx, root, root); err != nil {
					arrivals = errors.Join(arrivals, fmt.Errorf("%s direct rejection: %w", kind, err))
				}
			}
			if err := e.cancelArrival(ctx, root, child); err != nil {
				arrivals = errors.Join(arrivals, fmt.Errorf("%s arrival: %w", kind, err))
			}
		} else if forward {
			if err := checkForwardedShutdown(ctx, root, child, pid, remote[1].GetNormalPartitionId()); err != nil {
				return fmt.Errorf("%s forwarded shutdown: %w", kind, err)
			}
		} else if rustPeer {
			if err := checkRustRecipient(ctx, root, child, pid, remote); err != nil {
				return fmt.Errorf("%s Rust peer: %w", kind, err)
			}
		} else if err := checkFanout(ctx, root, child, pid, remote); err != nil {
			return fmt.Errorf("%s: %w", kind, err)
		}
	}
	return arrivals
}

func checkFanout(ctx context.Context, root, child pollProbe, pid int, remote []*queue.TaskQueuePartition) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	target, survivor := uuid.NewString(), uuid.NewString()
	var polls []<-chan error
	for _, worker := range []string{target, survivor} {
		for _, p := range []pollProbe{root, child} {
			result, err := p.start(ctx, uuid.NewString(), worker)
			if err != nil {
				return err
			}
			polls = append(polls, result)
		}
	}
	pending := func(ch <-chan error) error {
		select {
		case err := <-ch:
			return fmt.Errorf("poll ended early: %v", err)
		default:
			return nil
		}
	}
	for _, ch := range polls {
		if err := pending(ch); err != nil {
			return err
		}
	}
	base := fmt.Sprintf("/tmp/evals-cancel-%d", pid)
	if err := os.WriteFile(base+".armed", []byte(target), 0600); err != nil {
		return err
	}
	defer os.Remove(base + ".armed")
	defer os.Remove(base + ".request")
	if err := root.shutdown(ctx, target, 1); err != nil {
		return fmt.Errorf("partial shutdown: %w", err)
	}
	want := &matching.CancelOutstandingWorkerPollsPartitionRequest{
		NamespaceId: root.ns, TaskQueuePartition: remote[0], Partitions: remote,
		Workers: []*matching.CancelOutstandingWorkerPollsPartitionRequest_WorkerEntry{{WorkerInstanceKey: target, WorkerIdentity: target}},
	}
	lost := os.Getenv("MATCHING_CANCEL_LOST_REPLY") == "true"
	if lost {
		if err := checkLostReply(ctx, root, child, base, want, polls[:2]); err != nil {
			return err
		}
	} else if err := checkRejected(ctx, root, child, base, pid, want, polls[:2]); err != nil {
		return err
	}
	for i, p := range []pollProbe{root, child} {
		if err := p.history(ctx, survivor, true); err != nil {
			return err
		}
		if err := pending(polls[i+2]); err != nil {
			return err
		}
	}
	if err := root.shutdown(ctx, survivor, 2); err != nil {
		return fmt.Errorf("healthy shutdown: %w", err)
	}
	for _, ch := range polls[2:] {
		if err := awaitEmptyPoll(ch); err != nil {
			return err
		}
	}
	if err := child.history(ctx, survivor, false); err != nil {
		return err
	}
	if lost {
		fmt.Printf("fanout %s peer=%d applied=%v counts=1/0/0 healthy=2\n", root.kind, pid, want)
	} else {
		fmt.Printf("fanout %s peer=%d rejected=%v counts=1/1/0 healthy=2\n", root.kind, pid, want)
	}
	return nil
}

func checkRejected(ctx context.Context, root, child pollProbe, base string, pid int, want *matching.CancelOutstandingWorkerPollsPartitionRequest, polls []<-chan error) error {
	target := want.Workers[0].WorkerInstanceKey
	raw, err := os.ReadFile(base + ".request")
	if err != nil {
		return err
	}
	if err := os.Remove(base + ".armed"); err != nil {
		return err
	}
	path := filepath.Join(os.Getenv("RESULTS"), fmt.Sprintf("leaf-%d-%d.pb", pid, root.kind))
	if err := os.WriteFile(path, raw, 0600); err != nil {
		return err
	}
	var got matching.CancelOutstandingWorkerPollsPartitionRequest
	if proto.Unmarshal(raw, &got) != nil || !proto.Equal(&got, want) {
		return fmt.Errorf("leaf got %v want %v", &got, want)
	}
	if err := awaitEmptyPoll(polls[0]); err != nil {
		return err
	}
	if err := child.history(ctx, target, true); err != nil {
		return err
	}
	select {
	case err := <-polls[1]:
		return fmt.Errorf("remote poll ended early: %v", err)
	default:
	}
	if err := root.shutdown(ctx, target, 1); err != nil {
		return fmt.Errorf("retry: %w", err)
	}
	if err := awaitEmptyPoll(polls[1]); err != nil {
		return err
	}
	if err := child.history(ctx, target, false); err != nil {
		return err
	}
	return root.shutdown(ctx, target, 0)
}

func checkLostReply(ctx context.Context, root, child pollProbe, base string, want *matching.CancelOutstandingWorkerPollsPartitionRequest, polls []<-chan error) error {
	target := want.Workers[0].WorkerInstanceKey
	dir := filepath.Join(os.Getenv("RESULTS"), "applied-"+target)
	if err := os.Mkdir(dir, 0700); err != nil {
		return err
	}
	attempt := 0
	for _, phase := range []string{"initial", "retry", "replay"} {
		if phase != "initial" {
			if err := root.shutdown(ctx, target, 0); err != nil {
				return fmt.Errorf("%s: %w", phase, err)
			}
		}
		start := attempt
		for {
			prefix := fmt.Sprintf("%s.%d", base, attempt)
			raw, err := os.ReadFile(prefix + ".request")
			if os.IsNotExist(err) && attempt > start {
				break
			}
			if err != nil {
				return fmt.Errorf("%s leaf: %w", phase, err)
			}
			reply, err := os.ReadFile(prefix + ".reply")
			if err != nil {
				return err
			}
			// Keep the peer's numbered files until replay so it cannot reuse slot zero.
			for suffix, data := range map[string][]byte{".request": raw, ".reply": reply} {
				defer os.Remove(prefix + suffix)
				dest := filepath.Join(dir, fmt.Sprintf("%s-%d%s", phase, attempt, suffix))
				if err := os.WriteFile(dest, data, 0600); err != nil {
					return err
				}
			}
			var got matching.CancelOutstandingWorkerPollsPartitionRequest
			var response matching.CancelOutstandingWorkerPollsPartitionResponse
			expected := int32(0)
			if attempt == 0 {
				expected = 1
			}
			if proto.Unmarshal(raw, &got) != nil || !proto.Equal(&got, want) ||
				proto.Unmarshal(reply, &response) != nil || response.GetCancelledCount() != expected {
				return fmt.Errorf("%s leaf %d request=%v response=%v", phase, attempt, &got, &response)
			}
			fmt.Printf("%s leaf %s attempt=%d applied=%d\n", root.kind, phase, attempt, expected)
			attempt++
		}
		if phase == "initial" {
			for _, ch := range polls {
				if err := awaitEmptyPoll(ch); err != nil {
					return err
				}
			}
		}
		if err := child.history(ctx, target, false); err != nil {
			return err
		}
	}
	return os.Remove(base + ".armed")
}
