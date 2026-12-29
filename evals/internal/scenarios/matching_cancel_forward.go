package scenarios

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
	tq "go.temporal.io/api/taskqueue/v1"
)

// Only the peer receives direct polls. A unique identity at the primary
// and its queue-specific forwarded counter establish the second hop.
func forwardedRegistration(ctx context.Context, root pollProbe, worker string, count int) error {
	if err := root.history(ctx, worker, true); err != nil {
		return err
	}
	return eventually(ctx, 8*time.Second, func() error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://127.0.0.1:9097/metrics", nil)
		if err != nil {
			return err
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			return err
		}
		tags := []string{
			`namespace="` + strings.ReplaceAll(root.namespace, "-", "_") + `"`,
			`taskqueue="` + strings.ReplaceAll(root.queue.Name, "-", "_") + `"`,
			`partition="0"`, fmt.Sprintf(`task_type="%s"`, root.kind),
			fmt.Sprintf(`operation="Poll%sTaskQueue"`, root.kind),
		}
		var samples []string
		for _, line := range strings.Split(string(body), "\n") {
			if !strings.HasPrefix(line, "forwarded_per_tl{") {
				continue
			}
			samples = append(samples, line)
			match := strings.HasSuffix(line, fmt.Sprintf(" %d", count))
			for _, tag := range tags {
				match = match && strings.Contains(line, tag)
			}
			if match {
				fmt.Printf("forwarded registration worker=%s %s\n", worker, line)
				return nil
			}
		}
		return fmt.Errorf("expected %v count %d, got %v", tags, count, samples)
	})
}

func checkForwardedShutdown(ctx context.Context, root, child pollProbe, pid int, other int32) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	second := child
	second.queue = &tq.TaskQueue{Name: fmt.Sprintf("/_sys/%s/%d", root.queue.Name, other)}
	workers := []string{uuid.NewString(), uuid.NewString()}
	children := []pollProbe{child, second}
	var polls []<-chan error
	for i, p := range children {
		result, err := p.start(ctx, uuid.NewString(), workers[i])
		if err != nil {
			return err
		}
		polls = append(polls, result)
		if err := forwardedRegistration(ctx, root, workers[i], i+1); err != nil {
			return err
		}
	}
	for i, worker := range workers {
		for j := i; j < len(workers); j++ {
			for _, p := range []pollProbe{root, children[j]} {
				if err := p.history(ctx, workers[j], true); err != nil {
					return err
				}
			}
			select {
			case err := <-polls[j]:
				return fmt.Errorf("child %d returned early: %v", j, err)
			default:
			}
		}
		// A single outstanding child RPC has one registration on each host.
		if err := root.shutdown(ctx, worker, 2); err != nil {
			return fmt.Errorf("worker %d: %w", i, err)
		}
		if err := awaitEmptyPoll(polls[i]); err != nil {
			return err
		}
		if err := children[i].history(ctx, worker, false); err != nil {
			return err
		}
		for range 2 {
			if err := root.shutdown(ctx, worker, 0); err != nil {
				return err
			}
		}
		late, stop := context.WithTimeout(ctx, 6*time.Second)
		started := time.Now()
		err := children[i].poll(late, uuid.NewString(), worker)
		stop()
		if err != nil || time.Since(started) > 2*time.Second {
			return fmt.Errorf("late poll %d: %v", i, err)
		}
	}
	fmt.Printf("forwarded shutdown %s peer=%d queue=%s children=1,%d counts=2/0/0 healthy=2/0/0 late=2\n",
		root.kind, pid, root.queue.Name, other)
	return nil
}
