package scenarios

import (
	"context"
	"fmt"
	"time"

	matching "go.temporal.io/server/api/matchingservice/v1"
)

type evictionPoll struct {
	probe  pollProbe
	id     string
	worker string
	result <-chan error
}

func (poll evictionPoll) retry(ctx context.Context, survivor matching.MatchingServiceClient) error {
	bounded, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	probe := poll.probe
	probe.service = survivor
	result, err := probe.start(bounded, poll.id, poll.worker)
	if err != nil {
		return err
	}
	select {
	case err := <-result:
		return fmt.Errorf("retry returned before cancellation: %v", err)
	default:
	}
	_, err = survivor.CancelOutstandingPoll(bounded, &matching.CancelOutstandingPollRequest{
		NamespaceId: probe.ns, TaskQueue: probe.queue, TaskQueueType: probe.kind, PollerId: poll.id,
	})
	if err != nil {
		return err
	}
	return awaitEmptyPoll(result)
}
