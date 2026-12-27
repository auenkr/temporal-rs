package scenarios

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	historypb "go.temporal.io/api/history/v1"
	ws "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/proto"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

var HistoryActivityShortened = Scenario{Name: "history_activity_shortened", Once: true, Run: runShortenedExpiry}

func runShortenedExpiry(ctx context.Context, env *Env) error {
	ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &ws.DescribeNamespaceRequest{Namespace: env.Namespace})
	if err != nil {
		return err
	}
	var probes []*durationProbe
	for _, updated := range []time.Duration{30 * time.Second, 90 * time.Second} {
		probe := &durationProbe{updated: updated}
		probe.budget, probe.maximum, probe.unpolled = 7*time.Minute, 3, true
		probe.label = "shortened-" + updated.String()
		probe.resetWorkflow = resetWorkflow{env: env, namespaceID: ns.GetNamespaceInfo().GetId(), id: uuid.NewString(), queue: "shortened-" + uuid.NewString()}
		if err := probe.updateRunning(ctx); err != nil {
			return fmt.Errorf("%s update: %w", probe.label, err)
		}
		if err := probe.failUpdatedActivity(ctx, false); err != nil {
			return err
		}
		probes = append(probes, probe)
	}
	original, restored := probes[0], probes[1]
	before, err := original.checkShortenedExpiry(ctx, false)
	if err != nil {
		return err
	}
	if err := restored.swapHistory(ctx, cluster.Go); err != nil {
		return err
	}
	if err := restored.checkDuration(ctx, "retry"); err != nil {
		return fmt.Errorf("pending retry on Go takeover: %w", err)
	}
	after, err := original.checkShortenedExpiry(ctx, true)
	if err != nil {
		return err
	}
	if !proto.Equal(before, after) {
		return fmt.Errorf("shortened timeout changed across takeover: %v -> %v", before, after)
	}
	_, err = restored.checkShortenedExpiry(ctx, true)
	return err
}

func (probe *durationProbe) checkShortenedExpiry(ctx context.Context, takeover bool) (*historypb.HistoryEvent, error) {
	expiration := probe.expirationProbe
	expiration.budget = probe.updated
	if err := expiration.checkExpired(ctx, takeover); err != nil {
		return nil, fmt.Errorf("%s delivery takeover=%t: %w", probe.label, takeover, err)
	}
	events, err := probe.history(ctx, probe.runID)
	if err != nil {
		return nil, err
	}
	if len(events) != 7 || events[4].GetActivityTaskScheduledEventAttributes().GetScheduleToCloseTimeout().AsDuration() != probe.budget {
		return nil, fmt.Errorf("%s: original schedule changed: %v", probe.label, events)
	}
	terminal := events[5]
	delivered := terminal.GetEventTime().AsTime()
	deadline := probe.first.Add(probe.updated)
	if delivered.After(deadline.Add(15*time.Second)) || !delivered.Before(probe.retry) {
		return nil, fmt.Errorf("%s: timeout at %v, shortened deadline %v, admitted retry %v", probe.label, delivered, deadline, probe.retry)
	}
	return terminal, nil
}
