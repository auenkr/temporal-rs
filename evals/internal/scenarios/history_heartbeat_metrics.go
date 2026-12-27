package scenarios

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/prometheus/common/expfmt"
)

func verifyHeartbeatMetrics(ctx context.Context) error {
	const prefix = "workflow_heartbeat_notification_"
	want := map[string]float64{"stage/start": 14, "stage/complete": 14}
	for _, event := range []string{"ActivityTaskCompleted", "ChildWorkflowExecutionCompleted", "TimerFired"} {
		want[event+"/buffered_input"] = 2
		want[event+"/estimated_first_buffered_input"] = 2
		want[event+"/dispatch_latency"] = 1
		want[event+"/results/outcome_accepted"] = 1
		want[event+"/results/whn_not_supported"] = 1
	}
	want["UpdateAdmitted/buffered_input"] = 8
	want["UpdateAdmitted/estimated_first_buffered_input"] = 2
	want["UpdateAdmitted/dispatch_latency"] = 2
	want["UpdateAdmitted/results/outcome_accepted"] = 2
	client := http.Client{Timeout: 3 * time.Second}
	err := eventually(ctx, 20*time.Second, func() error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://127.0.0.1:9097/metrics", nil)
		if err != nil {
			return err
		}
		response, err := client.Do(req)
		if err != nil {
			return err
		}
		defer response.Body.Close()
		if response.StatusCode != http.StatusOK {
			return fmt.Errorf("History metrics status %d", response.StatusCode)
		}
		var parser expfmt.TextParser
		families, err := parser.TextToMetricFamilies(response.Body)
		if err != nil {
			return fmt.Errorf("cannot parse History metrics")
		}
		got := make(map[string]float64)
		for family, samples := range families {
			name, ok := strings.CutPrefix(family, prefix)
			if !ok {
				continue
			}
			for _, sample := range samples.GetMetric() {
				labels := make(map[string]string)
				for _, pair := range sample.GetLabel() {
					labels[pair.GetName()] = pair.GetValue()
				}
				if name == "dispatch_inflight" {
					delete(labels, "service_name")
					if len(labels) != 1 || (labels["stage"] != "start" && labels["stage"] != "complete") {
						return fmt.Errorf("unexpected inflight labels")
					}
					got["stage/"+labels["stage"]] += sample.GetCounter().GetValue()
					continue
				}
				if labels["namespace"] != "whn_enabled" {
					continue
				}
				event := labels["event_type"]
				if _, tracked := want[event+"/buffered_input"]; !tracked {
					continue
				}
				key := event + "/" + name
				switch name {
				case "buffered_input", "estimated_first_buffered_input":
					if labels["operation"] != "WorkflowContext" {
						return fmt.Errorf("wrong input operation for %s", event)
					}
				case "dispatch_latency":
					got[key] += float64(sample.GetHistogram().GetSampleCount())
					continue
				case "results":
					key += "/" + labels["result"]
					if _, ok := want[key]; !ok {
						return fmt.Errorf("unexpected result for %s", event)
					}
				default:
					continue
				}
				got[key] += sample.GetCounter().GetValue()
			}
		}
		for key, expected := range want {
			if got[key] != expected {
				return fmt.Errorf("heartbeat %s got %g want %g", key, got[key], expected)
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	fmt.Println("metrics=UpdateAdmitted buffered=8 duplicates=0 first=2 accepted=2 latency=2")
	for _, event := range []string{"ActivityTaskCompleted", "ChildWorkflowExecutionCompleted", "TimerFired"} {
		fmt.Printf("metrics=%s buffered=2 first=2 accepted=1 unsupported=1 latency=1\n", event)
	}
	fmt.Println("metrics=inflight start=14 complete=14")
	return nil
}
