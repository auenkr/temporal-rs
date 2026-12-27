package scenarios

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/prometheus/common/expfmt"
)

func verifyHeartbeatMetrics(ctx context.Context, recheck, report bool) error {
	const prefix = "workflow_heartbeat_notification_"
	want := map[string]float64{"stage/start": 14, "stage/complete": 14}
	const signal = "WorkflowExecutionSignaled"
	want[signal+"/buffered_input"] = 28
	want[signal+"/estimated_first_buffered_input"] = 12
	want[signal+"/dispatch_latency"] = 9
	want[signal+"/results/outcome_accepted"] = 6
	want[signal+"/results/whn_not_supported"] = 3
	want[signal+"/results/fault"] = 3
	want["disabled/"+signal+"/buffered_input"] = 4
	want["disabled/"+signal+"/estimated_first_buffered_input"] = 2
	if recheck {
		want["recheck/"+signal+"/buffered_input"] = 2
		want["recheck/"+signal+"/estimated_first_buffered_input"] = 1
	}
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
			switch name {
			case "buffered_input", "estimated_first_buffered_input", "dispatch_latency", "results", "dispatch_inflight":
			default:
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
				namespace := labels["namespace"]
				if namespace != "" && !strings.HasPrefix(namespace, "whn_") {
					continue
				}
				event := labels["event_type"]
				switch event {
				case signal, "UpdateAdmitted", "ActivityTaskCompleted", "ChildWorkflowExecutionCompleted", "TimerFired":
				default:
					return fmt.Errorf("unexpected or missing event label on %s", name)
				}
				key := event + "/" + name
				switch namespace {
				case "whn_enabled":
				case "whn_disabled", "whn_recheck":
					key = strings.TrimPrefix(namespace, "whn_") + "/" + key
					if _, allowed := want[key]; !allowed {
						return fmt.Errorf("unexpected suppressed series %s", key)
					}
				default:
					return fmt.Errorf("unexpected or missing namespace on %s", name)
				}
				switch name {
				case "buffered_input", "estimated_first_buffered_input":
					if labels["operation"] != "WorkflowContext" {
						return fmt.Errorf("wrong input operation for %s", event)
					}
				case "dispatch_latency":
					got[key] += float64(sample.GetHistogram().GetSampleCount())
					continue
				case "results":
					result := labels["result"]
					if event == signal && (result == "dispatch_error" || result == "dispatch_timeout") {
						key += "/fault"
					} else if result == "outcome_accepted" || result == "whn_not_supported" {
						key += "/" + result
					} else {
						return fmt.Errorf("unexpected result label for %s", event)
					}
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
	if err != nil || !report {
		return err
	}
	if recheck {
		fmt.Println("metrics=recheck buffered=2 first=1 results=0 latency=0 inflight_delta=0")
	}
	fmt.Println("metrics=UpdateAdmitted buffered=8 duplicates=0 first=2 accepted=2 latency=2")
	for _, event := range []string{"ActivityTaskCompleted", "ChildWorkflowExecutionCompleted", "TimerFired"} {
		fmt.Printf("metrics=%s buffered=2 first=2 accepted=1 unsupported=1 latency=1\n", event)
	}
	fmt.Println("metrics=inflight start=14 complete=14")
	fmt.Println("metrics=signals enabled=28 first=12 disabled=4 disabled_first=2 unexpected=0")
	return nil
}
