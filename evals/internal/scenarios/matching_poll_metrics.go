package scenarios

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/common/expfmt"
	wf "go.temporal.io/api/workflowservice/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func MatchingPollMetrics(impl string) Scenario {
	return Scenario{Name: "matching_polls", Run: func(ctx context.Context, env *Env) error {
		if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("SQL_HOST") != "127.0.0.1" {
			return fmt.Errorf("poll metrics require isolated Actions storage")
		}
		measured, err := setupNamespace(ctx, env.Cluster, "metrics-"+uuid.NewString(), false)
		if err != nil {
			return err
		}
		defer measured.Close()
		client, err := newPollClient(measured.Namespace, "pollmetrics")
		if err != nil {
			return err
		}
		defer client.conn.Close()
		ns, err := client.service.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: client.namespace})
		if err != nil {
			return err
		}
		conn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		for _, kind := range polledTypes {
			probe := pollProbe{matching.NewMatchingServiceClient(conn), client.namespace, ns.GetNamespaceInfo().GetId(), client.queue(), kind}
			bounded, cancel := context.WithTimeout(ctx, 2500*time.Millisecond)
			err := probe.poll(bounded, uuid.NewString(), "empty")
			cancel()
			if err != nil {
				return fmt.Errorf("empty %s: %w", kind, err)
			}
		}
		if err := client.checkPollMetrics(ctx, impl, 0); err != nil {
			return err
		}
		if err := client.round(ctx, uuid.NewString()); err != nil {
			return err
		}
		return client.checkPollMetrics(ctx, impl, 1)
	}}
}

func (c *pollClient) checkPollMetrics(ctx context.Context, impl string, delivered int) error {
	var snapshot []byte
	err := eventually(ctx, 15*time.Second, func() error {
		series, err := c.pollSeries(ctx, delivered)
		if err != nil {
			return err
		}
		snapshot, err = json.MarshalIndent(series, "", "  ")
		return err
	})
	if err != nil {
		return err
	}
	path := func(service string) string {
		return filepath.Join(os.Getenv("RESULTS"), fmt.Sprintf("poll-metrics-%s-%d.json", service, delivered))
	}
	if err := os.WriteFile(path(impl), snapshot, 0644); err != nil {
		return err
	}
	if impl == "go" {
		return nil
	}
	want, err := os.ReadFile(path("go"))
	if err != nil {
		return err
	}
	if !bytes.Equal(want, snapshot) {
		return fmt.Errorf("poll metrics after %d deliveries per type: Go %s, %s %s", delivered, want, impl, snapshot)
	}
	return nil
}

// Require positive observations on the baseline too. Compare timer sample counts
// and labels across implementations, leaving elapsed time out of the comparison.
func (c *pollClient) pollSeries(ctx context.Context, delivered int) (map[string]float64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://127.0.0.1:9097/metrics", nil)
	if err != nil {
		return nil, err
	}
	resp, err := (&http.Client{Timeout: 3 * time.Second}).Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("Matching metrics status %d", resp.StatusCode)
	}
	var parser expfmt.TextParser
	families, err := parser.TextToMetricFamilies(resp.Body)
	if err != nil {
		return nil, err
	}
	series := make(map[string]float64)
	totals, want := make(map[string]float64), make(map[string]float64)
	for _, kind := range polledTypes {
		prefix := kind.String() + "/"
		for _, name := range []string{"service_requests", "service_latency", "service_latency_nouserlatency"} {
			want[prefix+name] = float64(1 + delivered)
		}
		want[prefix+"poll_timeouts"] = 1
		want[prefix+"poll_latency/timeout"] = 1
		if delivered > 0 {
			want[prefix+"poll_success"] = 1
			want[prefix+"poll_latency/dispatch"] = 1
		}
	}
	for _, name := range []string{"service_requests", "service_latency", "service_latency_nouserlatency", "service_errors", "poll_timeouts", "poll_success", "poll_latency"} {
		for _, sample := range families[name].GetMetric() {
			tags := make(map[string]string)
			var labels []string
			for _, label := range sample.GetLabel() {
				key, value := label.GetName(), label.GetValue()
				tags[key] = value
				if key != "namespace" && value != "" {
					labels = append(labels, key+"="+value)
				}
			}
			if tags["namespace"] != strings.ReplaceAll(c.namespace, "-", "_") {
				continue
			}
			kind := tags["task_type"]
			if strings.HasPrefix(name, "service_") {
				switch tags["operation"] {
				case "PollActivityTaskQueue":
					kind = "Activity"
				case "PollWorkflowTaskQueue":
					kind = "Workflow"
				default:
					continue
				}
			} else if tags["taskqueue"] != c.name {
				continue
			}
			key := kind + "/" + name
			if name == "poll_latency" {
				key += "/" + tags["poll_result"]
			}
			value := sample.GetCounter().GetValue()
			if strings.Contains(name, "latency") {
				if len(sample.GetHistogram().GetBucket()) == 0 {
					return nil, fmt.Errorf("missing histogram buckets for %s %v", name, tags)
				}
				value = float64(sample.GetHistogram().GetSampleCount())
			}
			slices.Sort(labels)
			series[name+"{"+strings.Join(labels, ",")+"}"] += value
			totals[key] += value
		}
	}
	if !maps.Equal(totals, want) {
		return nil, fmt.Errorf("poll totals %v, want %v, series %v", totals, want, series)
	}
	return series, nil
}
