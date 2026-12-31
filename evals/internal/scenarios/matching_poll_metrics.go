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

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	wf "go.temporal.io/api/workflowservice/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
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
		if err := client.checkPollMetrics(ctx, impl, 1); err != nil {
			return err
		}
		host := matching.NewMatchingServiceClient(conn)
		nsID := ns.GetNamespaceInfo().GetId()
		for _, kind := range polledTypes {
			bad := client.queue()
			bad.Name = "/_sys/" + client.name + "/invalid"
			probe := pollProbe{host, client.namespace, nsID, bad, kind}
			bounded, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := probe.poll(bounded, uuid.NewString(), "invalid")
			cancel()
			if status.Code(err) != codes.InvalidArgument {
				return fmt.Errorf("invalid %s queue returned %v", kind, err)
			}
		}
		if err := client.checkPollMetrics(ctx, impl, 2); err != nil {
			return err
		}
		if err := client.forwardedRound(ctx, host, nsID); err != nil {
			return err
		}
		return client.checkPollMetrics(ctx, impl, 3)
	}}
}

func drainingPollRoot() bool {
	return os.Getenv("EVALS_SCENARIO") == "matching_eviction" && os.Getenv("MATCHING_POLL_METRICS") == "true"
}

func pollMetricsEndpoint(role string) string {
	if (role == "child") != drainingPollRoot() {
		return "http://127.0.0.1:9098/metrics"
	}
	return "http://127.0.0.1:9097/metrics"
}

type drainingPoll struct {
	root, child pollProbe
	identity    string
	result      <-chan error
}

func (c *pollClient) drainPollPeer(ctx context.Context, peer *cluster.Cluster, root, child matching.MatchingServiceClient, ns string, drainStart *time.Time) ([]drainingPoll, error) {
	bounded, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	var polls []drainingPoll
	for _, kind := range polledTypes {
		p := drainingPoll{
			root:     pollProbe{root, c.namespace, ns, c.queue(), kind},
			child:    pollProbe{child, c.namespace, ns, c.queue(), kind},
			identity: uuid.NewString(),
		}
		p.child.queue.Name = "/_sys/" + c.name + "/1"
		var err error
		p.result, err = p.child.start(bounded, uuid.NewString(), p.identity)
		if err != nil {
			return nil, err
		}
		if err := forwardedRegistration(bounded, p.root, p.identity, 5); err != nil {
			return nil, err
		}
		polls = append(polls, p)
	}
	for _, p := range polls {
		select {
		case err := <-p.result:
			return nil, fmt.Errorf("%s ended before SIGTERM: %v", p.root.kind, err)
		default:
		}
	}
	*drainStart = time.Now()
	if err := peer.StopService("matching"); err != nil {
		return nil, err
	}
	for _, p := range polls {
		if drainingPollRoot() {
			// An empty parent response leaves the original child poll waiting
			// locally. Require exactly one live waiter before releasing it.
			select {
			case err := <-p.result:
				return nil, fmt.Errorf("%s child ended on root drain: %v", p.root.kind, err)
			default:
			}
			if err := p.child.shutdown(bounded, p.identity, 1); err != nil {
				return nil, fmt.Errorf("%s surviving child: %w", p.root.kind, err)
			}
		}
		if err := awaitEmptyPoll(p.result); err != nil {
			return nil, fmt.Errorf("%s SIGTERM receipt: %w", p.root.kind, err)
		}
	}
	if deadline, _ := bounded.Deadline(); time.Until(deadline) < 5*time.Second {
		return nil, fmt.Errorf("peer drain overlapped the natural poll deadline")
	}
	return polls, nil
}

// Confirm both registrations before ending the poll. A locally empty child
// response alone cannot establish that the root ever received the request.
func endForwardedPoll(ctx context.Context, root, child pollProbe, count int, explicit bool) error {
	limit := 5 * time.Second
	if explicit {
		limit = 30 * time.Second
	}
	bounded, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	id, worker := uuid.NewString(), uuid.NewString()
	start := time.Now()
	result, err := child.start(bounded, id, worker)
	if err != nil {
		return err
	}
	if err := forwardedRegistration(bounded, root, worker, count); err != nil {
		return err
	}
	select {
	case err := <-result:
		return fmt.Errorf("poll ended before registration check: %v", err)
	default:
	}
	if explicit {
		_, err := child.service.CancelOutstandingPoll(bounded, &matching.CancelOutstandingPollRequest{
			NamespaceId: child.ns, TaskQueue: child.queue, TaskQueueType: child.kind, PollerId: id,
		})
		if err != nil {
			return err
		}
		return awaitEmptyPoll(result)
	}
	select {
	case err := <-result:
		elapsed := time.Since(start)
		if err != nil || elapsed < limit-1400*time.Millisecond || elapsed > limit-300*time.Millisecond {
			return fmt.Errorf("forwarded timeout after %s: %v", elapsed, err)
		}
		return nil
	case <-bounded.Done():
		return bounded.Err()
	}
}

func (client *pollClient) forwardedRound(ctx context.Context, host matching.MatchingServiceClient, nsID string) error {
	// Writes still go to the root. Address child 1 explicitly so the
	// matcher must forward each poll to receive the task.
	child := client.queue()
	child.Name = "/_sys/" + client.name + "/1"
	bounded, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	var runID string
	return client.roundWithPolls(bounded, uuid.NewString(),
		func() (*wf.PollWorkflowTaskQueueResponse, error) {
			task, err := host.PollWorkflowTaskQueue(bounded, &matching.PollWorkflowTaskQueueRequest{
				NamespaceId: nsID, PollerId: uuid.NewString(),
				PollRequest: &wf.PollWorkflowTaskQueueRequest{Namespace: client.namespace, TaskQueue: child, Identity: "forward"},
			})
			runID = task.GetWorkflowExecution().GetRunId()
			if err == nil && (runID == "" || task.GetAttempt() != 1 || task.GetStartedEventId() != 3 || len(task.GetTaskToken()) == 0) {
				return nil, fmt.Errorf("invalid workflow receipt run=%q attempt=%d started=%d", runID, task.GetAttempt(), task.GetStartedEventId())
			}
			return &wf.PollWorkflowTaskQueueResponse{TaskToken: task.GetTaskToken(), WorkflowExecution: task.GetWorkflowExecution()}, err
		},
		func() (*wf.PollActivityTaskQueueResponse, error) {
			task, err := host.PollActivityTaskQueue(bounded, &matching.PollActivityTaskQueueRequest{
				NamespaceId: nsID, PollerId: uuid.NewString(),
				PollRequest: &wf.PollActivityTaskQueueRequest{Namespace: client.namespace, TaskQueue: child, Identity: "forward"},
			})
			if err == nil && (task.GetWorkflowExecution().GetRunId() != runID || task.GetAttempt() != 1 || task.GetActivityId() != "activity" || len(task.GetTaskToken()) == 0) {
				return nil, fmt.Errorf("invalid activity receipt run=%q attempt=%d id=%q", task.GetWorkflowExecution().GetRunId(), task.GetAttempt(), task.GetActivityId())
			}
			return &wf.PollActivityTaskQueueResponse{WorkflowExecution: task.GetWorkflowExecution()}, err
		})
}

func (c *pollClient) checkPollMetrics(ctx context.Context, impl string, phase int) error {
	return c.comparePollMetrics(ctx, impl, "go", "", phase)
}

func (c *pollClient) comparePollMetrics(ctx context.Context, impl, baseline, role string, phase int) error {
	var snapshot []byte
	err := eventually(ctx, 15*time.Second, func() error {
		series, err := c.pollSeries(ctx, phase, role)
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
		if role != "" {
			if trial := os.Getenv("MATCHING_RECONNECT_TRIAL"); trial != "" {
				service += "-trial" + trial
			}
			return filepath.Join(os.Getenv("RESULTS"), fmt.Sprintf("poll-metrics-%s-%s-%d.json", service, role, phase))
		}
		return filepath.Join(os.Getenv("RESULTS"), fmt.Sprintf("poll-metrics-%s-%d.json", service, phase))
	}
	if err := os.WriteFile(path(impl), snapshot, 0644); err != nil {
		return err
	}
	if impl == baseline {
		return nil
	}
	want, err := os.ReadFile(path(baseline))
	if err != nil {
		return err
	}
	if !bytes.Equal(want, snapshot) {
		return fmt.Errorf("poll metrics phase %d: Go %s, %s %s", phase, want, impl, snapshot)
	}
	return nil
}

func scrapePollMetrics(ctx context.Context, role string) (map[string]*dto.MetricFamily, error) {
	endpoint := pollMetricsEndpoint(role)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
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
	return parser.TextToMetricFamilies(resp.Body)
}

// The resolver can report the new root while the child's cached connection
// is still backing off. Only the child fetches user data in this namespace.
func (c *pollClient) checkRootConnection(ctx context.Context) error {
	families, err := scrapePollMetrics(ctx, "root")
	if err != nil {
		return err
	}
	for _, sample := range families["service_requests"].GetMetric() {
		var namespace, operation string
		for _, label := range sample.GetLabel() {
			switch label.GetName() {
			case "namespace":
				namespace = label.GetValue()
			case "operation":
				operation = label.GetValue()
			}
		}
		if namespace == strings.ReplaceAll(c.namespace, "-", "_") && operation == "GetTaskQueueUserData" && sample.GetCounter().GetValue() > 0 {
			fmt.Println("replacement root received child user data request", namespace)
			return nil
		}
	}
	return fmt.Errorf("no child user data request reached the replacement root for %s", c.namespace)
}

// Require positive observations on the baseline too. Compare timer sample counts
// and labels across implementations, leaving elapsed time out of the comparison.
func (c *pollClient) pollSeries(ctx context.Context, phase int, role string) (map[string]float64, error) {
	families, err := scrapePollMetrics(ctx, role)
	if err != nil {
		return nil, err
	}
	series := make(map[string]float64)
	totals, want := make(map[string]float64), make(map[string]float64)
	// Empty, successful, invalid, then child and parent RPCs.
	requests := float64(phase + 1)
	replaced := role != "" && phase == 5 && (role == "root") == drainingPollRoot()
	if role == "" {
		requests = []float64{1, 2, 3, 5}[phase]
	} else if replaced {
		requests = 1
	}
	for _, kind := range polledTypes {
		prefix := kind.String() + "/"
		for _, name := range []string{"service_requests", "service_latency", "service_latency_nouserlatency"} {
			want[prefix+name] = requests
		}
		if role != "" {
			// Timeout, cancellation and graceful drain each precede a delivery.
			// The replacement process starts with fresh counters.
			if replaced {
				if role == "child" {
					want[prefix+"poll_latency/dispatch/true"] = 1
				} else {
					want[prefix+"forwarded_per_tl"] = 1
					want["forwarded"]++
					want[prefix+"poll_success"] = 1
					want[prefix+"local_to_remote_matches"] = 1
				}
				continue
			}
			ended, delivered := float64(phase/2+1), float64((phase+1)/2)
			want[prefix+"poll_timeouts"] = ended
			if role == "child" {
				want[prefix+"poll_latency/timeout/false"] = ended
				if delivered > 0 {
					want[prefix+"poll_latency/dispatch/true"] = delivered
				}
			} else {
				want[prefix+"forwarded_per_tl"] = requests
				want["forwarded"] += requests
				if delivered > 0 {
					want[prefix+"poll_success"] = delivered
					want[prefix+"local_to_remote_matches"] = delivered
				}
			}
			continue
		}
		want[prefix+"poll_timeouts"] = 1
		want[prefix+"poll_latency/timeout/false"] = 1
		if phase >= 1 {
			want[prefix+"poll_success"] = 1
			want[prefix+"poll_latency/dispatch/false"] = 1
		}
		if phase >= 2 {
			want[prefix+"service_error_with_type"] = 1
		}
		if phase >= 3 {
			want[prefix+"poll_success"]++
			want[prefix+"poll_latency/dispatch/true"] = 1
			want[prefix+"forwarded_per_tl"] = 1
			want[prefix+"local_to_remote_matches"] = 1
			want["forwarded"]++
		}
	}
	for _, name := range []string{
		"service_requests", "service_latency", "service_latency_nouserlatency", "service_errors", "service_error_with_type",
		"poll_timeouts", "poll_success", "poll_latency", "forwarded", "forwarded_per_tl", "local_to_remote_matches",
	} {
		for _, sample := range families[name].GetMetric() {
			tags := make(map[string]string)
			var labels []string
			for _, label := range sample.GetLabel() {
				key, value := label.GetName(), label.GetValue()
				tags[key] = value
				if key == "taskqueue" && value == c.name && role != "" {
					value = "pollmetrics"
				}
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
			} else if name != "forwarded" && tags["taskqueue"] != c.name {
				continue
			}
			key := kind + "/" + name
			if name == "forwarded" {
				key = name
			}
			if name == "poll_latency" {
				key += "/" + tags["poll_result"] + "/" + tags["forwarded"]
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
