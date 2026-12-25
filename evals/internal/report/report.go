// Package report defines the machine-readable eval result and the comparison of two results.
package report

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"slices"
	"strings"
	"time"
)

const (
	Passed = "passed"
	Failed = "failed"
)

type Result struct {
	Driver        *ApplicationDriver `json:"application_driver,omitempty"`
	Application   *ApplicationWorker `json:"application_worker,omitempty"`
	SchemaVersion int                `json:"schema_version"`
	Label         string             `json:"label"`
	Commit        string             `json:"commit,omitempty"`
	StartedAt     time.Time          `json:"started_at"`
	DurationMS    float64            `json:"duration_ms"`
	Status        string             `json:"status"`
	Services      map[string]Service `json:"services"`
	// Error is set if the cluster itself failed to start, stay up or stop cleanly.
	Error     string     `json:"error,omitempty"`
	Scenarios []Scenario `json:"scenarios"`
}

type VisibilityProbe struct {
	Pattern   string `json:"pattern"`
	Outcomes  string `json:"outcomes"`
	ElapsedUS int64  `json:"elapsed_us"`
}

type VisibilityTiming struct {
	ListCalls      int               `json:"list_calls"`
	ListThrottles  int               `json:"list_throttles"`
	CountCalls     int               `json:"count_calls"`
	CountThrottles int               `json:"count_throttles"`
	Polls          int               `json:"polls"`
	Probes         []VisibilityProbe `json:"probes"`
	SleepUS        int64             `json:"sleep_us"`
	RPCUS          int64             `json:"rpc_us"`
	Calls          int               `json:"calls"`
	Throttles      int               `json:"throttles"`
}

type ApplicationDriver struct {
	Visibility VisibilityTiming `json:"visibility"`
	PID        int              `json:"pid"`
	Executable string           `json:"executable"`
	Identity   string           `json:"identity"`
	Runs       int              `json:"runs"`
	Signals    int              `json:"signals"`
}

type ApplicationWorker struct {
	PID           int    `json:"pid"`
	Executable    string `json:"executable"`
	Identity      string `json:"identity"`
	WorkflowTasks int    `json:"workflow_tasks"`
	ActivityTasks int    `json:"activity_tasks"`
}

type Service struct {
	Executable     string `json:"executable,omitempty"`
	Impl           string `json:"impl"`
	PID            int    `json:"pid,omitempty"`
	ReplacementPID int    `json:"replacement_pid,omitempty"`
	BatchOwner     string `json:"batch_owner,omitempty"`
}

type Scenario struct {
	Name        string    `json:"name"`
	Status      string    `json:"status"`
	Error       string    `json:"error,omitempty"`
	LatenciesMS []float64 `json:"latencies_ms"`
	P50MS       float64   `json:"p50_ms"`
	P95MS       float64   `json:"p95_ms"`
	MaxMS       float64   `json:"max_ms"`
}

// NewScenario summarizes the latencies of the successful iterations.
func NewScenario(name string, latencies []time.Duration, err error) Scenario {
	s := Scenario{Name: name, Status: Passed, LatenciesMS: []float64{}}
	for _, latency := range latencies {
		s.LatenciesMS = append(s.LatenciesMS, Milliseconds(latency))
	}
	if err != nil {
		s.Status = Failed
		s.Error = err.Error()
	}
	if len(latencies) > 0 {
		sorted := slices.Sorted(slices.Values(s.LatenciesMS))
		s.P50MS = percentile(sorted, 0.50)
		s.P95MS = percentile(sorted, 0.95)
		s.MaxMS = sorted[len(sorted)-1]
	}
	return s
}

func Milliseconds(d time.Duration) float64 {
	return math.Round(float64(d.Microseconds())/10) / 100
}

// percentile uses the nearest-rank method.
func percentile(sorted []float64, p float64) float64 {
	return sorted[max(int(math.Ceil(p*float64(len(sorted))))-1, 0)]
}

func (r *Result) Write(path string) error {
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o644)
}

func Read(path string) (*Result, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	r := &Result{}
	if err := json.Unmarshal(data, r); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return r, nil
}

// Compare renders a Markdown comparison. ok is false unless both runs passed with the same
// scenarios. Latency differences are reported but never fail the comparison.
func Compare(baseline, candidate *Result) (markdown string, ok bool) {
	var b strings.Builder
	ok = true
	fmt.Fprintf(&b, "## Evals: %s vs %s\n\n", baseline.Label, candidate.Label)
	b.WriteString("| Run | Status | Services | Duration |\n|---|---|---|---|\n")
	for _, r := range []*Result{baseline, candidate} {
		var services []string
		for name, service := range r.Services {
			services = append(services, name+"="+service.Impl)
		}
		slices.Sort(services)
		fmt.Fprintf(&b, "| %s | %s | %s | %.1f s |\n", r.Label, r.Status, strings.Join(services, " "), r.DurationMS/1000)
		if r.Status != Passed {
			ok = false
		}
	}

	b.WriteString("\n| Scenario | Baseline | Candidate | Baseline p50/p95 ms | Candidate p50/p95 ms | p50 ratio |\n|---|---|---|---|---|---|\n")
	candidates := map[string]Scenario{}
	names := []string{}
	for _, s := range candidate.Scenarios {
		candidates[s.Name] = s
	}
	baselines := map[string]Scenario{}
	for _, s := range baseline.Scenarios {
		baselines[s.Name] = s
		names = append(names, s.Name)
	}
	for _, s := range candidate.Scenarios {
		if _, found := baselines[s.Name]; !found {
			names = append(names, s.Name)
		}
	}
	if len(names) == 0 {
		ok = false
	}
	for _, name := range names {
		base, cand := baselines[name], candidates[name]
		if base.Status != Passed || cand.Status != Passed {
			ok = false
		}
		ratio := "-"
		if base.P50MS > 0 && cand.P50MS > 0 {
			ratio = fmt.Sprintf("%.2f", cand.P50MS/base.P50MS)
		}
		fmt.Fprintf(&b, "| %s | %s | %s | %s | %s | %s |\n",
			name, statusOf(base), statusOf(cand), latencyOf(base), latencyOf(cand), ratio)
	}

	for _, r := range []*Result{baseline, candidate} {
		if r.Error != "" {
			fmt.Fprintf(&b, "\n%s error: `%s`\n", r.Label, oneLine(r.Error))
		}
		for _, s := range r.Scenarios {
			if s.Error != "" {
				fmt.Fprintf(&b, "\n%s %s: `%s`\n", r.Label, s.Name, oneLine(s.Error))
			}
		}
	}
	return b.String(), ok
}

func statusOf(s Scenario) string {
	if s.Status == "" {
		return "missing"
	}
	return s.Status
}

func latencyOf(s Scenario) string {
	if len(s.LatenciesMS) == 0 {
		return "-"
	}
	return fmt.Sprintf("%.1f / %.1f", s.P50MS, s.P95MS)
}

func oneLine(s string) string {
	return strings.ReplaceAll(strings.Join(strings.Fields(s), " "), "`", "'")
}
