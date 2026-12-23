package report

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func result(label string, scenarios ...Scenario) *Result {
	r := &Result{Label: label, Status: Passed, Scenarios: scenarios}
	for _, s := range scenarios {
		if s.Status != Passed {
			r.Status = Failed
		}
	}
	return r
}

func TestScenarioPercentiles(t *testing.T) {
	var latencies []time.Duration
	for i := 20; i >= 1; i-- {
		latencies = append(latencies, time.Duration(i)*time.Millisecond)
	}
	s := NewScenario("s", latencies, nil)
	if s.P50MS != 10 || s.P95MS != 19 || s.MaxMS != 20 {
		t.Fatalf("p50=%v p95=%v max=%v", s.P50MS, s.P95MS, s.MaxMS)
	}
}

func TestCompare(t *testing.T) {
	fast := NewScenario("signal", []time.Duration{10 * time.Millisecond}, nil)
	slow := NewScenario("signal", []time.Duration{20 * time.Millisecond}, nil)
	broken := NewScenario("signal", nil, errors.New("boom"))

	if out, ok := Compare(result("a", fast), result("b", slow)); !ok || !strings.Contains(out, "2.00") {
		t.Fatalf("ok=%v\n%s", ok, out)
	}
	if out, ok := Compare(result("a", fast), result("b", broken)); ok || !strings.Contains(out, "boom") {
		t.Fatalf("a failed scenario must fail the comparison\n%s", out)
	}
	if out, ok := Compare(result("a", fast), result("b")); ok || !strings.Contains(out, "missing") {
		t.Fatalf("a missing scenario must fail the comparison\n%s", out)
	}
	if _, ok := Compare(result("a"), result("b")); ok {
		t.Fatal("comparing nothing must fail")
	}
}
