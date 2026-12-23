package main

import (
	"context"
	"fmt"
	"math"
	"runtime"
	"time"

	"go.temporal.io/server/common/clock"
	"go.temporal.io/server/common/quotas"
	"go.temporal.io/server/common/quotas/calculator"
	"golang.org/x/time/rate"
)

func floatBits(f float64) string { return fmt.Sprint(math.Float64bits(f)) }

type members int

func (m members) AvailableMemberCount() int { return int(m) }

// quota covers the rules that turn configured limits into the rate and burst of a limiter.
func (c *cases) quota() {
	value := func() float64 {
		return pick(c, 0, 1, 0.3, c.Float64(), c.Float64()*100, c.Float64()*1e6, -c.Float64(),
			math.NaN(), math.Inf(1), math.Inf(-1), math.MaxFloat64, 1e300, 9.3e18)
	}
	limit, ratio, operator := value(), value(), value()
	get := func(f float64) func() float64 { return func() float64 { return f } }
	shared := quotas.NewDefaultRateBurst(get(limit), get(ratio))
	all := []quotas.RateBurst{
		shared,
		quotas.NewDefaultIncomingRateBurst(get(limit)),
		quotas.NewDefaultOutgoingRateBurst(get(limit)),
		quotas.NewNamespaceRateBurst("ns",
			func(string) float64 { return limit }, func(string) float64 { return ratio }),
		quotas.NewOperatorRateBurst(shared, get(operator)),
	}
	var out []any
	for _, r := range all {
		// Which NaN it is has no meaning.
		rate := "NaN"
		if !math.IsNaN(r.Rate()) {
			rate = floatBits(r.Rate())
		}
		out = append(out, []any{rate, r.Burst()})
	}

	count := pick(c, -1, 0, 1, 2, 3, 1+c.IntN(100))
	instance := pick(c, 0, -1, c.IntN(1000), c.Int())
	global := pick(c, 0, -1, c.IntN(1000), c.Int())
	quota := calculator.ClusterAwareQuotaCalculator{
		PerInstanceQuota: func() int { return instance },
		GlobalQuota:      func() int { return global },
	}
	if count >= 0 {
		quota.MemberCounter = members(count)
	}
	c.emit("quota", []any{floatBits(limit), floatBits(ratio), floatBits(operator), count, instance, global},
		[]any{out, floatBits(quota.GetQuota())})
}

// limiters builds random trees of rate limiters. The order in which it creates them numbers them.
type limiters struct {
	// all can be asked for their tokens.
	all []quotas.RateLimiter
	// single are those with a limit that can be set.
	single []*quotas.RateLimiterImpl
}

// Rates of at least one token in 1000 s fill every bucket in the time between the cases and the
// real time, so that the use of the real time by SetRateBurst does not show.
func (c *cases) rate() float64 {
	return pick(c, 0, 1, 0.001, 1000, 0.1+c.Float64(), 0.1+c.Float64()*20, float64(rate.Inf))
}

// limiter describes a limiter, by the name of its kind and arguments.
func (c *cases) limiter(depth int) []any {
	if depth == 0 || c.chance(3) {
		return []any{"single", floatBits(c.rate()), c.IntN(12)}
	}
	return []any{"multi", c.list(1+c.IntN(3), func() any { return c.limiter(depth - 1) })}
}

func (c *cases) requestLimiter(depth int) []any {
	if depth == 0 {
		return []any{"for_requests", c.limiter(1)}
	}
	next := func() any { return c.requestLimiter(depth - 1) }
	switch c.IntN(7) {
	case 0:
		return []any{"for_requests", c.limiter(2)}
	case 1:
		return []any{"unlimited"}
	case 2:
		// API c has no limit.
		return []any{"routing", c.list(2, next)}
	case 3:
		return []any{"multi_request", c.list(1+c.IntN(3), next)}
	case 4:
		return []any{"per_caller", next()}
	case 5:
		return []any{"shared", floatBits(c.rate()), floatBits(c.Float64() * 3), floatBits(c.Float64())}
	default:
		return []any{"priority", c.list(3, next)}
	}
}

func (c *cases) list(n int, item func() any) []any {
	out := make([]any, n)
	for i := range out {
		out[i] = item()
	}
	return out
}

func number(text any) float64 {
	var b uint64
	fmt.Sscan(text.(string), &b)
	return math.Float64frombits(b)
}

func (l *limiters) build(spec []any) quotas.RateLimiter {
	var out quotas.RateLimiter
	if spec[0] == "single" {
		single := quotas.NewRateLimiter(number(spec[1]), spec[2].(int))
		l.single = append(l.single, single)
		out = single
	} else {
		var parts []quotas.RateLimiter
		for _, part := range spec[1].([]any) {
			parts = append(parts, l.build(part.([]any)))
		}
		out = quotas.NewMultiRateLimiter(parts)
	}
	l.all = append(l.all, out)
	return out
}

func priority(r quotas.Request) int { return int(r.CallerType[0] - '0') }

func (l *limiters) buildForRequests(spec []any) quotas.RequestRateLimiter {
	var parts []quotas.RequestRateLimiter
	switch spec[0] {
	case "routing", "multi_request", "priority":
		for _, part := range spec[1].([]any) {
			parts = append(parts, l.buildForRequests(part.([]any)))
		}
	}
	switch spec[0] {
	case "for_requests":
		return quotas.NewRequestRateLimiterAdapter(l.build(spec[1].([]any)))
	case "unlimited":
		return quotas.NoopRequestRateLimiter
	case "routing":
		return quotas.NewRoutingRateLimiter(
			map[string]quotas.RequestRateLimiter{"a": parts[0], "b": parts[1]})
	case "multi_request":
		return quotas.NewMultiRequestRateLimiter(parts...)
	case "per_caller":
		return quotas.NewNamespaceRequestRateLimiter(func(quotas.Request) quotas.RequestRateLimiter {
			return l.buildForRequests(spec[1].([]any))
		})
	case "shared":
		get := func(i int) func() float64 {
			return func() float64 { return number(spec[i]) }
		}
		return quotas.NewPriorityRateLimiterHelper(
			quotas.NewDefaultRateBurst(get(1), get(2)), get(3), priority, []int{0, 1, 2})
	case "priority":
		return quotas.NewPriorityRateLimiter(priority,
			map[int]quotas.RequestRateLimiter{0: parts[0], 1: parts[1], 2: parts[2]})
	}
	panic(spec[0])
}

// limiterTree runs a sequence of operations on a tree of limiters. After each it reports the delay
// of every reservation and the state of every limiter.
func (c *cases) limiterTree() {
	spec := c.requestLimiter(3)
	var l limiters
	root := l.buildForRequests(spec)
	now := int64(1.7e18)
	var reservations []quotas.Reservation
	var ops, out []any
	for range 1 + c.IntN(20) {
		now += pick(c, 0, c.Int64N(1e8), c.Int64N(1e9), c.Int64N(1e10))
		t := time.Unix(0, now)
		api, caller := pick(c, "a", "b", "c"), pick(c, "x", "y")
		callerType := pick(c, "0", "1", "2")
		n := pick(c, 0, 1, 1, 1, 2, c.IntN(14))
		request := quotas.NewRequest(api, n, caller, callerType, 0, "")
		op := c.IntN(8)
		argument := ""
		var result any
		switch {
		case op < 3:
			result = root.Allow(t, request)
		case op < 6:
			r := root.Reserve(t, request)
			reservations = append(reservations, r)
			result = r.OK()
		case op == 6 && len(reservations) > 0:
			n = c.IntN(len(reservations))
			reservations[n].CancelAt(t)
		case op == 7 && len(l.single) > 0:
			limit := c.rate()
			argument = floatBits(limit)
			// The name of the caller has no use here, so it carries the limiter.
			index := c.IntN(len(l.single))
			caller = fmt.Sprint(index)
			l.single[index].SetRateBurst(limit, n)
			// SetRateBurst leaves the limiter at the real time. Back to the time of the test,
			// otherwise the next change adds the tokens of the real time in between.
			l.single[index].ReserveN(t, 0)
		default:
			op = 8
		}
		ops = append(ops, []any{op, now, api, caller, callerType, n, argument})
		var delays, states []any
		for _, r := range reservations {
			delays = append(delays, int64(r.DelayFrom(t)))
		}
		for _, limiter := range l.all {
			states = append(states, []any{
				floatBits(limiter.Rate()), limiter.Burst(), limiter.TokensAt(t)})
		}
		out = append(out, []any{result, delays, states})
	}
	c.emit("limiter_tree", []any{spec, ops}, out)
}

// limiterWait runs a sequence of steps in which at most one request waits for tokens. The clock is
// far in the future, so that no deadline passes in real time.
func (c *cases) limiterWait() {
	limit, burst := c.rate(), c.IntN(6)
	source := clock.NewEventTimeSource()
	source.Update(time.Unix(4e9, 0))
	limiter := quotas.NewClockedRateLimiter(rate.NewLimiter(rate.Limit(limit), burst), source)
	at := func(t time.Time) []any { return []any{t.Unix(), t.Nanosecond()} }

	var done chan error
	var cancel context.CancelFunc
	n := 0
	var steps, out []any
	for range 1 + c.IntN(20) {
		var deadline any
		status := any("idle")
		step := pick(c, "wait", "wait", "next", "advance", "recycle", "cancel")
		if step == "wait" && done != nil {
			step = "next"
		}
		finish := func(err error) {
			status = "done"
			if err != nil {
				status = err.Error()
			}
			cancel()
			done = nil
		}
		switch step {
		case "wait":
			n = pick(c, 0, 1, 1, 1, c.IntN(8))
			ctx := context.Background()
			ctx, cancel = context.WithCancel(ctx)
			if c.chance(2) {
				t := source.Now().Add(time.Duration(pick(c, 0, -1, 1e9, c.Int64N(1e9), c.Int64N(1e11))))
				deadline = at(t)
				cancelParent := cancel
				var cancelDeadline context.CancelFunc
				ctx, cancelDeadline = context.WithDeadline(ctx, t)
				cancel = func() { cancelDeadline(); cancelParent() }
			}
			result, tokens := make(chan error, 1), n
			done = result
			go func() { result <- limiter.WaitN(ctx, tokens) }()
			for done != nil && source.NumTimers() == 0 {
				select {
				case err := <-done:
					finish(err)
				default:
					runtime.Gosched()
				}
			}
		case "next":
			source.AdvanceNext()
		case "advance":
			source.Advance(time.Duration(pick(c, 1, c.Int64N(1e9), c.Int64N(1e10))))
		case "recycle":
			// Without effect until the request listens, and for more than one token.
			for done != nil && n <= 1 {
				select {
				case err := <-done:
					finish(err)
				default:
					limiter.RecycleToken()
					runtime.Gosched()
				}
			}
			limiter.RecycleToken()
		case "cancel":
			if done != nil {
				cancel()
				<-done
				done = nil
			}
		}
		if done != nil {
			if source.NumTimers() == 0 {
				finish(<-done)
			} else {
				status = "waiting"
			}
		}
		now := source.Now()
		steps = append(steps, []any{step, n, deadline, at(now)})
		out = append(out, []any{status, limiter.TokensAt(now)})
	}
	if done != nil {
		cancel()
		<-done
	}
	c.emit("limiter_wait", []any{floatBits(limit), burst, steps}, out)
}
