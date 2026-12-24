package main

import (
	"fmt"
	"math"
	"strings"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	clockspb "go.temporal.io/server/api/clock/v1"
	"go.temporal.io/server/common/backoff"
	"go.temporal.io/server/common/clock"
	hlc "go.temporal.io/server/common/clock/hybrid_logical_clock"
	"go.temporal.io/server/common/primitives/timestamp"
	"go.temporal.io/server/common/retrypolicy"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func init() { commands["numbers"] = generateNumbers }

// generateNumbers covers arithmetic whose result depends on how Go wraps, truncates and converts.
// Floating point numbers are written as their bits, because JSON readers may round them.
func generateNumbers(args []string) {
	c := newCases(args)
	for range 20000 {
		c.duration()
		c.protoTimes()
		c.power()
	}
	for _, s := range durationTexts {
		c.durationText(s)
	}
	for range 20000 {
		c.durationText(c.durationString())
	}
	for range 10000 {
		c.retryInterval()
		c.retryDelay()
		c.retryPolicy()
		c.hybridClock()
	}
	for range 5000 {
		c.cron()
	}
}

// integer returns small numbers, numbers near the limits, and those of every size between.
func (c *cases) integer() int64 {
	switch c.IntN(6) {
	case 0:
		return c.Int64N(21) - 10
	case 1:
		return math.MaxInt64 - c.Int64N(3)
	case 2:
		return math.MinInt64 + c.Int64N(3)
	default:
		return int64(c.Uint64()) >> c.IntN(64)
	}
}

func (c *cases) float() float64 {
	switch c.IntN(6) {
	case 0:
		return pick(c, 0, 1, -1, 0.5, 2, 1<<63, -1<<63, 1<<64, math.Inf(1), math.Inf(-1), math.NaN(),
			math.MaxFloat64, math.SmallestNonzeroFloat64, math.Nextafter(1<<63, 0))
	case 1:
		return math.Float64frombits(c.Uint64())
	default:
		return (c.Float64()*2 - 1) * math.Pow(2, float64(c.IntN(70)))
	}
}

func (c *cases) duration() {
	a, b := time.Duration(c.integer()), time.Duration(c.integer())
	quotient := time.Duration(0)
	if b != 0 {
		quotient = a / b
	}
	f := c.float()
	c.emit("duration", []any{a, b, math.Float64bits(f)}, []any{
		a + b, a - b, a * b, quotient, -a,
		time.Duration(a) * time.Second, time.Duration(a) * time.Hour,
		a.String(), a.Milliseconds(), math.Float64bits(a.Seconds()), time.Duration(f),
	})
}

func (c *cases) protoDuration() *durationpb.Duration {
	if c.chance(3) {
		return durationpb.New(time.Duration(c.integer()))
	}
	seconds := pick(c, c.integer(), c.Int64N(100), 9223372036+c.Int64N(3)-1, -9223372036+c.Int64N(3)-1)
	nanos := pick(c, 0, c.Int32N(1000000000), -c.Int32N(1000000000), int32(c.Uint32()))
	return &durationpb.Duration{Seconds: seconds, Nanos: nanos}
}

func (c *cases) protoTimes() {
	d := c.protoDuration()
	back := durationpb.New(d.AsDuration())
	c.emit("proto_duration", []any{d.Seconds, d.Nanos}, []any{d.AsDuration(), back.Seconds, back.Nanos})

	// Years 1 to 9999, the range of the message.
	t := &timestamppb.Timestamp{Seconds: c.Int64N(315537897600) - 62135596800, Nanos: pick(c, 0, c.Int32N(1000000000))}
	again := timestamppb.New(t.AsTime())
	c.emit("proto_timestamp", []any{t.Seconds, t.Nanos},
		[]any{t.AsTime().Unix(), t.AsTime().Nanosecond(), again.Seconds, again.Nanos})
}

func (c *cases) power() {
	x := pick(c, c.float(), 1+c.Float64()*3, 1+c.Float64()/1000)
	y := pick(c, c.Int64N(100), -c.Int64N(100), int64(int32(c.Uint32())))
	c.emit("power", []any{math.Float64bits(x), y}, bits(math.Pow(x, float64(y))))
}

// bits writes every NaN alike, because their bits have no meaning.
func bits(f float64) any {
	if math.IsNaN(f) {
		return "NaN"
	}
	return math.Float64bits(f)
}

var durationTexts = []string{
	"", "0", "-0", "+0", "00", "1", "-1", "+", "-", ".", ".s", "1.s", ".1s", "1..2s", "1s ", " 1s", "1S", "1e3s", "1d", "1.5d2h",
	"-1d", "d", "1dd", "1d1", "0d", ".5d", "1.d", "1\u00b5s", "1\u03bcs", "1us", "1\u00b5", "1w", "1h-1m", "--1s",
	"9223372036854775807ns", "9223372036854775808ns", "-9223372036854775808ns", "-9223372036854775809ns",
	"9223372036854775808ns9223372036854775808ns", "-9223372036854775808ns9223372036854775808ns1ns",
	"9223372036854775808ns9223372036854775807ns", "9223372036.854775807s", "9223372036.854775808s",
	"2562047h47m16.854775807s", "2562047h47m16.854775808s", "-2562047h47m16.854775808s", "106751d", "106752d",
	"99999999999999999999h", "0.99999999999999999999999s", "0.9223372036854775808h", "0.9223372036854775807999h",
	"3000000h", "0.000000000000000000000000000001h", "1.00000000000000000000000000001ns", "\u0661s", "1h\x00", "\"1s\"",
}

func (c *cases) durationString() string {
	var out strings.Builder
	out.WriteString(pick(c, "", "", "", "-", "+"))
	for range 1 + c.IntN(3) {
		switch c.IntN(4) {
		case 0:
			fmt.Fprint(&out, c.Uint64()>>c.IntN(64))
		case 1:
			fmt.Fprintf(&out, "%d.%d", c.IntN(100), c.Uint64()>>c.IntN(64))
		case 2:
			fmt.Fprintf(&out, ".%0*d", 1+c.IntN(25), c.IntN(1000))
		default:
			fmt.Fprint(&out, c.IntN(1000))
		}
		out.WriteString(pick(c, "ns", "us", "\u00b5s", "ms", "s", "m", "h", "d", "s", "m", "h", "d", "", "x", " "))
	}
	return out.String()
}

func (c *cases) durationText(s string) {
	parsed := []any{}
	for _, parse := range []func(string) (time.Duration, error){
		time.ParseDuration, timestamp.ParseDuration, timestamp.ParseDurationDefaultDays, timestamp.ParseDurationDefaultSeconds,
	} {
		if d, err := parse(s); err != nil {
			parsed = append(parsed, err.Error())
		} else {
			parsed = append(parsed, d)
		}
	}
	c.emit("duration_text", s, parsed)
}

func (c *cases) coefficient() float64 {
	return pick(c, 1, 2, 1.5, 1+c.Float64()*10, c.float())
}

func (c *cases) attempt() int32 {
	return pick(c, 1, 1+c.Int32N(10), 1+c.Int32N(100), c.Int32(), int32(c.Uint32()), math.MinInt32)
}

func (c *cases) retryInterval() {
	initial, maximum, coefficient, attempt := c.protoDuration(), c.protoDuration(), c.coefficient(), c.attempt()
	if c.chance(2) {
		initial, maximum = durationpb.New(time.Duration(c.Int64N(1e11))), durationpb.New(time.Duration(c.Int64N(1e13)))
	}
	policy := &commonpb.RetryPolicy{InitialInterval: initial, MaximumInterval: maximum, BackoffCoefficient: coefficient}
	c.emit("retry_interval",
		[]any{initial.Seconds, initial.Nanos, maximum.Seconds, maximum.Nanos, math.Float64bits(coefficient), attempt},
		[]any{backoff.ExponentialBackoffAlgorithm(initial, coefficient, attempt),
			backoff.CalculateExponentialRetryInterval(policy, attempt)})
}

// retryDelay passes a delay with random jitter as input, for the port to check that it is possible.
func (c *cases) retryDelay() {
	nonNegative := func() time.Duration {
		return pick(c, 0, time.Duration(c.Int64N(1e10)), time.Duration(c.Int64N(1e13)), math.MaxInt64)
	}
	initial, maximum, expiration, elapsed := nonNegative(), nonNegative(), nonNegative(), nonNegative()
	coefficient, attempts := c.coefficient(), 1+pick(c, c.IntN(10), c.IntN(2000))
	limit := pick(c, 0, 0, 1+c.IntN(10))
	delay := backoff.NewExponentialRetryPolicy(initial).WithBackoffCoefficient(coefficient).WithMaximumInterval(maximum).
		WithExpirationInterval(expiration).WithMaximumAttempts(limit).ComputeNextDelay(elapsed, attempts, nil)
	c.emit("retry_delay",
		[]any{initial, maximum, expiration, elapsed, math.Float64bits(coefficient), attempts, limit, delay}, delay >= 0)
}

func (c *cases) retryPolicy() {
	policy := &commonpb.RetryPolicy{
		InitialInterval:    pick(c, nil, c.protoDuration(), durationpb.New(time.Duration(c.Int64N(1e12)))),
		MaximumInterval:    pick(c, nil, c.protoDuration(), durationpb.New(time.Duration(c.Int64N(1e14)))),
		BackoffCoefficient: pick(c, 0, c.coefficient()),
		MaximumAttempts:    pick(c, 0, 0, 1, 5, -1, int32(c.Uint32())),
	}
	for range c.IntN(3) {
		policy.NonRetryableErrorTypes = append(policy.NonRetryableErrorTypes, pick(c, c.text(), "TemporalTimeout:",
			"TemporalTimeout:StartToClose", "TemporalTimeout:Heartbeat", "TemporalTimeout:Unspecified",
			"TemporalTimeout:heartbeat", "TemporalTimeout:TIMEOUT_TYPE_HEARTBEAT", "temporalTimeout:x", "TemporalTimeout:3"))
	}
	pair := func(d *durationpb.Duration) any {
		if d == nil {
			return nil
		}
		return []any{d.Seconds, d.Nanos}
	}
	describe := func() []any {
		return []any{pair(policy.InitialInterval), pair(policy.MaximumInterval), bits(policy.BackoffCoefficient), policy.MaximumAttempts}
	}
	defaults := retrypolicy.DefaultRetrySettings{
		InitialInterval:            time.Duration(c.Int64N(1e11)),
		MaximumIntervalCoefficient: pick(c, 100, c.float()),
		BackoffCoefficient:         1 + c.Float64(),
		MaximumAttempts:            c.Int32N(5),
	}
	in := object{
		"policy": []any{pair(policy.InitialInterval), pair(policy.MaximumInterval), math.Float64bits(policy.BackoffCoefficient),
			policy.MaximumAttempts, append([]string{}, policy.NonRetryableErrorTypes...)},
		"defaults": []any{defaults.InitialInterval, math.Float64bits(defaults.MaximumIntervalCoefficient),
			math.Float64bits(defaults.BackoffCoefficient), defaults.MaximumAttempts},
	}
	before := errorText(retrypolicy.Validate(policy))
	validated := describe()
	retrypolicy.EnsureDefaults(policy, defaults)
	completed := describe()
	c.emit("retry_policy", in, []any{before, validated, completed, errorText(retrypolicy.Validate(policy)), describe()})
}

func (c *cases) hybridClock() {
	random := func() *clockspb.HybridLogicalClock {
		return &clockspb.HybridLogicalClock{
			WallClock: pick(c, 0, c.Int64N(3), c.integer()),
			Version:   pick(c, 0, c.Int32N(3), int32(c.Uint32()), math.MaxInt32, math.MinInt32),
			ClusterId: pick(c, 0, c.Int64N(3), c.integer()),
		}
	}
	a, b := random(), random()
	if c.chance(3) {
		b.WallClock = a.WallClock
		if c.chance(2) {
			b.Version = a.Version
		}
	}
	// Up to the year 9999.
	now := pick(c, c.Int64N(253402300800000), c.Int64N(3), -c.Int64N(1000000), min(max(a.WallClock, 0), 253402300799999))
	source := clock.NewEventTimeSource()
	source.Update(time.UnixMilli(now))
	next := hlc.Next(a, source)
	c.emit("hybrid_clock", []any{a.WallClock, a.Version, a.ClusterId, b.WallClock, b.Version, b.ClusterId, now},
		[]any{next.WallClock, next.Version, next.ClusterId, hlc.Compare(a, b)})
}

func (c *cases) cronField(low, high int, names ...string) string {
	value := func() string {
		if len(names) > 0 && c.chance(3) {
			return pick(c, names...)
		}
		if c.chance(60) {
			return pick(c, "-1", "+1", "x", "", "99", "18446744073709551616")
		}
		return fmt.Sprint(low + c.IntN(high-low+1))
	}
	var parts []string
	for range 1 + c.IntN(4)/3 {
		part := pick(c, "*", "*", "?", value(), value(), value()+"-"+value())
		if c.chance(4) {
			part += "/" + pick(c, "1", "2", "5", "15", "40", "0", "")
		}
		parts = append(parts, part)
	}
	return strings.Join(parts, ",")
}

func (c *cases) cron() {
	spec := pick(c, "@yearly", "@annually", "@monthly", "@weekly", "@daily", "@midnight", "@hourly", "@Daily", "@every",
		"@every 1s", "@every 90m", "@every 0s", "@every -5s", "@every 1.9s", "@every 1500ms", "@every 1d", "@every x", "0 0 30 2 *",
		"0 0 31 4,6 *", "* * * *", "* * * * * *", " 1 2  3\t4 * ")
	if !c.chance(5) {
		spec = strings.Join([]string{
			c.cronField(0, 59), c.cronField(0, 23), c.cronField(1, 31),
			c.cronField(1, 12, "jan", "FEB", "Dec"), c.cronField(0, 6, "sun", "MON", "Sat"),
		}, " ")
	}
	if c.chance(2) {
		spec = pick(c, "TZ=", "CRON_TZ=") + pick(c, "UTC", "America/New_York", "Europe/London", "Asia/Kolkata",
			"Australia/Lord_Howe", "America/St_Johns", "America/Sao_Paulo", "Pacific/Apia", "Nowhere/Land", "") + " " + spec
	}
	// Between 2000 and 2024, when the rules of the zones are the same in every version of the database.
	scheduled := time.Unix(946684800+c.Int64N(24*365*86400), pick(c, 0, c.Int64N(1e9))).UTC()
	// robfig/cron v3.0.1 can loop forever in SpecSchedule.Next when AddDate
	// maps Apia's missing 2011-12-30 back to the 29th. Keep the same spec
	// and sample count, but move overlapping five-year searches past the gap.
	// Rust tests this transition separately because Go returns no answer.
	if strings.Contains(spec, "TZ=Pacific/Apia ") && scheduled.Year() >= 2006 && scheduled.Year() <= 2011 {
		scheduled = scheduled.AddDate(6, 0, 0)
	}
	now := scheduled.Add(pick(c, 0, -time.Duration(c.Int64N(1e13)), time.Duration(c.Int64N(1e13)), time.Duration(c.Int64N(1e14))))
	c.emit("cron", []any{spec, scheduled.UnixNano(), now.UnixNano()}, []any{
		errorText(backoff.ValidateSchedule(spec)), backoff.GetBackoffForNextSchedule(spec, scheduled, now),
	})
}
