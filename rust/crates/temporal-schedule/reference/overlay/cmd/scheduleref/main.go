// Program scheduleref links the pinned Go server and writes what it does with schedule specs as JSON
// lines. tests/go_compat.rs expects the same of the Rust crate. Usage: scheduleref <seed> <part>
// Each of the parts, 0 to 3, writes other cases, so that they can run at the same time.
package main

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
	"time"

	schedulepb "go.temporal.io/api/schedule/v1"
	"go.temporal.io/server/service/worker/scheduler"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const parts = 4

type search struct {
	Seed string `json:"seed"`
	// Seconds and nanoseconds.
	After [2]int64 `json:"after"`
	// Milliseconds; null if no time matches.
	Times   *[2]int64 `json:"times"`
	Warning bool      `json:"warning"`
	Limit   bool      `json:"limit"`
}

type result struct {
	Spec      []byte   `json:"spec"`
	Warn      int      `json:"warn"`
	Max       int      `json:"max"`
	Error     *string  `json:"error"`
	Canonical []byte   `json:"canonical"`
	Cleaned   []byte   `json:"cleaned"`
	Removed   int      `json:"removed"`
	Searches  []search `json:"searches"`
}

var (
	rnd  *rand.Rand
	file = bufio.NewWriter(os.Stdout)
	out  = json.NewEncoder(file)
)

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func marshal(m proto.Message) []byte {
	data, err := proto.MarshalOptions{Deterministic: true}.Marshal(m)
	check(err)
	return data
}

func pick[T any](values ...T) T { return values[rnd.IntN(len(values))] }

func chance(percent int) bool { return rnd.IntN(100) < percent }

// run searches a few times in a row from each start.
func run(spec *schedulepb.ScheduleSpec, warn, limit, steps int, starts ...time.Time) {
	r := result{Spec: marshal(spec), Warn: warn, Max: limit}
	// A search that does not end would otherwise only show as a job without output.
	watchdog := time.AfterFunc(2*time.Minute, func() {
		panic(fmt.Sprintf("no end after two minutes: limit %d, starts %v, spec %v", limit, starts, spec))
	})
	defer watchdog.Stop()
	builder := scheduler.NewSpecBuilder(func() int { return warn }, func() int { return limit })
	compiled, err := builder.NewCompiledSpec(spec)
	if err != nil {
		text := err.Error()
		r.Error = &text
		check(out.Encode(r))
		return
	}
	canonical := compiled.CanonicalForm()
	r.Canonical = marshal(canonical)
	cleaned := proto.Clone(canonical).(*schedulepb.ScheduleSpec)
	scheduler.CleanSpec(cleaned)
	r.Cleaned = marshal(cleaned)
	r.Removed = compiled.DuplicatesRemoved()
	for _, after := range starts {
		for range steps {
			s := search{
				Seed:  pick("", "a", "namespace-schedule-id", strconv.Itoa(rnd.Int())),
				After: [2]int64{after.Unix(), int64(after.Nanosecond())},
			}
			next, err := compiled.GetNextTime(s.Seed, after)
			s.Warning = next.ComputeLimitWarning
			s.Limit = errors.Is(err, scheduler.ErrComputeLimitExceeded)
			if err != nil && !s.Limit {
				panic(err)
			}
			if !next.Nominal.IsZero() {
				s.Times = &[2]int64{next.Nominal.UnixMilli(), next.Next.UnixMilli()}
			}
			r.Searches = append(r.Searches, s)
			if s.Times == nil {
				break
			}
			after = pick(next.Nominal, next.Nominal, next.Next)
		}
	}
	check(out.Encode(r))
}

func instant() time.Time {
	first, last := int64(-400_000_000), int64(4_140_000_000)
	switch rnd.IntN(20) {
	case 0:
		first, last = -62_000_000_000, 250_000_000_000
	case 1, 2:
		first, last = 4_100_000_000, 4_135_000_000
	default:
	}
	t := time.Unix(first+rnd.Int64N(last-first), 0)
	if chance(30) {
		t = t.Add(time.Duration(rnd.IntN(1e9)))
	}
	return t.UTC()
}

// Zones with unusual rules: transitions at midnight, of half an hour, of a day, or backwards. The last
// two are not installed on every host, and then come from the binary.
var zones = []string{
	"", "", "UTC", "America/New_York", "Europe/London", "Europe/Dublin", "Australia/Lord_Howe", "Pacific/Apia",
	"Africa/Casablanca", "Antarctica/Troll", "Africa/Cairo", "America/Santiago", "Asia/Tehran", "Asia/Gaza",
	"America/Havana", "Asia/Beirut", "America/Sao_Paulo", "Asia/Kolkata", "Pacific/Kiritimati", "America/Nuuk",
	"Pacific/Chatham", "America/Asuncion", "Africa/Monrovia", "Asia/Pyongyang", "Etc/GMT+12", "EST5EDT", "US/Pacific",
}

var badZones = []string{
	"Local", "utc", "Nowhere", "america/new_york", "America", "America/New_York/x", "../UTC", "/UTC", "\\UTC", "a..b",
	"zone.tab", "Europe/Berlin ", "é", strings.Repeat("x", 300),
}

type field struct {
	min, max int
	names    []string
}

var fields = []field{
	{0, 59, nil},
	{0, 59, nil},
	{0, 23, nil},
	{1, 31, nil},
	{1, 12, []string{"jan", "FEB", "march", "Apr", "may", "june", "sept", "december", "ja", "decemberx"}},
	{0, 7, []string{"su", "MON", "tues", "wednesday", "Thu", "frİ", "sat", "s", "sundays"}},
	{2000, 2100, nil},
}

func (f field) value() string {
	if len(f.names) > 0 && chance(30) {
		return pick(f.names...)
	}
	if chance(2) {
		return pick("", "x", "-", "+3", "03", "1_0", "9223372036854775808", "99999999999999999999x", "3.5", " 4", "４")
	}
	low, high := f.min, f.max
	if chance(3) {
		low, high = low-2, high+2
	}
	return strconv.Itoa(low + rnd.IntN(high-low+1))
}

func (f field) part() string {
	part := "*"
	if chance(70) {
		part = f.value()
		if chance(35) {
			a, errA := strconv.Atoi(part)
			b := f.min + rnd.IntN(f.max-f.min+1)
			switch {
			case errA != nil || chance(3):
				part += "-" + f.value()
			case a <= b:
				part = fmt.Sprintf("%d-%d", a, b)
			default:
				part = fmt.Sprintf("%d-%d", b, a)
			}
		}
	}
	if chance(30) {
		part += "/" + strconv.Itoa(1+rnd.IntN(12))
	}
	if chance(1) {
		part += pick("/", "/0", "/-1", "/x", "/2/3", "-3", "-", "/99999999999", "/99999999999999999999", "/+2")
	}
	return part
}

func (f field) text(star int) string {
	if chance(star) {
		return "*"
	}
	parts := []string{f.part()}
	for chance(25) {
		parts = append(parts, f.part())
	}
	return strings.Join(parts, ",")
}

func comment() string {
	return pick("", "", "", "a comment", " spaces ", "é", strings.Repeat("c", 200), strings.Repeat("é", 101))
}

func calendar() *schedulepb.CalendarSpec {
	text := func(i int) string {
		if chance(25) {
			return pick("", "", " ")
		}
		return pick("", "", " ") + fields[i].text(30)
	}
	return &schedulepb.CalendarSpec{
		Second: text(0), Minute: text(1), Hour: text(2), DayOfMonth: text(3), Month: text(4), DayOfWeek: text(5),
		Year: pick("", "*", text(6)), Comment: comment(),
	}
}

func duration() string {
	return pick("1h", "90m", "24h", "1d", "1.5d", "7d", "1s", "500ms", "3601s", "1h30m5s", "0", "", "x", "-1h", "5", "1000000h",
		"9999999h", "1.d", ".5d", strconv.Itoa(1+rnd.IntN(100_000))+"s")
}

func cron(zone string) string {
	s := pick("", "", " ", "\t") + zone
	switch rnd.IntN(10) {
	case 0:
		s += pick("@yearly", "@annually", "@monthly", "@weekly", "@daily", "@midnight", "@hourly", "@never", "@Daily")
	case 1:
		s += "@every" + pick(" ", " ", " ", "", "  ") + duration()
		if chance(40) {
			s += "/" + duration()
		}
	default:
		order := []int{1, 2, 3, 4, 5}
		if chance(30) {
			order = append(order, 6)
			if chance(50) {
				order = append([]int{0}, order...)
			}
		}
		if chance(2) {
			order = order[:rnd.IntN(len(order))]
		} else if chance(2) {
			order = append(order, 6, 6, 6)
		}
		for i, f := range order {
			if i > 0 {
				s += pick(" ", " ", "  ", "\t", "\u00a0")
			}
			s += fields[f].text(45)
		}
	}
	if chance(20) {
		s += pick("#", " # ") + pick("", "why", "a # b") + pick("", " ")
	}
	return s
}

func ranges(f field, valid bool) []*schedulepb.Range {
	var result []*schedulepb.Range
	for range 1 + rnd.IntN(2) {
		var r *schedulepb.Range
		switch {
		case !valid && chance(20):
			r = &schedulepb.Range{Start: int32(rnd.Uint32()), End: int32(rnd.Uint32()), Step: int32(rnd.Uint32())}
		case chance(50):
			r = &schedulepb.Range{Start: int32(f.min), End: int32(f.max)}
		default:
			r = &schedulepb.Range{Start: int32(f.min + rnd.IntN(f.max-f.min+1))}
			if chance(50) {
				r.End = r.Start + rnd.Int32N(int32(f.max)-r.Start+1)
			}
			r.Step = pick[int32](0, 1, 2, 3, 7)
		}
		if chance(1) {
			*pick(&r.Start, &r.End, &r.Step) += pick[int32](-70, -1, 60, math.MinInt32)
		}
		result = append(result, r)
	}
	return result
}

func structured(valid bool) *schedulepb.StructuredCalendarSpec {
	f := func(i int) []*schedulepb.Range {
		if chance(2) {
			return nil
		}
		return ranges(fields[i], valid)
	}
	weekday := field{0, 6, nil}
	s := &schedulepb.StructuredCalendarSpec{
		Second: f(0), Minute: f(1), Hour: f(2), DayOfMonth: f(3), Month: f(4), DayOfWeek: ranges(weekday, valid),
		Comment: comment(),
	}
	if chance(30) {
		s.Year = f(6)
	}
	if s.Second == nil || s.Minute == nil || s.Hour == nil {
		// Never matches, and Go tries every second until the year 2100. Other days than one are left out,
		// because an interval in the same spec would repeat that for each of its times. See neverMatches.
		one := func(f field) []*schedulepb.Range {
			return []*schedulepb.Range{{Start: int32(f.min + rnd.IntN(f.max-f.min+1))}}
		}
		s.DayOfMonth, s.Month, s.Year = one(fields[3]), one(fields[4]), one(fields[6])
	}
	return s
}

// zoneFile returns a time zone file without transitions, whose offset comes from a rule.
func zoneFile() []byte {
	name := func() string { return pick("ABC", "<+03>", "<-1x>", "Longer") }
	offset := func() string {
		s := pick("", "+", "-") + strconv.Itoa(rnd.IntN(15))
		if chance(30) {
			s += ":" + pick("30", "05", "45:15")
		}
		return s
	}
	rule := func() string {
		s := pick(
			fmt.Sprintf("M%d.%d.%d", 1+rnd.IntN(12), 1+rnd.IntN(5), rnd.IntN(7)),
			fmt.Sprintf("J%d", 1+rnd.IntN(365)),
			strconv.Itoa(rnd.IntN(366)))
		if chance(50) {
			s += "/" + pick("0", "-1", "3", "24", "25:30", "-2:00:01", "100")
		}
		return s
	}
	s := name() + offset()
	if chance(85) {
		s += name()
		if chance(40) {
			s += offset()
		}
		if chance(90) {
			s += pick(",", ",", ";") + rule() + "," + rule()
		}
	}
	if chance(5) {
		s = pick("", "AB3", "ABC", s+",", s+"x", s[:rnd.IntN(len(s))], "ABC200", "ABC3DEF,M13.1.1,J1", "ABC3DEF,J0,J1")
	}
	header := func(zones, chars uint32) []byte {
		data := append([]byte("TZif2"), make([]byte, 15)...)
		for _, n := range []uint32{0, 0, 0, 0, zones, chars} {
			data = binary.BigEndian.AppendUint32(data, n)
		}
		return data
	}
	data := append(header(0, 0), header(1, 4)...)
	data = binary.BigEndian.AppendUint32(data, uint32(rnd.IntN(7200)-3600))
	data = append(data, 0, 0, 'X', 'Y', 'Z', 0)
	return append(data, "\n"+s+"\n"...)
}

func systemZone(name string) []byte {
	data, err := os.ReadFile("/usr/share/zoneinfo/" + name)
	check(err)
	return data
}

func randomSpec() {
	spec := &schedulepb.ScheduleSpec{}
	if chance(70) {
		spec.TimezoneName = pick(zones...)
	}
	kinds := 1 + rnd.IntN(2)
	for range kinds {
		switch rnd.IntN(5) {
		case 0:
			spec.Calendar = append(spec.Calendar, calendar())
		case 1:
			spec.StructuredCalendar = append(spec.StructuredCalendar, structured(true))
		case 2:
			interval := &schedulepb.IntervalSpec{Interval: durationpb.New(time.Duration(1+rnd.IntN(1_000_000)) * time.Second)}
			if chance(50) {
				interval.Phase = durationpb.New(time.Duration(rnd.Int64N(int64(interval.Interval.AsDuration()))))
			}
			if chance(5) {
				interval = pick(&schedulepb.IntervalSpec{}, &schedulepb.IntervalSpec{Interval: durationpb.New(time.Hour), Phase: durationpb.New(time.Hour)},
					&schedulepb.IntervalSpec{Interval: durationpb.New(time.Hour), Phase: durationpb.New(-1)},
					&schedulepb.IntervalSpec{Interval: &durationpb.Duration{Seconds: math.MaxInt64}, Phase: durationpb.New(1500 * time.Millisecond)},
					&schedulepb.IntervalSpec{Interval: durationpb.New(1999 * time.Millisecond)})
			}
			spec.Interval = append(spec.Interval, interval)
		default:
			zone := ""
			if chance(25) {
				zone = pick("TZ=", "CRON_TZ=") + pick(zones[3:]...) + pick(" ", " ", " ", "  ", "")
			}
			spec.CronString = append(spec.CronString, cron(zone))
			if chance(15) {
				spec.CronString = append(spec.CronString, cron(pick(zone, "TZ=UTC ", "TZ= ")))
			}
		}
	}
	for chance(35) {
		if chance(30) {
			spec.ExcludeCalendar = append(spec.ExcludeCalendar, calendar())
		} else {
			spec.ExcludeStructuredCalendar = append(spec.ExcludeStructuredCalendar, structured(false))
		}
	}
	if chance(20) {
		spec.StructuredCalendar = append(spec.StructuredCalendar, spec.StructuredCalendar...)
		spec.Interval = append(spec.Interval, spec.Interval...)
		spec.ExcludeStructuredCalendar = append(spec.ExcludeStructuredCalendar, spec.ExcludeStructuredCalendar...)
	}
	if chance(3) {
		spec.TimezoneName = pick(badZones...)
	}
	if chance(8) {
		spec.TimezoneData = pick(zoneFile(), systemZone(pick(zones[3:25]...)))
	}
	starts := []time.Time{instant(), instant()}
	if chance(20) {
		spec.StartTime = timestamppb.New(instant())
	}
	if chance(20) {
		spec.EndTime = timestamppb.New(instant())
	}
	if chance(2) {
		*pick(&spec.StartTime, &spec.EndTime) = &timestamppb.Timestamp{
			Seconds: pick[int64](0, 253_402_300_799, -62_135_596_800), Nanos: pick[int32](0, 1, 999_999_999),
		}
	}
	if chance(50) {
		spec.Jitter = durationpb.New(pick(time.Millisecond, 999*time.Microsecond, time.Second, time.Hour, 30*24*time.Hour,
			60*24*time.Hour, -time.Second, time.Duration(rnd.Int64N(int64(time.Hour)))))
	}
	limit := 1 + rnd.IntN(pick(5, 5, 5, 100, 100, 100, 100, 100, 100, 2000))
	if len(spec.ExcludeCalendar)+len(spec.ExcludeStructuredCalendar) == 0 && chance(50) {
		limit = pick(0, -1)
	}
	run(spec, pick(0, -1, 1, 2, 50), limit, 5, starts...)
}

// neverMatches searches in calendars without seconds, minutes or hours, from the last year on.
func neverMatches() {
	all := func(f field) []*schedulepb.Range { return []*schedulepb.Range{{Start: int32(f.min), End: int32(f.max)}} }
	for missing := range 3 {
		s := &schedulepb.StructuredCalendarSpec{
			Second: all(fields[0]), Minute: all(fields[1]), Hour: all(fields[2]), DayOfMonth: all(fields[3]),
			Month: all(fields[4]), DayOfWeek: []*schedulepb.Range{{End: 6}},
		}
		*[]*[]*schedulepb.Range{&s.Second, &s.Minute, &s.Hour}[missing] = nil
		spec := &schedulepb.ScheduleSpec{
			StructuredCalendar: []*schedulepb.StructuredCalendarSpec{s}, TimezoneName: pick(zones...),
		}
		run(spec, 0, 0, 1, time.Unix(4_100_000_000+rnd.Int64N(30_000_000), 0).UTC())
	}
}

// transitions searches around every change of a zone's offset from 1970 to 2100.
func transitions(spec *schedulepb.ScheduleSpec, location *time.Location) {
	const step = 6 * 60 * 60
	var starts []time.Time
	offset := func(t int64) int {
		_, offset := time.Unix(t, 0).In(location).Zone()
		return offset
	}
	previous := offset(0)
	for t := int64(step); t < 4_133_000_000; t += step {
		if current := offset(t); current != previous {
			previous = current
			// All zones have many transitions; a sample of them is enough.
			if len(starts) < 60 || chance(20) {
				starts = append(starts, time.Unix(t-step-int64(rnd.IntN(10_000)), 0).UTC())
			}
		}
	}
	if len(starts) == 0 {
		starts = append(starts, instant())
	}
	run(spec, 0, 0, 12, starts...)
}

func zoneNames() []string {
	var names []string
	for _, line := range strings.Split(string(systemZone("zone1970.tab")), "\n") {
		if columns := strings.Split(line, "\t"); len(columns) >= 3 && line[0] != '#' {
			names = append(names, columns[2])
		}
	}
	if len(names) < 200 {
		panic("no list of zones")
	}
	return names
}

func main() {
	seed, err := strconv.ParseUint(os.Args[1], 10, 64)
	check(err)
	part, err := strconv.Atoi(os.Args[2])
	check(err)
	rnd = rand.New(rand.NewPCG(seed, uint64(part)))
	began, slowest := time.Now(), time.Duration(0)
	for i := range 60_000 / parts {
		start := time.Now()
		randomSpec()
		slowest = max(slowest, time.Since(start))
		if i%1_000 == 999 {
			fmt.Fprintf(os.Stderr, "part %d: %d specs after %v, slowest %v\n", part, i+1, time.Since(began), slowest)
		}
	}
	neverMatches()
	around := func(name string, data []byte, location *time.Location) {
		transitions(&schedulepb.ScheduleSpec{
			TimezoneName: name,
			TimezoneData: data,
			CronString:   []string{pick("*/20 * * * *", "15,45 0-3,23 * * *", "30 0 * * *", "0 2 * * *", "59 1,2 * * sun,sat")},
		}, location)
	}
	for i, name := range zoneNames() {
		if i%parts != part {
			continue
		}
		location, err := time.LoadLocation(name)
		check(err)
		around(name, nil, location)
	}
	for range 300 / parts {
		data := zoneFile()
		if location, err := time.LoadLocationFromTZData("x", data); err == nil {
			around("x", data, location)
		}
	}
	// Damaged files. The times are not compared: for contradictory data Go's depend on the current time.
	for range 5_000 / parts {
		data := pick(zoneFile(), systemZone(pick(zones[3:25]...)))
		if chance(40) {
			data = data[:rnd.IntN(len(data))]
		} else {
			for range 1 + rnd.IntN(3) {
				data[rnd.IntN(min(len(data), pick(6, 44, 200, 1<<20)))] = pick(0, 1, 255, byte(rnd.Uint32()))
			}
		}
		if len(data) == 0 {
			continue
		}
		run(&schedulepb.ScheduleSpec{TimezoneData: data}, 0, 0, 0)
	}
	check(file.Flush())
}
