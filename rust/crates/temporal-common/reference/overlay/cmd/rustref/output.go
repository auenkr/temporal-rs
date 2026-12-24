package main

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/log/tag"
	"go.temporal.io/server/common/metrics"
	"gopkg.in/yaml.v3"
)

func init() { commands["output"] = generateOutput }

// generateOutput covers what operators read: log lines and metrics.
func generateOutput(args []string) {
	c := newCases(args)
	c.logs()
	c.metrics()
}

var (
	logTime  = regexp.MustCompile(`^(\{"level":"\w+","ts":")?[-0-9T:.+Z]+`)
	logPlace = regexp.MustCompile(`("logging-call-at": ?)"[^"]*"`)
	logStack = regexp.MustCompile(`,"stacktrace":"(?:[^"\\]|\\.)*"`)

	// The numbers of Tally about itself. They are random where it sanitizes tags.
	internal = regexp.MustCompile(`(?m)^(tally_internal_\w+\{.*\}) \S+$`)
	// The bucket of a histogram in StatsD follows the tags.
	bucket = regexp.MustCompile(`\.(-infinity|-?\d+\.\d{6})-(infinity|-?\d+\.\d{6})$`)
)

func (c *cases) logText() string {
	return pick(c, c.text(), c.id(), "", "a\"b\\c\tä\r\u0001\u001f\u007f\u2028<&>")
}

// fields returns optional values of the fields text, int, uint, float and flag.
func (c *cases) fields() []any {
	return []any{
		pick[any](c, nil, c.logText()),
		pick[any](c, nil, int64(c.Uint64())),
		pick[any](c, nil, c.Uint64()),
		pick[any](c, nil, floatBits(pick(c, math.Float64frombits(c.Uint64()), c.NormFloat64(),
			float64(c.IntN(100)), 1e21, 1e-7, math.NaN(), math.Inf(1), math.Inf(-1), math.Copysign(0, -1)))),
		pick[any](c, nil, c.chance(2)),
	}
}

func logTags(prefix string, fields []any) (out []tag.Tag) {
	for i, f := range fields {
		name := prefix + []string{"text", "int", "uint", "float", "flag"}[i]
		switch f := f.(type) {
		case nil:
		case string:
			if i == 3 {
				out = append(out, tag.Float64(name, number(f)))
			} else {
				out = append(out, tag.String(name, f))
			}
		case int64:
			out = append(out, tag.Int64(name, f))
		case uint64:
			out = append(out, tag.UInt64(name, f))
		case bool:
			out = append(out, tag.Bool(name, f))
		}
	}
	return out
}

func (c *cases) logs() {
	type output struct {
		logger log.Logger
		file   *os.File
	}
	outputs := map[string]output{}
	dir, err := os.MkdirTemp("", "rustref")
	check(err)
	defer func() { check(os.RemoveAll(dir)) }()
	for range 5000 {
		level := pick(c, "", "debug", "Info", "WARN", "error", "fatal", "other")
		format := pick(c, "", "json", "console", "other")
		key := level + "." + format
		out, ok := outputs[key]
		if !ok {
			path := filepath.Join(dir, "log."+key)
			out.logger = log.NewZapLogger(log.BuildZapLogger(
				log.Config{Level: level, Format: format, OutputFile: path}))
			out.file, err = os.Open(path)
			check(err)
			outputs[key] = out
		}
		outer, inner, fields := c.fields(), c.fields(), c.fields()
		message := strings.ReplaceAll(c.logText(), "\n", "")
		logger := log.With(log.With(out.logger, logTags("", outer)...), logTags("", inner)...)
		at := pick(c, "debug", "info", "warn", "error")
		tags := logTags("own-", fields)
		switch at {
		case "debug":
			logger.Debug(message, tags...)
		case "info":
			logger.Info(message, tags...)
		case "warn":
			logger.Warn(message, tags...)
		case "error":
			logger.Error(message, tags...)
		}
		// Continues after what the previous case has read.
		written, err := io.ReadAll(out.file)
		check(err)
		line := string(written)
		if format == "console" {
			// Stack traces follow on lines of their own.
			line, _, _ = strings.Cut(line, "\n")
		} else {
			line = logStack.ReplaceAllString(strings.TrimSuffix(line, "\n"), "")
		}
		line = logPlace.ReplaceAllString(logTime.ReplaceAllString(line, "${1}TIME"), `$1"PLACE"`)
		c.emit("log", []any{level, format, at, message, outer, inner, fields}, line)
	}
}

// recording is one use of a metric.
type recording struct {
	kind, name, description, unit string
	value                         any
	tags                          [][2]string
}

func (r recording) record(handler metrics.Handler, units map[string]metrics.MetricUnit) {
	var tags []metrics.Tag
	for _, t := range r.tags {
		tags = append(tags, metrics.StringTag(t[0], t[1]))
	}
	switch r.kind {
	case "counter":
		handler.Counter(r.name).Record(r.value.(int64), tags...)
	case "gauge":
		handler.Gauge(r.name).Record(number(r.value), tags...)
	case "timer":
		handler.Timer(r.name).Record(time.Duration(r.value.(int64)), tags...)
	case "histogram":
		handler.Histogram(r.name, units[r.unit]).Record(r.value.(int64), tags...)
	}
}

func (c *cases) tags(keys []string, special bool) [][2]string {
	out := [][2]string{}
	for range c.IntN(4) {
		values := []string{"a", "b", "c-d", ""}
		if special {
			values = append(values, c.id(), "q\"\\\n")
		}
		out = append(out, [2]string{pick(c, keys...), pick(c, values...)})
	}
	return out
}

func (c *cases) bounds() []float64 {
	var out []float64
	last := c.IntN(10)
	for range 1 + c.IntN(5) {
		out = append(out, float64(last))
		last += 1 + c.IntN(5000)
	}
	return out
}

// metrics records values with random configurations and collects what a monitoring system gets.
func (c *cases) metrics() {
	definitions := metrics.RustDefinitions()
	units := map[string]metrics.MetricUnit{}
	for unit, name := range metricUnits {
		units[name] = unit
	}
	var plain, histograms []string
	for name, d := range definitions {
		if d.Unit == "" {
			plain = append(plain, name)
		} else {
			histograms = append(histograms, name)
		}
	}
	slices.Sort(plain)
	slices.Sort(histograms)

	var runs []func(address string) (string, any, any)
	for i := range 400 {
		statsd := i%4 == 0
		framework := pick(c, "tally", "opentelemetry", "")
		keys := []string{"namespace", "operation", "a-b", "x.y"}
		if framework == "opentelemetry" {
			// Becomes the same label as a-b. Tally keeps a random one of the two.
			keys = append(keys, "a_b", "1x")
		}
		config := object{
			"prefix":               pick(c, "", "temporal", "temporal_", "a-b.c"),
			"withoutUnitSuffix":    c.chance(2),
			"withoutCounterSuffix": c.chance(2),
			"recordTimerInSeconds": c.chance(2),
		}
		if c.chance(2) {
			config["tags"] = object{pick(c, "env", "namespace", "x-y"): pick(c, "prod", "a.b", "")}
		}
		if c.chance(2) {
			config["excludeTags"] = object{
				pick(c, keys...): pick(c, []string{}, []string{"a"}, []string{"b", ""})}
		}
		if c.chance(2) {
			bounds := object{}
			for _, unit := range []string{"dimensionless", "milliseconds", "bytes"} {
				if c.chance(2) {
					bounds[unit] = c.bounds()
				}
			}
			config["perUnitHistogramBoundaries"] = bounds
		}
		if statsd {
			config["statsd"] = object{
				"hostPort": "ADDRESS", "framework": framework, "prefix": pick(c, "", "server", "a.b"),
				"reporter": object{"tagSeparator": pick(c, "", ";", ",")},
			}
		} else {
			prometheus := object{"listenAddress": "ADDRESS", "framework": framework,
				"handlerPath": pick(c, "", "/metrics", "/other")}
			if c.chance(3) {
				prometheus["defaultHistogramBoundaries"] = c.bounds()
			}
			if c.chance(3) {
				prometheus["defaultHistogramBuckets"] = []object{{"upper": 0.25}, {"upper": 3}}
			}
			if c.chance(3) {
				characters := func() object {
					return object{"safeChars": pick(c, "", "_", "_-."), "ranges": []object{
						{"startRange": "a", "endRange": pick(c, "m", "z")},
						{"startRange": "A", "endRange": "Z"}, {"startRange": "0", "endRange": "9"}}}
				}
				// Other characters would make names that Prometheus rejects.
				names := object{"safeChars": "_", "ranges": []object{{"startRange": "a", "endRange": "z"}}}
				prometheus["sanitizeOptions"] = object{"nameChars": names, "keyChars": names,
					"valueChars": characters(), "replacementChar": "_"}
			}
			config["prometheus"] = prometheus
		}
		text, err := json.Marshal(config)
		check(err)

		// A metric is always of the same kind.
		used := []recording{}
		for range 1 + c.IntN(5) {
			name, kind := pick(c, plain...), pick(c, "counter", "gauge", "timer")
			if c.chance(3) {
				name, kind = pick(c, histograms...), "histogram"
			}
			if slices.ContainsFunc(used, func(r recording) bool { return r.name == name }) {
				continue
			}
			d := definitions[name]
			used = append(used, recording{kind: kind, name: name, description: d.Description,
				unit: metricUnits[d.Unit]})
		}
		var recordings []recording
		for range 1 + c.IntN(20) {
			r := pick(c, used...)
			r.tags = c.tags(keys, !statsd)
			switch r.kind {
			case "counter":
				r.value = pick(c, 0, 1, c.Int64N(1000), c.Int64N(1<<40))
			case "gauge":
				r.value = floatBits(pick(c, 0, c.NormFloat64()*1000, float64(c.IntN(100)), 1e20, 1e-5,
					math.NaN(), math.Inf(1), math.Inf(-1)))
			case "timer":
				r.value = pick(c, 0, c.Int64N(1e9), c.Int64N(1e13), -c.Int64N(1e9))
			case "histogram":
				r.value = pick(c, 0, 1, c.Int64N(100), c.Int64N(1e6), c.Int64N(1<<30))
			}
			recordings = append(recordings, r)
		}
		var inputs []any
		for _, r := range recordings {
			inputs = append(inputs, []any{r.kind, r.name, r.description, r.unit, r.value, r.tags})
		}
		input := []any{string(text), inputs}
		record := func(address string) metrics.Handler {
			var config metrics.Config
			check(yaml.Unmarshal([]byte(strings.ReplaceAll(string(text), "ADDRESS", address)), &config))
			handler, err := metrics.MetricsHandlerFromConfig(log.NewNoopLogger(), &config)
			check(err)
			for _, r := range recordings {
				r.record(handler, units)
			}
			return handler
		}
		runs = append(runs, func(address string) (string, any, any) {
			if statsd {
				separator := config["statsd"].(object)["reporter"].(object)["tagSeparator"].(string)
				return "statsd", input, runStatsd(record, framework, separator)
			}
			path := config["prometheus"].(object)["handlerPath"].(string)
			return "prometheus", input, runPrometheus(record, address, path)
		})
	}

	check(os.Setenv("OTEL_METRIC_EXPORT_INTERVAL", "1000"))
	// Tally makes a shard per processor, and the shard of a tag set is random. With more than one
	// it can count a conflict several times.
	runtime.GOMAXPROCS(1)
	for batch := range slices.Chunk(runs, 50) {
		emits := make([]func(), len(batch))
		addresses := freeAddresses(len(batch))
		var wait sync.WaitGroup
		for i, run := range batch {
			wait.Go(func() {
				kind, in, out := run(addresses[i])
				emits[i] = func() { c.emit(kind, in, out) }
			})
		}
		wait.Wait()
		for _, emit := range emits {
			emit()
		}
	}
}

// Tally and the exporter for StatsD report once a second.
const reportWait = 3500 * time.Millisecond

// freeAddresses keeps every port until it has all of them, so that no two cases get the same one.
func freeAddresses(n int) (addresses []string) {
	for range n {
		free, err := net.Listen("tcp", "127.0.0.1:0")
		check(err)
		defer func() { check(free.Close()) }()
		addresses = append(addresses, free.Addr().String())
	}
	return addresses
}

func runPrometheus(record func(string) metrics.Handler, address, path string) any {
	record(address)
	time.Sleep(reportWait)
	if path == "" {
		path = "/metrics"
	}
	response, err := http.Get("http://" + address + path)
	check(err)
	body, err := io.ReadAll(response.Body)
	check(err)
	var lines []string
	for line := range strings.Lines(string(body)) {
		// Describes the process.
		if !strings.HasPrefix(line, "target_info{") {
			lines = append(lines, line)
		}
	}
	text := internal.ReplaceAllString(strings.Join(lines, ""), "$1 NUMBER")
	return []any{response.StatusCode, response.Header.Get("Content-Type"), text}
}

// statsdConns stay open until the process ends. Reporters can still send after they are stopped,
// and another case would receive that if it got the same port.
var statsdConns struct {
	sync.Mutex
	open []net.PacketConn
}

// runStatsd returns the last value of every gauge, the sum of every counter and all timers. For
// OpenTelemetry it returns the last value of counters, because it sends totals.
func runStatsd(record func(string) metrics.Handler, framework, separator string) any {
	conn, err := net.ListenPacket("udp", "127.0.0.1:0")
	check(err)
	statsdConns.Lock()
	statsdConns.open = append(statsdConns.open, conn)
	statsdConns.Unlock()
	received := make(chan []string)
	go func() {
		var packets []string
		buffer := make([]byte, 65536)
		for {
			n, _, err := conn.ReadFrom(buffer)
			if err != nil {
				received <- packets
				return
			}
			packets = append(packets, string(buffer[:n]))
		}
	}()
	handler := record(conn.LocalAddr().String())
	time.Sleep(reportWait)
	check(conn.SetReadDeadline(time.Now()))
	handler.Stop(log.NewNoopLogger())

	out := map[string]any{}
	for _, packet := range <-received {
		colon, bar := strings.LastIndex(packet, ":"), strings.LastIndex(packet, "|")
		name, value, kind := packet[:colon], packet[colon+1:bar], packet[bar+1:]
		if separator != "" {
			// Go writes tags in random order.
			suffix := bucket.FindString(name)
			parts := strings.Split(strings.TrimSuffix(name, suffix), separator)
			slices.Sort(parts[1:])
			name = strings.Join(parts, separator) + suffix
		}
		key := name + "|" + kind
		if kind == "ms" {
			list, _ := out[key].([]string)
			out[key] = append(list, value)
			continue
		}
		var n int64
		_, err := fmt.Sscan(value, &n)
		check(err)
		if strings.Contains(name, "tally.internal.") {
			n = 0
		}
		if total, ok := out[key].(int64); ok && kind == "c" && framework != "opentelemetry" {
			n += total
		}
		out[key] = n
	}
	return out
}
