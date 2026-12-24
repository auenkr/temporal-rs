package main

import (
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"text/template"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
)

func init() { commands["settings"] = generateSettings }

// failpointRules is not ported.
const failpointRules = "testing.failpointrules"

// generateSettings looks every setting up in random configuration files.
func generateSettings(args []string) {
	c := newCases(args)
	for _, s := range dynamicconfig.RustSettings() {
		if s.Key == failpointRules {
			continue
		}
		c.lookups(s, "{}")
		for range 12 {
			c.lookups(s, c.file(s, c.IntN(7)))
		}
		// Long lists are searched differently.
		c.lookups(s, c.file(s, 33+c.IntN(40)))
	}
	c.gradualChanges()
}

func quoted(s string) string {
	b, err := json.Marshal(s)
	check(err)
	return string(b)
}

var (
	namespaces   = []string{"", "ns", "NS", "ns2", "名前空間", strings.Repeat("long", 100)}
	queues       = []string{"", "tq", "ns", "/_sys/tq/1", "タスク"}
	destinations = []string{"", "ns", "dest", "http://host:1/ä"}
	chasmTypes   = []string{"", "activity.dispatch", "scheduler.invoke"}
	shards       = []int32{0, 1, 2, 77, -1}
	historyTypes = []enumsspb.TaskType{
		enumsspb.TASK_TYPE_UNSPECIFIED, enumsspb.TASK_TYPE_TRANSFER_WORKFLOW_TASK, enumsspb.TASK_TYPE_VISIBILITY_START_EXECUTION,
	}
	queueTypes = []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_WORKFLOW, enumspb.TASK_QUEUE_TYPE_ACTIVITY, enumspb.TASK_QUEUE_TYPE_NEXUS}
)

// combinations has the constraints that a lookup of each precedence tries.
var combinations = map[string][][]string{
	"Global":          {{}},
	"Namespace":       {{"namespace"}, {}},
	"NamespaceId":     {{"namespaceId"}, {}},
	"TaskQueue":       {{"namespace", "taskQueueName", "taskType"}, {"namespace", "taskQueueName"}, {"taskQueueName"}, {"namespace"}, {}},
	"ShardId":         {{"shardId"}, {}},
	"HistoryTaskType": {{"historyTaskType"}, {}},
	"Destination":     {{"namespace", "destination"}, {"destination"}, {"namespace"}, {}},
	"ChasmTaskType":   {{"chasmTaskType"}, {}},
}

// constraint returns a valid value for a constraint in a file.
func (c *cases) constraint(name string) string {
	switch name {
	case "namespace", "namespaceId":
		return quoted(pick(c, namespaces...))
	case "taskQueueName":
		return quoted(pick(c, queues...))
	case "destination":
		return quoted(pick(c, destinations...))
	case "chasmTaskType":
		return quoted(pick(c, chasmTypes...))
	case "taskType":
		t := pick(c, queueTypes...)
		return pick(c, fmt.Sprint(int(t)), quoted(t.String()), quoted("TASK_QUEUE_TYPE_"+strings.ToUpper(t.String())))
	case "historyTaskType":
		t := pick(c, historyTypes[1:]...)
		return pick(c, fmt.Sprint(int(t)), quoted(t.String()))
	case "shardId":
		return fmt.Sprint(pick(c, shards...))
	}
	panic(name)
}

// file returns a configuration file with values for one setting.
func (c *cases) file(s dynamicconfig.RustSetting, values int) string {
	key := pick(c, s.Key, strings.ToUpper(s.Key))
	if values == 0 {
		return quoted(key) + ": []\n"
	}
	var out strings.Builder
	fmt.Fprintf(&out, "%s:\n", quoted(key))
	for range values {
		names := pick(c, combinations[s.Precedence]...)
		if c.chance(12) {
			names = pick(c, []string{"namespace", "shardId"}, []string{"taskQueueName"}, []string{"taskType"},
				[]string{"historyTaskType"}, []string{"namespaceId", "chasmTaskType"})
		}
		var constraints []string
		for _, name := range names {
			constraints = append(constraints, pick(c, name, strings.ToLower(name))+": "+c.constraint(name))
		}
		if c.chance(150) {
			constraints = append(constraints, pick(c, "namespace: 1", "shardId: x", "taskType: 0", "taskType: Unknown",
				"historyTaskType: Unspecified", "historyTaskType: 1.5", "destination: [a]", "nonsense: 1"))
			constraints = constraints[len(constraints)-1:]
		}
		value := c.yaml(s.Type, 0)
		if c.chance(10) {
			value = pick(c, "~", "1", "-7", "text", "\"5s\"", "[]", "{}", "[a, 1]", "{a: 1}", "0.5", "true", "\"\"", "{a: {1: 2}}", "2020-01-02")
		} else if special := c.special(s.Key); special != "" && !c.chance(6) {
			value = special
		}
		fmt.Fprintf(&out, "  - value: %s\n", value)
		if len(constraints) > 0 || c.chance(2) {
			fmt.Fprintf(&out, "    constraints: {%s}\n", strings.Join(constraints, ", "))
		}
	}
	return out.String()
}

// special returns values for settings with conversions of their own.
func (c *cases) special(key string) string {
	switch key {
	case "system.secondaryvisibilitywritingmode":
		return pick(c, "\"off\"", "\"on\"", "dual", "Dual")
	case "system.namespacereplicationtransportmode":
		return pick(c, "legacy", "shadow", "chasm", "\"\"")
	case "nexusoperation.retrypolicy":
		return pick(c, "{InitialInterval: 5s}", "{initialinterval: 100ms, MaxInterval: 2}", "{MaxInterval: 1m}", "{MaxInterval: x}")
	case "history.enablehistoryreplicationratelimiter":
		return pick(c, "true", "\"false\"", "{enabled: true, scope: all}", "{Enabled: true, Scope: openForceReplication}",
			"{Enabled: true}", "{Scope: some}")
	case "history.taskdlqerrorrules":
		return pick(c, "[]", "[{ErrorPattern: \"a.*b\"}]", "[{ErrorPattern: \"\"}]", "[{ErrorPattern: \"(\"}]",
			"[{ErrorPattern: x, TaskTypes: [TASK_TYPE_TRANSFER_WORKFLOW_TASK], MinAttempts: 5, MinDelay: 2h, ExpiryTime: \"2027-01-15T20:00:00Z\"}]",
			"[{ErrorPattern: x, TaskTypes: [Nope]}]", "[{ErrorPattern: x, MinAttempts: -1}]", "[{ErrorPattern: x, Namespaces: [a, b], ExpiryTime: 0}]")
	case "callback.allowedaddresses":
		return pick(c, "[]", "[{Pattern: \"*.example.com:80\", AllowInsecure: true}]", "[{Pattern: \"*\"}, {Pattern: \"a?b\"}]",
			"[{Pattern: \"\"}]", "[{AllowInsecure: true}]", "{Pattern: a}")
	case "workflow.enabledcallbackkinds", "activity.enabledcallbackkinds", "nexusoperation.enabledcallbackkinds":
		return pick(c, "[]", "[nexus]", "[Nexus, nexusHandler]", "[NexusHandler]", "[nexusHandler, nexus]", "[a]")
	case "nexusoperation.callback.endpoint.template":
		return pick(c, "\"http://host/{{.NamespaceName}}/x\"", "\"{{.NamespaceID}}\"", "\"\"", "\"{{\"", "\"unset\"")
	case "frontend.httpallowedhosts", "frontend.nexusrequestheadersblacklist":
		return pick(c, "[]", "[\"*.example.com\", localhost]", "[\"a+b\", \"x|y\"]", "[\"*\"]", "[ä]", "text")
	}
	return ""
}

var plainInts = []string{"0", "1", "-1", "10", "4096", "0x1F", "010", "0o17", "1_000", "2147483648", "9223372036854775807", "18446744073709551615"}

// yaml returns a value that mostly fits the type.
func (c *cases) yaml(t reflect.Type, depth int) string {
	switch {
	case t == durationType:
		return pick(c, "10s", "\"1h30m\"", "5", "1.5", "\"7\"", "\"0.5\"", "-3s", "100ms", "1d", "\"\"", "soon", "0", "1.5h", "10us")
	case t == timeType:
		return pick(c, "2024-05-06T07:08:09Z", "\"2024-05-06T07:08:09.123456Z\"", "\"2024-05-06T07:08:09+02:00\"",
			"1700000000", "1700000000.25", "yesterday", "0", "\"2024-05-06\"")
	case t == reflect.TypeFor[*regexp.Regexp]():
		return "[a, \"b*\"]"
	case t == mapType:
		return pick(c, "{}", "{a: 1, B: [x, 2.5, ~], c: {d: true}}", "{workflow: 5s}", "{1: a}")
	}
	switch t.Kind() {
	case reflect.Bool:
		return pick(c, "true", "false", "True", "yes", "off", "\"true\"", "\"F\"", "\"1\"", "1")
	case reflect.Int, reflect.Int32, reflect.Int64:
		if c.chance(2) {
			return strconv.Itoa(c.IntN(100000) - 1000)
		}
		return pick(c, append([]string{"1.0", "1e3", "\"3\"", "2.7"}, plainInts...)...)
	case reflect.Float32, reflect.Float64:
		if c.chance(2) {
			return strconv.FormatFloat(c.Float64()*math.Pow(10, float64(c.IntN(20)-10)), 'g', -1, 64)
		}
		return pick(c, append([]string{"0.5", ".5", "1e3", "1E-7", "-0.0", ".inf", "\"1\"", "1."}, plainInts...)...)
	case reflect.String:
		return pick(c, quoted(c.text()), "plain", "\"\"", "'it''s'", "5", "null", "~", "a b")
	case reflect.Pointer:
		if c.chance(5) {
			return "~"
		}
		return c.yaml(t.Elem(), depth)
	case reflect.Slice:
		var items []string
		for range c.IntN(4) {
			items = append(items, c.yaml(t.Elem(), depth+1))
		}
		return "[" + strings.Join(items, ", ") + "]"
	case reflect.Struct:
		var fields []string
		for i := range t.NumField() {
			if f := t.Field(i); f.IsExported() && !c.chance(3) {
				name := decodeName(f)
				name = pick(c, name, name, strings.ToLower(name), strings.ToUpper(name))
				fields = append(fields, name+": "+c.yaml(f.Type, depth+1))
			}
		}
		if c.chance(6) {
			fields = append(fields, "Unknown: 1")
		}
		return "{" + strings.Join(fields, ", ") + "}"
	}
	return "~"
}

func (c *cases) lookups(s dynamicconfig.RustSetting, yaml string) {
	loader := dynamicconfig.LoadYamlFile([]byte(yaml))
	out := object{"errors": len(loader.Errors), "warnings": len(loader.Warnings)}
	in := object{"key": s.Key, "yaml": yaml}
	if len(loader.Errors) == 0 {
		client := dynamicconfig.StaticClient{}
		for key, values := range loader.Map {
			client[key] = values
		}
		collection := dynamicconfig.NewCollection(client, log.NewNoopLogger())
		get := reflect.ValueOf(s.Setting).MethodByName("Get").Call([]reflect.Value{reflect.ValueOf(collection)})[0]
		var asked, found []any
		for range 8 {
			constraints, args := c.lookupArgs(s.Precedence)
			for i := range args {
				args[i] = args[i].Convert(get.Type().In(i))
			}
			asked = append(asked, constraints)
			found = append(found, dump(get.Call(args)[0]))
			if len(args) == 0 {
				break
			}
		}
		in["lookups"], out["values"] = asked, found
	}
	c.emit("setting", in, out)
}

func (c *cases) lookupArgs(precedence string) (object, []reflect.Value) {
	switch precedence {
	case "Global":
		return object{}, nil
	case "Namespace":
		n := pick(c, namespaces...)
		return object{"namespace": n}, []reflect.Value{reflect.ValueOf(n)}
	case "NamespaceId":
		n := pick(c, namespaces...)
		return object{"namespace_id": n}, []reflect.Value{reflect.ValueOf(n)}
	case "TaskQueue":
		n, q, t := pick(c, namespaces...), pick(c, queues...), pick(c, queueTypes...)
		return object{"namespace": n, "task_queue_name": q, "task_queue_type": t},
			[]reflect.Value{reflect.ValueOf(n), reflect.ValueOf(q), reflect.ValueOf(t)}
	case "ShardId":
		s := pick(c, shards...)
		return object{"shard_id": s}, []reflect.Value{reflect.ValueOf(s)}
	case "HistoryTaskType":
		t := pick(c, historyTypes...)
		return object{"task_type": t}, []reflect.Value{reflect.ValueOf(t)}
	case "Destination":
		n, d := pick(c, namespaces...), pick(c, destinations...)
		return object{"namespace": n, "destination": d}, []reflect.Value{reflect.ValueOf(n), reflect.ValueOf(d)}
	case "ChasmTaskType":
		t := pick(c, chasmTypes...)
		return object{"chasm_task_type": t}, []reflect.Value{reflect.ValueOf(t)}
	}
	panic(precedence)
}

// dump shows a value of a setting like the trait Dump in Rust.
func dump(v reflect.Value) any {
	if !v.IsValid() {
		return nil
	}
	if v.CanInterface() {
		switch x := v.Interface().(type) {
		case *regexp.Regexp:
			return x.String()
		case *template.Template:
			if x == nil {
				return nil
			}
			return x.Root.String()
		case time.Time:
			return timeText(x)
		case time.Duration:
			return int64(x)
		}
	}
	switch v.Kind() {
	case reflect.Bool:
		return v.Bool()
	case reflect.Int, reflect.Int32, reflect.Int64:
		return v.Int()
	case reflect.Uint64:
		return v.Uint()
	case reflect.Float32, reflect.Float64:
		if f := v.Float(); math.IsInf(f, 0) || math.IsNaN(f) {
			return strconv.FormatFloat(f, 'g', -1, 64)
		}
		return v.Float()
	case reflect.String:
		return v.String()
	case reflect.Slice:
		out := make([]any, v.Len())
		for i := range out {
			out[i] = dump(v.Index(i))
		}
		return out
	case reflect.Map:
		out := object{}
		for _, key := range v.MapKeys() {
			out[fmt.Sprint(key.Interface())] = dump(v.MapIndex(key))
		}
		return out
	case reflect.Pointer:
		if v.IsNil() {
			return nil
		}
		return dump(v.Elem())
	case reflect.Interface:
		if v.IsNil() {
			return nil
		}
		if policy := v.Elem(); policy.Type().String() == "*backoff.ExponentialRetryPolicy" {
			return object{
				"InitialInterval": policy.Elem().FieldByName("initialInterval").Int(),
				"MaxInterval":     policy.Elem().FieldByName("maximumInterval").Int(),
			}
		}
		return dump(v.Elem())
	case reflect.Struct:
		out := object{}
		for i := range v.NumField() {
			if f := v.Type().Field(i); f.IsExported() {
				out[decodeName(f)] = dump(v.Field(i))
			}
		}
		return out
	case reflect.Func, reflect.Chan:
		return nil
	}
	panic("cannot show " + v.Type().String())
}

// timeText uses as many digits as chrono.
func timeText(t time.Time) string {
	switch n := t.Nanosecond(); {
	case n == 0:
		return t.Format(time.RFC3339)
	case n%1e6 == 0:
		return t.Format("2006-01-02T15:04:05.000Z07:00")
	case n%1e3 == 0:
		return t.Format("2006-01-02T15:04:05.000000Z07:00")
	}
	return t.Format("2006-01-02T15:04:05.000000000Z07:00")
}

func (c *cases) gradualChanges() {
	for range 5000 {
		start := time.Unix(1700000000+c.Int64N(1e8), c.Int64N(1e9)).UTC()
		window := pick(c, 0, -1, 1, 2, time.Second, time.Hour, 400*24*time.Hour, time.Duration(c.Int64N(1e17)))
		change := dynamicconfig.GradualChange[int]{Old: 1, New: 2, Start: start, End: start.Add(window)}
		key := c.text()
		when := change.When([]byte(key))
		var asked []int64
		var values []int
		for _, at := range []time.Time{
			start, start.Add(-1), start.Add(1), change.End, change.End.Add(-1), when, when.Add(-1),
			start.Add(time.Duration(c.Float64() * float64(window))),
		} {
			asked = append(asked, at.UnixNano())
			values = append(values, change.Value([]byte(key), at))
		}
		c.emit("gradual_change", []any{start.UnixNano(), change.End.UnixNano(), key, asked},
			object{"when": when.UnixNano(), "values": values})
	}
	for range 5000 {
		key, percent := c.text(), c.IntN(110)-5
		c.emit("rollout", []any{key, percent}, dynamicconfig.RolloutAccepts([]byte(key), percent))
	}
}
