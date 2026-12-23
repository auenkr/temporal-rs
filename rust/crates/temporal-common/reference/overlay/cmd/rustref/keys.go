package main

import (
	"fmt"
	"go/ast"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"google.golang.org/protobuf/reflect/protoreflect"

	// Registers the settings of all services.
	_ "go.temporal.io/server/temporal"
)

func init() { commands["keys"] = generateKeys }

// modules are the Rust modules for settings outside constants.go. Several packages use the same
// variable names.
var modules = map[string]string{
	"common/dynamicconfig":              "",
	"common/nexus":                      "",
	"chasm/lib/activity":                "activity",
	"chasm/lib/callback":                "callback",
	"chasm/lib/flowcontrol/concurrency": "flow_control",
	"chasm/lib/namespacereplication":    "namespace_replication",
	"chasm/lib/nexusoperation":          "nexus_operation",
	"chasm/lib/scheduler":               "scheduler",
	"chasm/lib/worker":                  "worker",
	"chasm/lib/workflow":                "workflow",
	"service/history/configs":           "history",
	"service/history/hsm/callbacks":     "hsm_callback",
	"service/history/hsm/nexusoperations": "hsm_nexus_operation",
	"service/matching/fc":               "matching_flow_control",
	// In module go.temporal.io/auto-scaled-workers.
	"wci/client": "worker_controller",
}

// typeNames resolves struct names that are unclear without their package.
var typeNames = map[string]string{
	"health.Settings":         "HealthSettings",
	"health.Group":            "HealthGroup",
	"health.Thresholds":       "HealthThresholds",
	"internal.WorkerOptions":  "SdkWorkerOptions",
	"client.AWSIAMRoleRequest": "AwsIamRoleRequest",
	"client.GCPIAMServiceAccountRequest": "GcpIamServiceAccountRequest",
}

// custom has the settings whose conversion is written by hand in Rust.
var custom = map[string]struct{ typ, convert, def string }{
	"system.secondaryvisibilitywritingmode":     {"String", `|v| convert::string_enum(v, &["off", "on", "dual"])`, `|| "off".to_owned()`},
	"system.namespacereplicationtransportmode":  {"String", `|v| convert::string_enum(v, &["legacy", "shadow", "chasm"])`, `|| "legacy".to_owned()`},
	"frontend.httpallowedhosts":                 {"Regex", "convert::wildcard_list", "convert::match_anything"},
	"frontend.nexusrequestheadersblacklist":     {"Regex", "convert::wildcard_list", "converters::default_nexus_request_headers_blacklist"},
	"matching.enablefairness":                   {"GradualChange<bool>", "gradual_change", "|| GradualChange::fixed(false)"},
	"matching.spreadroutingbatchsize":           {"GradualChange<i64>", "gradual_change", "|| GradualChange::fixed(0)"},
	"matching.partitionscaler":                  {"SimplePartitionScalerSettings", "converters::simple_partition_scaler", "SimplePartitionScalerSettings::default"},
	"history.taskdlqerrorrules":                 {"Vec<converters::TaskDlqErrorRule>", "converters::task_dlq_error_rules", "Vec::new"},
	"history.enablehistoryreplicationratelimiter": {"converters::HistoryReplicationRateLimiterSettings", "converters::history_replication_rate_limiter", "|| converters::HistoryReplicationRateLimiterSettings { enabled: false, scope: None }"},
	"testing.failpointrules":                    {"converters::FailpointRules", "converters::failpoint_rules", "converters::FailpointRules::default"},
	"system.nexushttptraceconfig":               {"HttpClientTraceConfig", "converters::http_client_trace", "converters::default_http_client_trace"},
	"callback.allowedaddresses":                 {"converters::AddressMatchRules", "converters::allowed_addresses", "converters::AddressMatchRules::default"},
	"workflow.enabledcallbackkinds":             {"Vec<CallbackKind>", "converters::callback_kinds", ""},
	"activity.enabledcallbackkinds":             {"Vec<CallbackKind>", "converters::callback_kinds", ""},
	"nexusoperation.enabledcallbackkinds":       {"Vec<CallbackKind>", "converters::callback_kinds", ""},
	"nexusoperation.disallowedheaders":          {"Vec<String>", "convert::lower_case_list", ""},
	"component.nexusoperations.disallowedheaders": {"Vec<String>", "convert::lower_case_list", ""},
	"nexusoperation.trackedheaderprefixes":      {"Vec<String>", "convert::header_prefixes", ""},
	"nexusoperation.rejectedheaderprefixes":     {"Vec<String>", "convert::header_prefixes", ""},
	"nexusoperation.callback.endpoint.template": {"Option<Template>", "converters::callback_url_template", "|| None"},
}

// retryPolicyKey is converted from a struct to an interface, which Rust leaves to its readers.
const retryPolicyKey = "nexusoperation.retrypolicy"

type keyGenerator struct {
	structs map[string]string // definitions by Rust name
	types   map[string]reflect.Type
	order   []string
}

var (
	durationType = reflect.TypeFor[time.Duration]()
	timeType     = reflect.TypeFor[time.Time]()
	enumType     = reflect.TypeFor[protoreflect.Enum]()
	mapType      = reflect.TypeFor[map[string]any]()
)

func (g *keyGenerator) typ(t reflect.Type) string {
	if t == durationType {
		return "Duration"
	}
	if t == mapType {
		return "Map"
	}
	if _, ok := t.MethodByName("DynamicConfigParseHook"); ok || t.Implements(enumType) || t == timeType {
		panic("port the decoding of " + t.String())
	}
	switch t.Kind() {
	case reflect.Bool:
		return "bool"
	case reflect.Int:
		return "i64"
	case reflect.Int32:
		return "i32"
	case reflect.Float32:
		return "f32"
	case reflect.Float64:
		return "f64"
	case reflect.String:
		return "String"
	case reflect.Slice:
		return "Vec<" + g.typ(t.Elem()) + ">"
	case reflect.Pointer:
		return "Option<" + g.typ(t.Elem()) + ">"
	case reflect.Interface, reflect.Func, reflect.Chan:
		return "Opaque"
	case reflect.Struct:
		return g.structure(t)
	}
	panic("no Rust type for " + t.String())
}

func (g *keyGenerator) structure(t reflect.Type) string {
	name, ok := typeNames[t.String()]
	if !ok {
		name = camel(t.Name())
	}
	if known, ok := g.types[name]; ok {
		if known != t {
			panic(fmt.Sprintf("%v and %v are both %s", known, t, name))
		}
		return name
	}
	g.types[name] = t
	var out strings.Builder
	fmt.Fprintf(&out, "    pub struct %s {\n", name)
	for i := range t.NumField() {
		f := t.Field(i)
		if f.Anonymous {
			panic("embedded field in " + t.String())
		}
		if !f.IsExported() {
			continue
		}
		fmt.Fprintf(&out, "        pub %s: %s = %q,\n", snake(f.Name), g.typ(f.Type), decodeName(f))
	}
	out.WriteString("    }\n")
	g.structs[name] = out.String()
	g.order = append(g.order, name)
	return name
}

func decodeName(f reflect.StructField) string {
	tag, ok := f.Tag.Lookup("mapstructure")
	if !ok {
		return f.Name
	}
	if tag == "" || strings.Contains(tag, ",") || tag == "-" {
		panic("port the tag of " + f.Name)
	}
	return tag
}

func (g *keyGenerator) duration(d time.Duration) string {
	for _, unit := range []struct {
		size time.Duration
		name string
	}{{time.Hour, "hours"}, {time.Minute, "mins"}, {time.Second, "secs"}, {time.Millisecond, "millis"}} {
		if d != 0 && d%unit.size == 0 {
			return fmt.Sprintf("Duration::from_%s(%d)", unit.name, d/unit.size)
		}
	}
	if d == 0 {
		return "Duration::ZERO"
	}
	return fmt.Sprintf("Duration::from_nanos(%d)", d)
}

// value returns an expression for a default.
func (g *keyGenerator) value(v reflect.Value) string {
	t := v.Type()
	rust := g.typ(t)
	if v.IsZero() {
		switch t.Kind() {
		case reflect.Struct:
			return rust + "::default()"
		case reflect.Slice:
			return "Vec::new()"
		case reflect.Map:
			return "Map::new()"
		case reflect.Pointer:
			return "None"
		case reflect.Interface, reflect.Func, reflect.Chan:
			return "Opaque"
		case reflect.String:
			return "String::new()"
		}
	}
	switch rust {
	case "Duration":
		return g.duration(time.Duration(v.Int()))
	case "bool":
		return strconv.FormatBool(v.Bool())
	case "i64", "i32":
		return strconv.FormatInt(v.Int(), 10)
	case "f64":
		return rustFloat(v.Float(), 64)
	case "f32":
		return rustFloat(v.Float(), 32)
	case "String":
		return rustString(v.String()) + ".to_owned()"
	}
	switch t.Kind() {
	case reflect.Pointer:
		return "Some(" + g.value(v.Elem()) + ")"
	case reflect.Slice:
		var items []string
		for i := range v.Len() {
			items = append(items, g.value(v.Index(i)))
		}
		if len(items) == 0 {
			return "Vec::new()"
		}
		return "vec![" + strings.Join(items, ", ") + "]"
	case reflect.Map:
		if v.Len() == 0 {
			return "Map::new()"
		}
	case reflect.Struct:
		var fields []string
		zero := false
		for i := range t.NumField() {
			f := t.Field(i)
			if v.Field(i).IsZero() {
				zero = true
			} else if f.IsExported() {
				fields = append(fields, snake(f.Name)+": "+g.value(v.Field(i)))
			} else {
				panic("unexported field in the default " + t.String())
			}
		}
		if zero {
			fields = append(fields, "..Default::default()")
		}
		return rust + " { " + strings.Join(fields, ", ") + " }"
	}
	panic("no Rust value for " + t.String())
}

// function returns a function that makes a default.
func (g *keyGenerator) function(v reflect.Value) string {
	expr := g.value(v)
	if f, ok := strings.CutSuffix(expr, "()"); ok && strings.Count(expr, "(") == 1 && expr[0] != '"' {
		return f
	}
	return "|| " + expr
}

func (g *keyGenerator) constraints(c dynamicconfig.Constraints) string {
	var fields []string
	text := func(name, value string) {
		if value != "" {
			fields = append(fields, name+": "+rustString(value)+".to_owned()")
		}
	}
	text("namespace", c.Namespace)
	text("task_queue_name", c.TaskQueueName)
	c.Namespace, c.TaskQueueName = "", ""
	if c != (dynamicconfig.Constraints{TaskQueueType: enumspb.TASK_QUEUE_TYPE_UNSPECIFIED}) {
		panic("port constraints in defaults")
	}
	if len(fields) == 0 {
		return "Constraints::default()"
	}
	return "Constraints { " + strings.Join(fields, ", ") + ", ..Constraints::default() }"
}

type variable struct{ module, name string }

// settingVariables finds the variable of each lower-case key.
func settingVariables(roots []string) map[string]variable {
	found := map[string]variable{}
	visit := func(dir string, file *ast.File) {
		if dir == "chasm/lib/tests" {
			return // only in builds with the tag test_dep
		}
		variables(file, func(name string, call *ast.CallExpr) {
			f := callee(call)
			if !strings.HasPrefix(f, "New") || !strings.Contains(f, "Setting") || len(call.Args) < 3 {
				return
			}
			literal, ok := call.Args[0].(*ast.BasicLit)
			if !ok {
				return
			}
			key, err := strconv.Unquote(literal.Value)
			check(err)
			module, ok := modules[dir]
			if !ok {
				panic("name a Rust module for " + dir)
			}
			found[strings.ToLower(key)] = variable{module, screaming(name)}
		})
	}
	for _, root := range roots {
		sources(root, visit)
	}
	return found
}

// generateKeys takes the directories of the modules that define settings.
func generateKeys(args []string) {
	names := settingVariables(args)
	g := &keyGenerator{structs: map[string]string{}, types: map[string]reflect.Type{}}
	unused := map[string]bool{}
	for key := range custom {
		unused[key] = true
	}
	statics := map[string][]string{}
	var all []string
	paths := map[string]string{}

	for _, s := range dynamicconfig.RustSettings() {
		v, ok := names[s.Key]
		if !ok {
			panic("no variable found for " + s.Key)
		}
		delete(names, s.Key)
		var typ, constructor, arguments string
		c, isCustom := custom[s.Key]
		_, _, shortConverter := cutLast(s.Converter, ".")
		switch {
		case isCustom:
			delete(unused, s.Key)
			typ, constructor = c.typ, "with_converter"
			if t := s.Type; t.Kind() == reflect.Struct && !strings.Contains(typ, ":") && !strings.Contains(typ, "<") {
				g.structure(t)
			}
			def := c.def
			if def == "" {
				def = g.customDefault(s.Default)
			}
			arguments = c.convert + ", " + def
		case s.Key == retryPolicyKey:
			typ, constructor = "RetryPolicyConfig", "structure"
			arguments = "|| RetryPolicyConfig { initial_interval: Duration::from_secs(1), max_interval: Duration::from_hours(1) }"
		case s.Constrained != nil && isSimple(shortConverter):
			typ, constructor = g.typ(s.Type), "with_constrained_defaults"
			var defaults []string
			for _, d := range s.Constrained {
				defaults = append(defaults, "("+g.constraints(d.Constraints)+", "+g.value(d.Value)+")")
			}
			arguments = "|| vec![" + strings.Join(defaults, ", ") + "]"
		case s.Constrained == nil && isSimple(shortConverter):
			typ, constructor, arguments = g.typ(s.Type), "new", g.function(s.Default)
		case s.Constrained == nil && strings.Contains(s.Converter, "ConvertStructure"):
			typ, constructor, arguments = g.typ(s.Type), "structure", g.function(s.Default)
		default:
			panic(fmt.Sprintf("port the converter %s of %s", s.Converter, s.Key))
		}
		path := v.name
		if v.module != "" {
			path = v.module + "::" + v.name
		}
		if other, ok := paths[path]; ok {
			panic(fmt.Sprintf("%s and %s are both %s", other, s.Key, path))
		}
		paths[path] = s.Key
		all = append(all, path)
		statics[v.module] = append(statics[v.module], fmt.Sprintf(
			"pub static %s: Setting<%s, %s> = Setting::%s(%s, %s, %s);\n",
			v.name, typ, s.Precedence, constructor, rustString(s.Key), arguments, rustString(s.Description)))
	}
	for key := range unused {
		panic("no such setting: " + key)
	}
	for key := range names {
		panic("not registered: " + key)
	}

	out := os.Stdout
	fmt.Fprint(out, `// Generated from the Go source by .github/workflows/common-compat.yml. Do not edit.
//! Every setting of the Go server. Names are those of the Go variables; settings outside
//! `+"`common/dynamicconfig`"+` are in one module per Go package.

#![allow(unused_imports, reason = "modules share the imports")]

use regex::Regex;
use temporal_common::go::Duration;
use temporal_common::go::template::Template;

use crate::convert::Map;
use crate::converters::{self, CallbackKind};
use crate::gradual::gradual_change;
use crate::structure::Opaque;
use crate::{
    ChasmTaskType, Constraints, Destination, GenericSetting, Global, GradualChange, HistoryTaskType, Namespace,
    NamespaceId, Setting, ShardId, TaskQueue, convert,
};

`)
	fmt.Fprint(out, "crate::structures! {\n")
	g.structs["RetryPolicyConfig"] = "    pub struct RetryPolicyConfig {\n        pub initial_interval: Duration = \"InitialInterval\",\n        pub max_interval: Duration = \"MaxInterval\",\n    }\n"
	g.order = append(g.order, "RetryPolicyConfig")
	slices.Sort(g.order)
	for i, name := range g.order {
		if i > 0 {
			fmt.Fprintln(out)
		}
		fmt.Fprint(out, g.structs[name])
	}
	fmt.Fprint(out, "}\n\n")
	fmt.Fprint(out, strings.Join(statics[""], ""))
	var sorted []string
	for module := range statics {
		if module != "" {
			sorted = append(sorted, module)
		}
	}
	slices.Sort(sorted)
	for _, module := range sorted {
		fmt.Fprintf(out, "\npub mod %s {\n    use super::*;\n\n%s}\n", module, strings.Join(statics[module], ""))
	}
	fmt.Fprint(out, "\n/// Sorted by key.\npub static ALL: &[&dyn GenericSetting] = &[\n")
	for _, path := range all {
		fmt.Fprintf(out, "    &%s,\n", path)
	}
	fmt.Fprint(out, "];\n")
}

// customDefault handles lists of strings and callback kinds.
func (g *keyGenerator) customDefault(v reflect.Value) string {
	if v.Kind() != reflect.Slice || v.Type().Elem().Kind() != reflect.String {
		panic("no Rust default for " + v.Type().String())
	}
	if v.Len() == 0 {
		return "Vec::new"
	}
	var items []string
	for i := range v.Len() {
		s := v.Index(i).String()
		if v.Type().Elem().Name() == "Kind" {
			items = append(items, "CallbackKind::"+strings.ToUpper(s[:1])+s[1:])
		} else {
			items = append(items, rustString(s)+".to_owned()")
		}
	}
	return "|| vec![" + strings.Join(items, ", ") + "]"
}

func isSimple(converter string) bool {
	switch converter {
	case "convertBool", "convertInt", "convertFloat", "convertString", "convertDuration", "convertMap":
		return true
	}
	return false
}

func cutLast(s, sep string) (string, bool, string) {
	i := strings.LastIndex(s, sep)
	if i < 0 {
		return "", false, s
	}
	return s[:i], true, s[i+len(sep):]
}
