package main

import (
	"fmt"
	"go/ast"
	"go/token"
	"slices"
	"strconv"

	"go.temporal.io/server/common/metrics"
)

func init() {
	commands["metrics"] = generateMetrics
	commands["tags"] = generateTags
}

const generatedNote = "// Generated from the Go source by .github/workflows/common-compat.yml. Do not edit.\n"

var metricTypes = map[string]string{
	"NewCounterDef":                "CounterDef",
	"NewGaugeDef":                  "GaugeDef",
	"NewTimerDef":                  "TimerDef",
	"NewBytesHistogramDef":         "HistogramDef",
	"NewDimensionlessHistogramDef": "HistogramDef",
}

var metricUnits = map[metrics.MetricUnit]string{
	"":                    "None",
	metrics.Dimensionless: "Dimensionless",
	metrics.Milliseconds:  "Milliseconds",
	metrics.Bytes:         "Bytes",
	metrics.Seconds:       "Seconds",
}

// metricModules has packages whose variables could be confused with those of common/metrics.
var metricModules = map[string]string{
	"common/metrics":          "",
	"common/callbacks":        "",
	"common/searchattribute":  "",
	"chasm/lib/callback":      "callback",
	"chasm/lib/nexusoperation": "nexus_operation",
	"common/persistence/visibility/store/query": "",
	// In go.temporal.io/auto-scaled-workers.
	"wci/metrics": "worker_controller",
}

type constant struct{ name, line string }

func printModule(doc, name, uses string, constants []constant) {
	seen := map[string]bool{}
	for _, c := range constants {
		if seen[c.name] {
			panic("two constants named " + name + "::" + c.name)
		}
		seen[c.name] = true
	}
	if name == "" {
		for _, c := range constants {
			fmt.Println(c.line)
		}
		return
	}
	fmt.Printf("\n/// %s\npub mod %s {\n%s", doc, name, uses)
	for _, c := range constants {
		fmt.Println(c.line)
	}
	fmt.Println("}")
}

// stringConstants returns the string constants of a file.
func stringConstants(file *ast.File) (out []constant) {
	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.CONST {
			continue
		}
		for _, spec := range gen.Specs {
			value := spec.(*ast.ValueSpec)
			for i, v := range value.Values {
				if s, ok := literal(v); ok {
					name := screaming(value.Names[i].Name)
					out = append(out, constant{name, fmt.Sprintf("pub const %s: &str = %s;", name, rustString(s))})
				}
			}
		}
	}
	return out
}

func literal(e ast.Expr) (string, bool) {
	l, ok := e.(*ast.BasicLit)
	if !ok || l.Kind != token.STRING {
		return "", false
	}
	s, err := strconv.Unquote(l.Value)
	check(err)
	return s, true
}

func generateMetrics(args []string) {
	registered := metrics.RustDefinitions()
	modules := map[string][]constant{}
	var names []constant
	visit := func(dir string, file *ast.File) {
		if dir == "common/metrics" {
			for _, c := range stringConstants(file) {
				names = append(names, c)
			}
		}
		if dir == "common/metrics/metricstest" {
			return
		}
		variables(file, func(name string, call *ast.CallExpr) {
			typ, ok := metricTypes[callee(call)]
			if !ok {
				return
			}
			metric, ok := literal(call.Args[0])
			if !ok {
				panic("the name of " + name + " is not a literal")
			}
			d, ok := registered[metric]
			if !ok {
				panic("not registered: " + metric)
			}
			delete(registered, metric)
			module, ok := metricModules[dir]
			if !ok {
				panic("name a Rust module for " + dir)
			}
			unit, ok := metricUnits[d.Unit]
			if !ok {
				panic("unknown unit " + string(d.Unit))
			}
			modules[module] = append(modules[module], constant{screaming(name), fmt.Sprintf(
				"pub const %s: %s = %s::new(%s, %s, Unit::%s);",
				screaming(name), typ, typ, rustString(d.Name), rustString(d.Description), unit)})
		})
	}
	for _, root := range args {
		sources(root, visit)
	}
	for name := range registered {
		panic("no variable found for " + name)
	}

	fmt.Print(generatedNote, "//! Every metric of the Go server, named like the Go variables.\n\n",
		"use super::{CounterDef, GaugeDef, HistogramDef, TimerDef, Unit};\n\n")
	printModule("", "", "", modules[""])
	delete(modules, "")
	var sorted []string
	for module := range modules {
		sorted = append(sorted, module)
	}
	slices.Sort(sorted)
	for _, module := range sorted {
		printModule("Metrics of the Go library of that name.", module, "use super::*;\n\n", modules[module])
	}
	printModule("Constant tag names and values, including those of the `operation` tag.", "names", "", names)
}

// firstKey returns the first string in a tag constructor, which is the key.
func firstKey(body *ast.BlockStmt, constants map[string]string) (key string) {
	ast.Inspect(body, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok || key != "" {
			return key == ""
		}
		if len(call.Args) > 1 {
			if s, ok := literal(call.Args[0]); ok {
				key = s
			} else if id, ok := call.Args[0].(*ast.Ident); ok {
				key = constants[id.Name]
			}
		}
		return key == ""
	})
	return key
}

func generateTags(args []string) {
	keys := map[string]string{"ERROR": "error", "LOGGING_CALL_AT": "logging-call-at"}
	var tags []constant
	values := map[string][]constant{}
	sources(args[0]+"/common/log/tag", func(_ string, file *ast.File) {
		constants := map[string]string{}
		for _, decl := range file.Decls {
			if gen, ok := decl.(*ast.GenDecl); ok && gen.Tok == token.CONST {
				for _, spec := range gen.Specs {
					value := spec.(*ast.ValueSpec)
					for i, v := range value.Values {
						if s, ok := literal(v); ok {
							constants[value.Names[i].Name] = s
						}
					}
				}
			}
		}
		for _, decl := range file.Decls {
			f, ok := decl.(*ast.FuncDecl)
			if !ok || f.Recv != nil {
				continue
			}
			key := firstKey(f.Body, constants)
			if key == "" {
				continue
			}
			name := screaming(f.Name.Name)
			if other, ok := keys[name]; ok && other != key {
				panic(name + " is both " + other + " and " + key)
			}
			keys[name] = key
		}
		variables(file, func(name string, call *ast.CallExpr) {
			value, ok := literal(call.Args[0])
			if !ok || len(call.Args) != 1 {
				panic("unexpected value of " + name)
			}
			module := snake(callee(call))
			values[module] = append(values[module], constant{screaming(name), fmt.Sprintf(
				"pub const %s: &str = %s;", screaming(name), rustString(value))})
		})
	})
	for name, key := range keys {
		tags = append(tags, constant{name, fmt.Sprintf("pub const %s: &str = %s;", name, rustString(key))})
	}
	slices.SortFunc(tags, func(a, b constant) int {
		if a.name < b.name {
			return -1
		}
		return 1
	})
	fmt.Print(generatedNote, "//! Field names of log lines, named like the Go functions that make the tags.\n\n")
	printModule("", "", "", tags)
	var sorted []string
	for module := range values {
		sorted = append(sorted, module)
	}
	slices.Sort(sorted)
	for _, module := range sorted {
		key, ok := keys[toScreaming(module)]
		if !ok {
			panic("no key for the values in " + module)
		}
		printModule("Values of `"+key+"`.", module, "", values[module])
	}
}
