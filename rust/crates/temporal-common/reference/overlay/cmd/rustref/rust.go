package main

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"unicode"
)

// words splits a Go identifier: a word starts at an upper-case letter after a lower-case letter or
// digit, and at the last letter of a run of capitals that a lower-case letter follows.
func words(name string) []string {
	var out []string
	runes := []rune(name)
	start := 0
	for i := 1; i < len(runes); i++ {
		prev, cur := runes[i-1], runes[i]
		if !unicode.IsUpper(cur) {
			continue
		}
		if !unicode.IsUpper(prev) || i+1 < len(runes) && unicode.IsLower(runes[i+1]) {
			out = append(out, string(runes[start:i]))
			start = i
		}
	}
	return append(out, string(runes[start:]))
}

func snake(name string) string {
	s := strings.ToLower(strings.Join(words(name), "_"))
	switch s = strings.ReplaceAll(s, "__", "_"); s {
	case "type", "match", "move", "ref", "use", "where", "async", "await":
		return "r#" + s
	}
	return s
}

func screaming(name string) string {
	return strings.ToUpper(strings.ReplaceAll(strings.Join(words(name), "_"), "__", "_"))
}

func camel(name string) string {
	var out strings.Builder
	for _, w := range words(name) {
		out.WriteString(strings.ToUpper(w[:1]) + strings.ToLower(w[1:]))
	}
	return out.String()
}

func rustString(s string) string {
	var out strings.Builder
	out.WriteByte('"')
	for _, c := range s {
		switch {
		case c == '"' || c == '\\':
			out.WriteRune('\\')
			out.WriteRune(c)
		case c == '\n':
			out.WriteString(`\n`)
		case c == '\t':
			out.WriteString(`\t`)
		case unicode.IsControl(c):
			fmt.Fprintf(&out, `\u{%x}`, c)
		default:
			out.WriteRune(c)
		}
	}
	out.WriteByte('"')
	return out.String()
}

func rustFloat(f float64, bits int) string {
	s := strconv.FormatFloat(f, 'f', -1, bits)
	if !strings.Contains(s, ".") {
		s += ".0"
	}
	return s
}

// sources calls f for every Go file below root that is not a test.
func sources(root string, f func(dir string, file *ast.File)) {
	files := token.NewFileSet()
	check(filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if d.Name() == "testdata" || path == filepath.Join(root, "tests") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(files, path, nil, 0)
		if err != nil {
			return err
		}
		dir, err := filepath.Rel(root, filepath.Dir(path))
		if err != nil {
			return err
		}
		f(filepath.ToSlash(dir), file)
		return nil
	}))
}

// callee returns the name of a called function without package and type arguments.
func callee(call *ast.CallExpr) string {
	fun := call.Fun
	switch f := fun.(type) {
	case *ast.IndexExpr:
		fun = f.X
	case *ast.IndexListExpr:
		fun = f.X
	}
	switch f := fun.(type) {
	case *ast.Ident:
		return f.Name
	case *ast.SelectorExpr:
		return f.Sel.Name
	}
	return ""
}

// variables calls f for every package-level variable that a function call initializes.
func variables(file *ast.File, f func(name string, call *ast.CallExpr)) {
	for _, decl := range file.Decls {
		gen, ok := decl.(*ast.GenDecl)
		if !ok || gen.Tok != token.VAR {
			continue
		}
		for _, spec := range gen.Specs {
			value := spec.(*ast.ValueSpec)
			if len(value.Names) != len(value.Values) {
				continue
			}
			for i, name := range value.Names {
				if call, ok := value.Values[i].(*ast.CallExpr); ok {
					f(name.Name, call)
				}
			}
		}
	}
}

// toScreaming converts a snake case name.
func toScreaming(name string) string {
	return strings.ToUpper(strings.TrimPrefix(name, "r#"))
}
