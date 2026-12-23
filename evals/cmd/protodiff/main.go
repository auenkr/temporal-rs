// Command protodiff checks that the Go and Rust protobuf code agree. It works in three steps:
//
//  1. protodiff generate -dir D writes messages encoded by Go to D/go and the names of all message
//     types to D/types.txt.
//  2. rust/crates/temporal-proto/tests/go_compat.rs decodes them, compares the named cases with the
//     same messages built in Rust, and writes its own encodings to D/rust.
//  3. protodiff verify -dir D decodes the Rust encodings and compares them with the Go messages.
package main

import (
	"bytes"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

func main() {
	if len(os.Args) < 2 {
		fatal(errors.New("usage: protodiff generate|verify -dir <dir>"))
	}
	flags := flag.NewFlagSet(os.Args[1], flag.ExitOnError)
	dir := flags.String("dir", "", "exchange directory")
	_ = flags.Parse(os.Args[2:])
	if *dir == "" {
		fatal(errors.New("-dir is required"))
	}
	var err error
	switch os.Args[1] {
	case "generate":
		err = generate(*dir)
	case "verify":
		err = verify(*dir)
	default:
		err = fmt.Errorf("unknown command %q", os.Args[1])
	}
	if err != nil {
		fatal(err)
	}
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "protodiff:", err)
	os.Exit(1)
}

// messageTypes returns all Temporal messages, sorted by name.
func messageTypes() []protoreflect.MessageType {
	var types []protoreflect.MessageType
	protoregistry.GlobalTypes.RangeMessages(func(t protoreflect.MessageType) bool {
		d := t.Descriptor()
		if strings.HasPrefix(string(d.FullName()), "temporal.") && !d.IsMapEntry() {
			types = append(types, t)
		}
		return true
	})
	slices.SortFunc(types, func(a, b protoreflect.MessageType) int {
		return strings.Compare(string(a.Descriptor().FullName()), string(b.Descriptor().FullName()))
	})
	return types
}

func generate(dir string) error {
	goDir := filepath.Join(dir, "go")
	if err := os.MkdirAll(goDir, 0o755); err != nil {
		return err
	}
	write := func(caseName string, m proto.Message) error {
		data, err := proto.MarshalOptions{Deterministic: true}.Marshal(m)
		if err != nil {
			return fmt.Errorf("%s: %w", caseName, err)
		}
		file := fmt.Sprintf("%s@%s.bin", m.ProtoReflect().Descriptor().FullName(), caseName)
		return os.WriteFile(filepath.Join(goDir, file), data, 0o644)
	}

	var names strings.Builder
	files := 0
	types := messageTypes()
	for _, t := range types {
		fmt.Fprintln(&names, t.Descriptor().FullName())
		for caseName, m := range generated(t) {
			if err := write(caseName, m); err != nil {
				return err
			}
			files++
		}
	}
	for name, m := range namedCases() {
		if err := write("case-"+name, m); err != nil {
			return err
		}
		files++
	}
	fmt.Printf("wrote %d messages of %d types\n", files, len(types))
	return os.WriteFile(filepath.Join(dir, "types.txt"), []byte(names.String()), 0o644)
}

func verify(dir string) error {
	goFiles, err := fileNames(filepath.Join(dir, "go"))
	if err != nil {
		return err
	}
	rustFiles, err := fileNames(filepath.Join(dir, "rust"))
	if err != nil {
		return err
	}
	if len(goFiles) == 0 || !slices.Equal(goFiles, rustFiles) {
		return fmt.Errorf("Go wrote %d messages but Rust wrote %d, or their names differ", len(goFiles), len(rustFiles))
	}
	named := namedCases()
	identical, namedSeen, failures := 0, 0, 0
	for _, file := range goFiles {
		goData, err := os.ReadFile(filepath.Join(dir, "go", file))
		if err != nil {
			return err
		}
		rustData, err := os.ReadFile(filepath.Join(dir, "rust", file))
		if err != nil {
			return err
		}
		typeName, caseName, _ := strings.Cut(strings.TrimSuffix(file, ".bin"), "@")
		t, err := protoregistry.GlobalTypes.FindMessageByName(protoreflect.FullName(typeName))
		if err != nil {
			return fmt.Errorf("%s: %w", file, err)
		}
		if name, ok := strings.CutPrefix(caseName, "case-"); ok {
			namedSeen++
			if want := named[name]; want == nil {
				err = errors.New("unknown case")
			} else {
				err = compare(t, want, rustData)
			}
		} else {
			want := t.New().Interface()
			if err = proto.Unmarshal(goData, want); err == nil {
				err = compare(t, want, rustData)
			}
		}
		if err != nil {
			failures++
			if failures <= 20 {
				fmt.Fprintf(os.Stderr, "%s: %v\n", file, err)
			}
		}
		if bytes.Equal(goData, rustData) {
			identical++
		}
	}
	if namedSeen != len(named) {
		return fmt.Errorf("saw %d named cases, want %d", namedSeen, len(named))
	}
	if failures > 0 {
		return fmt.Errorf("%d of %d messages differ", failures, len(goFiles))
	}
	fmt.Printf("%d messages match (%d named cases, %d byte-identical)\n", len(goFiles), namedSeen, identical)
	return nil
}

func compare(t protoreflect.MessageType, want proto.Message, rustData []byte) error {
	got := t.New().Interface()
	if err := proto.Unmarshal(rustData, got); err != nil {
		return fmt.Errorf("decode Rust encoding: %w", err)
	}
	if !proto.Equal(want, got) {
		return fmt.Errorf("messages differ\n  Go:   %.500v\n  Rust: %.500v", want, got)
	}
	return nil
}

func fileNames(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir) // sorted
	if err != nil {
		return nil, err
	}
	names := make([]string, len(entries))
	for i, entry := range entries {
		names[i] = entry.Name()
	}
	return names, nil
}
