package main

import (
	"os"
	"path/filepath"
	"testing"

	"google.golang.org/protobuf/proto"
)

func TestVerifyDetectsDifferences(t *testing.T) {
	dir := t.TempDir()
	if err := generate(dir); err != nil {
		t.Fatal(err)
	}
	goDir, rustDir := filepath.Join(dir, "go"), filepath.Join(dir, "rust")
	if err := os.CopyFS(rustDir, os.DirFS(goDir)); err != nil {
		t.Fatal(err)
	}
	if err := verify(dir); err != nil {
		t.Fatalf("identical directories: %v", err)
	}

	target := filepath.Join(rustDir, "temporal.server.api.token.v1.Task@case-task-token.bin")
	if err := os.WriteFile(target, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := verify(dir); err == nil {
		t.Fatal("a lost message was not detected")
	}
	if err := os.Remove(target); err != nil {
		t.Fatal(err)
	}
	if err := verify(dir); err == nil {
		t.Fatal("a missing file was not detected")
	}
}

func TestGenerationIsReproducible(t *testing.T) {
	for _, messageType := range messageTypes() {
		again := map[string]proto.Message{}
		for name, m := range generated(messageType) {
			again[name] = m
		}
		for name, m := range generated(messageType) {
			if !proto.Equal(m, again[name]) {
				t.Fatalf("%s@%s differs", messageType.Descriptor().FullName(), name)
			}
		}
	}
}
