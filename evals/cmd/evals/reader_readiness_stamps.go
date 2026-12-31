package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"go.temporal.io/server/common/dynamicconfig"
	"gopkg.in/yaml.v3"
)

const retryStampKey = "system.enableActivityRetryStampIncrement"

func readerReadinessCommand(args []string, in io.Reader, out, diagnostics io.Writer) error {
	if len(args) == 0 {
		return readerReadiness(in, out)
	}
	if len(args) != 3 || args[0] != "--retry-stamps" {
		return fmt.Errorf("usage: reader-readiness [--retry-stamps source.yaml destination.yaml] < snapshot.json")
	}
	readerErr := readerReadiness(in, out)
	blocked := false
	for i, owner := range []string{"source", "destination"} {
		data, err := os.ReadFile(args[i+1])
		status := "unknown (cannot read config export)"
		if err == nil {
			status = retryStampStatus(data)
		}
		fmt.Fprintf(diagnostics, "%s History %s: %s\n", owner, retryStampKey, status)
		blocked = blocked || status != "enabled"
	}
	if blocked {
		return errors.Join(readerErr, errors.New("retry handoff blocked: confirm one global boolean true on both owners before failure"))
	}
	return readerErr
}

// Only certify one unambiguous global boolean. Do not guess which override
// wins or print raw loader errors that may contain unrelated configuration.
func retryStampStatus(data []byte) string {
	var config map[string]any
	dec := yaml.NewDecoder(bytes.NewReader(data))
	if dec.Decode(&config) != nil || config == nil || dec.Decode(new(any)) != io.EOF || dynamicconfig.LoadYamlFile(data).Err() != nil {
		return "unknown (invalid or incomplete YAML export)"
	}
	var entries []any
	found := false
	for key, raw := range config {
		if !strings.EqualFold(key, retryStampKey) {
			continue
		}
		if found {
			return "unknown (duplicate setting)"
		}
		found = true
		entries, _ = raw.([]any)
	}
	if !found {
		return "unsafe (setting absent, default false)"
	}
	if len(entries) != 1 {
		return "unknown (expected one global entry)"
	}
	entry, _ := entries[0].(map[string]any)
	for key, raw := range entry {
		if key == "value" {
			continue
		}
		if constraints, ok := raw.(map[string]any); key != "constraints" || !ok || len(constraints) != 0 {
			return "unknown (unsupported field or constraints)"
		}
	}
	value, ok := entry["value"].(bool)
	if !ok {
		return "unknown (expected boolean value)"
	}
	if !value {
		return "unsafe (explicit false)"
	}
	return "enabled"
}
