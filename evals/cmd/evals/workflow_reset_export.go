package main

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"strings"

	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/log"
	"gopkg.in/yaml.v3"
)

type resetSetting string

const (
	resetUnknown  resetSetting = "unknown"
	resetEnabled  resetSetting = "enabled"
	resetDisabled resetSetting = "disabled"
	resetKey                   = "history.enableResetWorkflowRequestIdDeduplication"
)

// Accept a complete dynamic-config YAML snapshot, never a partial key dump.
// Restrict the reset rules to the unambiguous subset shared by both loaders.
func readResetExport(path, namespace string) (resetSetting, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return resetUnknown, err
	}
	return resolveResetExport(data, namespace)
}

func resolveResetExport(data []byte, namespace string) (resetSetting, error) {
	var doc map[string]any
	decoder := yaml.NewDecoder(bytes.NewReader(data))
	if namespace == "" || decoder.Decode(&doc) != nil || doc == nil || decoder.Decode(new(any)) != io.EOF {
		return resetUnknown, fmt.Errorf("need a namespace and one complete dynamic-config mapping")
	}
	found := false
	for key, raw := range doc {
		if !strings.EqualFold(key, resetKey) {
			continue
		}
		rules, ok := raw.([]any)
		if found || !ok || len(rules) == 0 {
			return resetUnknown, fmt.Errorf("duplicate or invalid reset key")
		}
		found = true
		seen := map[string]bool{}
		for _, item := range rules {
			rule, _ := item.(map[string]any)
			if _, ok := rule["value"].(bool); !ok {
				return resetUnknown, fmt.Errorf("expected boolean reset value")
			}
			scope := ""
			for field, value := range rule {
				if field == "value" {
					continue
				}
				constraints, ok := value.(map[string]any)
				if field != "constraints" || !ok || len(constraints) > 1 {
					return resetUnknown, fmt.Errorf("unsupported reset rule")
				}
				if len(constraints) == 1 {
					scope, _ = constraints["namespace"].(string)
					if scope == "" {
						return resetUnknown, fmt.Errorf("expected namespace constraint")
					}
				}
			}
			if seen[scope] {
				return resetUnknown, fmt.Errorf("ambiguous reset scope")
			}
			seen[scope] = true
		}
	}
	loaded := dynamicconfig.LoadYamlFile(data)
	if loaded.Err() != nil || len(loaded.Warnings) != 0 {
		return resetUnknown, fmt.Errorf("dynamic-config loader reported errors or warnings")
	}
	client := dynamicconfig.StaticClient{}
	for key, values := range loaded.Map {
		client[key] = values
	}
	collection := dynamicconfig.NewCollection(client, log.NewNoopLogger())
	if dynamicconfig.EnableResetWorkflowRequestIDDeduplication.Get(collection)(namespace) {
		return resetEnabled, nil
	}
	return resetDisabled, nil
}
