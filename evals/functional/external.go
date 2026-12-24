package testcore

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"go.temporal.io/server/common/config"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/membership/static"
	"go.temporal.io/server/common/primitives"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"gopkg.in/yaml.v3"
)

// externalServer runs some services of a test cluster in another process. Copied into
// tests/testcore for the run, see doc/memory/functional-tests.md.
//
//	TEMPORAL_TEST_EXTERNAL_SERVICES  comma separated service names
//	TEMPORAL_TEST_EXTERNAL_SERVER    program, started as PROGRAM CONFIG SERVICES ADDRESSES
//	TEMPORAL_TEST_EXTERNAL_LOGS      directory for its logs
type externalServer struct {
	services []string
	dc       *dynamicconfig.MemoryClient

	lock sync.Mutex
	// All keys that were ever overridden. The first message has their values.
	keys    map[dynamicconfig.Key]bool
	input   *bufio.Writer
	close   func() error
	answers chan string
	ready   chan struct{}
	exited  chan struct{}
	exitErr error
}

const externalTimeout = 60 * time.Second

func newExternalServer(dc *dynamicconfig.MemoryClient) *externalServer {
	names := os.Getenv("TEMPORAL_TEST_EXTERNAL_SERVICES")
	if names == "" {
		return nil
	}
	e := &externalServer{
		services: strings.Split(names, ","),
		dc:       dc,
		keys:     map[dynamicconfig.Key]bool{},
		answers:  make(chan string),
		ready:    make(chan struct{}),
		exited:   make(chan struct{}),
	}
	// Called before the function that changes a setting returns.
	dc.Subscribe(func(changed map[dynamicconfig.Key][]dynamicconfig.ConstrainedValue) {
		e.lock.Lock()
		defer e.lock.Unlock()
		for key := range changed {
			e.keys[key] = true
			if e.input != nil {
				if err := e.sendLocked(key); err != nil {
					// Tests must not go on with other settings than they expect.
					panic(fmt.Sprintf("external server: %v", err))
				}
			}
		}
	})
	return e
}

// sendLocked sends the current values of keys and waits until they are in effect.
func (e *externalServer) sendLocked(keys ...dynamicconfig.Key) error {
	message := map[string][]map[string]any{}
	for _, key := range keys {
		// Not the values of the event, because events of concurrent changes can swap places.
		list := []map[string]any{}
		for _, cv := range e.dc.GetValue(key) {
			value, err := plainValue(reflect.ValueOf(cv.Value))
			if err != nil {
				return fmt.Errorf("%s: %w", key, err)
			}
			list = append(list, map[string]any{"constraints": plainConstraints(cv.Constraints), "value": value})
		}
		message[key.String()] = list
	}
	line, err := json.Marshal(message)
	if err != nil {
		return err
	}
	_, err = e.input.Write(append(line, '\n'))
	if err = errors.Join(err, e.input.Flush()); err != nil {
		select {
		case <-e.exited:
			// Tests may change settings while the cluster is shutting down.
			return nil
		case <-time.After(time.Second):
			return err
		}
	}
	select {
	case answer := <-e.answers:
		if answer != "ok" {
			return errors.New(answer)
		}
		return nil
	case <-e.exited:
		return nil
	case <-time.After(externalTimeout):
		return errors.New("no answer to a changed setting")
	}
}

// start runs the external services and returns the names of the others.
func (e *externalServer) start(cfg *config.Config, names []string, hosts map[primitives.ServiceName]static.Hosts) ([]string, error) {
	var addresses []string
	for name, h := range hosts {
		for _, address := range h.All {
			addresses = append(addresses, string(name)+"="+address)
		}
	}
	document, err := yaml.Marshal(map[string]any{
		"log":                 map[string]any{"stdout": false, "level": "info"},
		"global":              map[string]any{"membership": cfg.Global.Membership},
		"persistence":         cfg.Persistence,
		"clusterMetadata":     cfg.ClusterMetadata,
		"dcRedirectionPolicy": cfg.DCRedirectionPolicy,
		"services":            cfg.Services,
	})
	if err != nil {
		return nil, err
	}
	dir := os.Getenv("TEMPORAL_TEST_EXTERNAL_LOGS")
	if dir == "" {
		dir = os.TempDir()
	}
	logs, err := os.CreateTemp(dir, "external-*.log")
	if err != nil {
		return nil, err
	}
	defer logs.Close() //nolint:errcheck
	path := strings.TrimSuffix(logs.Name(), filepath.Ext(logs.Name())) + ".yaml"
	if err := os.WriteFile(path, document, 0o600); err != nil {
		return nil, err
	}

	// The process ends when its input does, even if this process crashes.
	cmd := exec.Command(os.Getenv("TEMPORAL_TEST_EXTERNAL_SERVER"), path, strings.Join(e.services, ","), strings.Join(addresses, ","))
	cmd.Stderr = logs
	input, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	output, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	e.close = input.Close
	go func() {
		for lines := bufio.NewScanner(output); lines.Scan(); {
			if lines.Text() == "ready" {
				close(e.ready)
			} else {
				e.answers <- lines.Text()
			}
		}
		e.exitErr = cmd.Wait()
		close(e.exited)
	}()

	e.lock.Lock()
	e.input = bufio.NewWriter(input)
	keys := make([]dynamicconfig.Key, 0, len(e.keys))
	for key := range e.keys {
		keys = append(keys, key)
	}
	err = e.sendLocked(keys...)
	e.lock.Unlock()
	if err != nil {
		return nil, errors.Join(err, e.stop())
	}
	select {
	case <-e.ready:
	case <-e.exited:
		return nil, fmt.Errorf("external server ended early, see %s: %w", logs.Name(), e.exitErr)
	case <-time.After(externalTimeout):
		return nil, errors.Join(fmt.Errorf("external server did not start, see %s", logs.Name()), e.stop())
	}
	return slices.DeleteFunc(names, func(name string) bool { return slices.Contains(e.services, name) }), nil
}

func (e *externalServer) stop() error {
	if e == nil || e.close == nil {
		return nil
	}
	_ = e.close()
	select {
	case <-e.exited:
		if e.exitErr != nil {
			return fmt.Errorf("external server: %w", e.exitErr)
		}
		return nil
	case <-time.After(externalTimeout):
		return errors.New("external server did not stop")
	}
}

func plainConstraints(c dynamicconfig.Constraints) map[string]any {
	all := map[string]any{
		"namespace": c.Namespace, "namespaceID": c.NamespaceID, "taskQueueName": c.TaskQueueName,
		"destination": c.Destination, "chasmTaskType": c.ChasmTaskType,
		"taskType": int32(c.TaskQueueType), "shardID": c.ShardID, "historyTaskType": int32(c.TaskType),
	}
	for name, value := range all {
		if value == "" || value == int32(0) {
			delete(all, name)
		}
	}
	return all
}

// plainValue turns a typed setting into what a dynamic config file would have.
func plainValue(v reflect.Value) (any, error) {
	if !v.IsValid() {
		return nil, nil
	}
	if v.CanInterface() {
		switch value := v.Interface().(type) {
		case time.Duration:
			return value.String(), nil
		case time.Time:
			return value.Format(time.RFC3339Nano), nil
		case proto.Message:
			data, err := protojson.Marshal(value)
			return json.RawMessage(data), err
		}
	}
	switch v.Kind() {
	case reflect.Pointer, reflect.Interface:
		if v.IsNil() {
			return nil, nil
		}
		return plainValue(v.Elem())
	case reflect.Struct:
		fields := map[string]any{}
		for i := range v.NumField() {
			field := v.Type().Field(i)
			if !field.IsExported() {
				continue
			}
			value, err := plainValue(v.Field(i))
			if err != nil {
				return nil, err
			}
			fields[field.Name] = value
		}
		return fields, nil
	case reflect.Map:
		entries := map[string]any{}
		for _, key := range v.MapKeys() {
			value, err := plainValue(v.MapIndex(key))
			if err != nil {
				return nil, err
			}
			entries[fmt.Sprint(key.Interface())] = value
		}
		return entries, nil
	case reflect.Slice, reflect.Array:
		list := make([]any, v.Len())
		for i := range list {
			value, err := plainValue(v.Index(i))
			if err != nil {
				return nil, err
			}
			list[i] = value
		}
		return list, nil
	case reflect.Chan, reflect.Func, reflect.UnsafePointer:
		return nil, fmt.Errorf("cannot send a %s to another process", v.Type())
	default:
		return v.Interface(), nil
	}
}
