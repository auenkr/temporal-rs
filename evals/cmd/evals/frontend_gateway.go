package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
)

type gatewayObservation struct {
	Status  int
	Type    string
	Code    int
	Message string
	Name    string
	Queue   bool
}

func frontendGateway(ctx context.Context, services *cluster.Cluster, impl string) error {
	if services.PIDs()["worker"] != 0 {
		if err := services.StopService("worker"); err != nil {
			return err
		}
	}
	start := func(file string, auth bool) error {
		config, err := filepath.Abs("config/" + file + ".yaml")
		if err != nil {
			return err
		}
		if err := services.GatewayFrontend(ctx, config, auth, ""); err != nil {
			return err
		}
		_, err = verifiedExecutable(services.PIDs()["frontend"], impl)
		return err
	}
	if err := start("frontend-gateway", false); err != nil {
		return err
	}
	if err := checkOpenAPI(ctx, impl); err != nil {
		return err
	}
	const namespace = "/api/v1/namespaces/temporal-system"
	observed := map[string]gatewayObservation{}
	probe := func(label, method, path, host, token string) error {
		request, err := http.NewRequestWithContext(ctx, method, "http://127.0.0.1:7243"+path, nil)
		if err != nil {
			return err
		}
		if host != "" {
			request.Host = host
		}
		if token != "" {
			request.Header.Set("Authorization", token)
		}
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			return err
		}
		defer response.Body.Close()
		var body struct {
			Code            int
			Message         string
			NamespaceInfo   struct{ Name string }
			TaskQueueStatus *json.RawMessage
		}
		if err := json.NewDecoder(io.LimitReader(response.Body, 2<<20)).Decode(&body); err != nil {
			return fmt.Errorf("%s %s: %w", label, response.Status, err)
		}
		observed[label] = gatewayObservation{response.StatusCode, response.Header.Get("Content-Type"), body.Code, body.Message, body.NamespaceInfo.Name, body.TaskQueueStatus != nil}
		fmt.Printf("gateway %s %s %+v\n", impl, label, observed[label])
		return nil
	}
	for _, test := range []struct{ label, method, path, host string }{
		{"namespace", "GET", namespace, ""},
		{"allowed", "GET", namespace + "?pretty", "one.gateway.test"},
		{"denied", "GET", namespace + "?pretty", "outside.test"},
		{"missing", "GET", namespace + "-absent", ""},
		{"unknown", "GET", "/unregistered", ""},
		{"wrong-method", "PUT", "/system-info", ""},
		{"pretty-error", "GET", "/unregistered?pretty", ""},
		{"duplicate-query", "GET", "/api/v1/namespaces?pageSize=1&pageSize=2", ""},
	} {
		if err := probe(test.label, test.method, test.path, test.host, ""); err != nil {
			return err
		}
	}
	// Legacy DescribeTaskQueue exposes the parsed value through status presence.
	for i, raw := range []string{"1", "t", "T", "true", "TRUE", "True", "0", "f", "F", "false", "FALSE", "False"} {
		path := namespace + "/task-queues/gateway-bool?includeTaskQueueStatus="
		if i%2 == 1 {
			path = "/namespaces/temporal-system/task-queues/gateway-bool?include_task_queue_status="
		}
		label := "bool-" + raw
		if err := probe(label, "GET", path+raw, "", ""); err != nil {
			return err
		}
		want, err := strconv.ParseBool(raw)
		if got := observed[label]; err != nil || got.Status != 200 || got.Queue != want {
			return fmt.Errorf("%s: expected queue status presence %t, got %+v", label, want, got)
		}
	}
	for i, raw := range []string{"yes", "TrUe", "", " true", "0\n", "\"false\""} {
		label := fmt.Sprintf("invalid-bool-%d", i)
		if err := probe(label, "GET", namespace+"?weakConsistency="+url.QueryEscape(raw), "", ""); err != nil {
			return err
		}
		_, err := strconv.ParseBool(raw)
		want := fmt.Sprintf("parsing field %q: %v", "weak_consistency", err)
		if got := observed[label]; err == nil || got.Status != 400 || got.Code != 3 || got.Message != want {
			return fmt.Errorf("%s: expected InvalidArgument %q, got %+v", label, want, got)
		}
	}
	if err := probe("nested-bool", "GET", "/api/v1/namespaces?namespaceFilter.includeDeleted=1", "", ""); err != nil {
		return err
	}
	if err := probe("duplicate-bool", "GET", namespace+"?weakConsistency=true&weakConsistency=false", "", ""); err != nil {
		return err
	}
	if observed["nested-bool"].Status != 200 || observed["duplicate-bool"].Status != 400 || observed["duplicate-bool"].Code != 3 {
		return fmt.Errorf("unexpected nested or duplicate boolean response")
	}
	// Collect query differences even if an earlier observation differs.
	var queryErrors []error
	checkQuery := func(label, path, message string) error {
		if err := probe(label, "GET", path, "", ""); err != nil {
			return err
		}
		status, code := 200, 0
		if message != "" {
			status, code = 400, 3
		}
		got := observed[label]
		if got.Status != status || got.Code != code || got.Message != message {
			queryErrors = append(queryErrors, fmt.Errorf("%s: got %+v, want HTTP %d code %d %q", label, got, status, code, message))
		}
		return nil
	}
	for i, raw := range []string{"1.5", "2147483648", "-2147483649", "", "0x1", "1_0", " 1", "+1", "001", "0"} {
		message := ""
		if _, err := strconv.ParseInt(raw, 10, 32); err != nil {
			message = fmt.Sprintf("parsing field %q: %v", "page_size", err)
		}
		if err := checkQuery(fmt.Sprintf("int-%d", i), "/api/v1/namespaces?pageSize="+url.QueryEscape(raw), message); err != nil {
			return err
		}
	}
	const queue = namespace + "/task-queues/gateway-numbers?"
	for i, test := range []struct {
		raw   string
		valid bool
	}{
		{"Workflow", false}, {"99", false}, {"-1", false}, {"9223372036854775808", false}, {"", false},
		{"TASK_QUEUE_TYPE_WORKFLOW", true}, {"1", true}, {"+1", true}, {"4294967297", true},
	} {
		message := ""
		if !test.valid {
			message = fmt.Sprintf("parsing field %q: %q is not a valid value", "task_queue_type", test.raw)
		}
		if err := checkQuery(fmt.Sprintf("enum-%d", i), queue+"taskQueueType="+url.QueryEscape(test.raw), message); err != nil {
			return err
		}
	}
	if err := checkQuery("enum-list", queue+"taskQueueTypes=1&taskQueueTypes=99", `parsing list "task_queue_types": "99" is not a valid value`); err != nil {
		return err
	}
	// The existing reachability limit makes repeated nested values observable.
	const five = "reportTaskReachability=true&versions.buildIds=a&versions.buildIds=b&versions.buildIds=c&versions.buildIds=d&versions.buildIds=e"
	const over = "Too many build ids queried at once with ReportTaskReachability==true, limit: 5"
	for _, test := range []struct{ label, query, message string }{
		{"bound-name", "taskQueue.name=x&taskQueue.name=y", ""},
		{"bound-snake", "task_queue.name=x&task_queue.name=y", ""},
		{"bound-namespace", "namespace=x&namespace=y", ""},
		{"bound-sibling", "taskQueue.name=x&taskQueue.kind=99", `parsing field "kind": "99" is not a valid value`},
		{"unknown-child", "versions.ignoreMe=1", ""},
		{"nested-duplicate", "versions.unversioned=true&versions.unversioned=false", `too many values for field "unversioned": true, false`},
		{"nested-scalar", "versions.allActive.child=1", `invalid path: "allActive" is not a message`},
		{"nested-list", "versions.buildIds.child=1", `invalid path: "buildIds" is not a message`},
		{"list-child", "taskQueueTypes.child=1", `invalid path: "taskQueueTypes" is not a message`},
		{"list-valid", "taskQueueTypes=1&taskQueueTypes=TASK_QUEUE_TYPE_ACTIVITY", ""},
		{"list-order", "taskQueueTypes=99&taskQueueTypes=98", `parsing list "task_queue_types": "99" is not a valid value`},
		{"list-bracket", "taskQueueTypes%5B99%5D=1", `parsing list "task_queue_types": "99" is not a valid value`},
		{"five-builds", five, ""},
		{"six-builds", five + "&versions.buildIds=e", over},
		{"mixed-builds", five + "&versions.build_ids=f", over},
		{"bracket-builds", five + "&versions.buildIds%5Bf%5D=g", over},
	} {
		if err := checkQuery(test.label, queue+test.query, test.message); err != nil {
			return err
		}
	}
	if err := gatewayPages(ctx, impl, checkQuery); err != nil {
		queryErrors = append(queryErrors, err)
	}
	if err := errors.Join(queryErrors...); err != nil {
		return err
	}
	if os.Getenv("GATEWAY_QUERY_PEER") == "true" {
		return gatewayHistorySwap(ctx, services, impl, false)
	}
	// A missing namespace gives a stable handler response after successful binding.
	const matching = "/namespaces/temporal-system-absent/schedules/probe/matching-times?"
	const instant = "2024-02-29T01:02:03Z"
	if err := probe("time-control", "GET", matching+"startTime="+instant+"&endTime="+instant, "", ""); err != nil {
		return err
	}
	control := observed["time-control"]
	if control.Status != 404 || control.Code != 5 {
		return fmt.Errorf("unexpected matching-times control: %+v", control)
	}
	var timeErrors []error
	for i, raw := range []string{
		"bad", "", "2024-02-30T00:00:00Z", "2024-01-01T00:00:00", "2024-01-01T00:00:60Z",
		"0001-01-01T00:00:00+00:01", "9999-12-31T23:59:59-00:01", "1h30m",
		"2024-02-29T1:02:03Z", "2024-02-29T01:02:03,123Z", "2024-02-29T01:02:03.123456789999Z",
		"2024-02-29T02:32:03+01:30", "2024-02-29T01:02:03+24:00",
	} {
		label := fmt.Sprintf("time-%d", i)
		path, field := matching+"startTime="+instant+"&endTime=", "end_time"
		if i%2 == 0 {
			path, field = "/api/v1"+matching+"endTime="+instant+"&start_time=", "start_time"
		}
		if err := probe(label, "GET", path+url.QueryEscape(raw), "", ""); err != nil {
			return err
		}
		want := control
		parsed, err := time.Parse(time.RFC3339Nano, raw)
		if err == nil && (parsed.UTC().Year() < 1 || parsed.UTC().Year() > 9999) {
			err = fmt.Errorf("%s before 0001-01-01", raw)
		}
		if err != nil {
			want.Status, want.Code = 400, 3
			want.Message = fmt.Sprintf("parsing field %q: %v", field, err)
		}
		got := observed[label]
		if got.Status != want.Status || got.Code != want.Code || got.Message != want.Message {
			timeErrors = append(timeErrors, fmt.Errorf("%s: got %+v, want %+v", label, got, want))
		}
	}
	if err := errors.Join(timeErrors...); err != nil {
		return err
	}
	if os.Getenv("GATEWAY_HISTORY_SWAP") == "true" {
		if err := gatewayHistorySwap(ctx, services, impl, false); err != nil {
			return err
		}
		if os.Getenv("GATEWAY_HISTORY_POLL") == "true" {
			if err := gatewayHistorySwap(ctx, services, impl, true); err != nil {
				return err
			}
		}
	}
	if err := start("frontend-gateway", true); err != nil {
		return err
	}
	if err := probe("anonymous", "GET", namespace, "", ""); err != nil {
		return err
	}
	if err := probe("invalid-token", "GET", namespace, "", "Bearer malformed"); err != nil {
		return err
	}
	if err := probe("public", "GET", "/system-info", "", ""); err != nil {
		return err
	}
	if err := checkOpenAPI(ctx, impl); err != nil {
		return err
	}
	if err := start("frontend-quota", false); err != nil {
		return err
	}
	time.Sleep(2200 * time.Millisecond)
	for index, path := range []string{"/swagger.json", "/openapi.yaml", "/swagger.json", "/openapi.yaml", "/swagger.json"} {
		if index == 4 {
			time.Sleep(1200 * time.Millisecond)
		}
		response, body, err := openAPIRequest(ctx, "GET", path)
		if err != nil {
			return err
		}
		fmt.Printf("gateway %s quota %d %d bytes=%d\n", impl, index, response.StatusCode, len(body))
		if index == 2 || index == 3 {
			if response.StatusCode != 429 || len(body) != 0 || response.Header.Get("Content-Type") != "" {
				return fmt.Errorf("quota rejection %d: %s bytes=%d", index, response.Status, len(body))
			}
		} else if response.StatusCode != 200 || len(body) == 0 {
			return fmt.Errorf("quota admission %d: %s", index, response.Status)
		}
	}
	file := filepath.Join(os.Getenv("RESULTS"), "gateway-go.json")
	if impl == cluster.Go {
		if observed["allowed"].Name != "temporal-system" || observed["denied"].Status != 403 || observed["anonymous"].Status != 403 || observed["invalid-token"].Status != 403 || observed["public"].Status != 200 {
			return fmt.Errorf("unexpected Go control: %v", observed)
		}
		data, err := json.MarshalIndent(observed, "", "  ")
		if err != nil {
			return err
		}
		return os.WriteFile(file, data, 0600)
	}
	data, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	var expected map[string]gatewayObservation
	if err := json.Unmarshal(data, &expected); err != nil {
		return err
	}
	var differences []error
	for label, want := range expected {
		if got := observed[label]; got != want {
			differences = append(differences, fmt.Errorf("%s: got %+v want %+v", label, got, want))
		}
	}
	return errors.Join(differences...)
}
