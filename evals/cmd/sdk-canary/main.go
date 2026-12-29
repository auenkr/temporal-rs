// sdk-canary uses only the official SDK and public Temporal API.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	enum "go.temporal.io/api/enums/v1"
	history "go.temporal.io/api/history/v1"
	api "go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/durationpb"
)

var started = make(chan string, 1)
var release = make(chan string)

func Retry(ctx context.Context, value string) (string, error) {
	info := activity.GetInfo(ctx)
	attempt := info.Attempt
	if appLoss() {
		return lostWorkerActivity(ctx, info, value)
	}
	if inFlight(value) {
		dir := filepath.Join(os.Args[2], "live")
		identity := []any{info.WorkflowExecution.ID, info.WorkflowExecution.RunID, info.ActivityID, attempt}
		if err := write(dir, fmt.Sprintf("%s-attempt-%d.json", value, attempt), identity); err != nil {
			return "", err
		}
		if attempt == 2 {
			started <- info.ActivityID
			select {
			case <-ctx.Done():
				return "", ctx.Err()
			case run := <-release:
				if run != info.WorkflowExecution.RunID {
					return "", errors.New("wrong activity release")
				}
			}
			if err := write(dir, value+"-return.json", identity); err != nil {
				return "", err
			}
		}
	}
	if attempt == 1 {
		return "", errors.New("canary intentional first failure")
	}
	return fmt.Sprintf("%s/attempt-%d", value, attempt), nil
}

func Child(ctx workflow.Context, value string) (string, error) {
	return value + "/child", nil
}

func Root(ctx workflow.Context, id, previous string, held, long, growing bool) (string, error) {
	if previous != "" {
		return previous + "/continued", nil
	}
	if err := workflow.SetQueryHandler(ctx, "state", func() (string, error) {
		return "waiting/" + id, nil
	}); err != nil {
		return "", err
	}
	var value string
	workflow.GetSignalChannel(ctx, "release").Receive(ctx, &value)
	if long {
		for range 64 {
			if err := workflow.Sleep(ctx, 100*time.Millisecond); err != nil {
				return "", err
			}
		}
	}
	if growing {
		for _, name := range []string{"append-1", "append-2", "finish"} {
			var marker string
			workflow.GetSignalChannel(ctx, name).Receive(ctx, &marker)
			if marker != id {
				return "", errors.New("wrong cursor signal")
			}
		}
	}
	if err := workflow.Sleep(ctx, time.Second); err != nil {
		return "", err
	}
	options := workflow.ActivityOptions{
		StartToCloseTimeout:    10 * time.Second,
		ScheduleToCloseTimeout: 30 * time.Second,
		RetryPolicy:            &temporal.RetryPolicy{MaximumAttempts: 2, InitialInterval: time.Second},
	}
	if held {
		options.StartToCloseTimeout = 60 * time.Second
		options.ScheduleToCloseTimeout = 75 * time.Second
	}
	act := workflow.WithActivityOptions(ctx, options)
	var echoed string
	if err := workflow.ExecuteActivity(act, Retry, value).Get(ctx, &echoed); err != nil {
		return "", err
	}
	child := workflow.WithChildOptions(ctx, workflow.ChildWorkflowOptions{WorkflowID: id + "-child"})
	var result string
	if err := workflow.ExecuteChildWorkflow(child, Child, echoed).Get(ctx, &result); err != nil {
		return "", err
	}
	return "", workflow.NewContinueAsNewError(ctx, Root, id, result, held, long, growing)
}

func write(dir, name string, value any) error {
	file, err := os.OpenFile(filepath.Join(dir, name), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer file.Close()
	return json.NewEncoder(file).Encode(value)
}

func poll(ctx context.Context, check func() error) error {
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	for {
		err := check()
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("poll ended: %w", err)
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func collect(ctx context.Context, c client.Client, dir, id, run string) (*history.History, error) {
	if _, err := uuid.Parse(run); err != nil {
		return nil, err
	}
	it := c.GetWorkflowHistory(ctx, id, run, false, enum.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	h := &history.History{}
	for it.HasNext() {
		event, err := it.Next()
		if err != nil {
			return nil, err
		}
		h.Events = append(h.Events, event)
	}
	if len(h.Events) < 2 {
		return nil, fmt.Errorf("missing history %s/%s", id, run)
	}
	data, err := protojson.Marshal(h)
	if err != nil {
		return nil, err
	}
	return h, os.WriteFile(filepath.Join(dir, run+".json"), data, 0600)
}

func round(ctx context.Context, c client.Client, dir, id string) error {
	long := os.Getenv("CANARY_LONG_HISTORY") == "true" && id == "canary-01"
	growing := long && os.Getenv("CANARY_OPEN_CURSOR") == "true"
	timeout := 90 * time.Second
	if long {
		timeout = 180 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, timeout+10*time.Second)
	defer cancel()
	var app *appProcess
	if appLoss() {
		var err error
		app, err = startApp(ctx, id, 1)
		if err != nil {
			return err
		}
		defer func() { app.stop() }()
	}
	run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID: id, TaskQueue: "sdk-canary", WorkflowExecutionTimeout: timeout,
		WorkflowIDReusePolicy: enum.WORKFLOW_ID_REUSE_POLICY_REJECT_DUPLICATE,
	}, Root, id, "", inFlight(id), long, growing)
	if err != nil {
		return err
	}
	first := run.GetRunID()
	fmt.Printf("started %s %s\n", id, first)
	var state string
	err = poll(ctx, func() error {
		answer, err := c.QueryWorkflow(ctx, id, first, "state")
		if err != nil {
			return err
		}
		return answer.Get(&state)
	})
	if err != nil || state != "waiting/"+id {
		return fmt.Errorf("query %q: %v", state, err)
	}
	if os.Getenv("CANARY_HANDOFF") == "true" && !inFlight(id) && (id == "canary-01" || id == "canary-02") {
		if err := handoff(ctx, c, dir, id, first, ""); err != nil {
			return err
		}
	}
	if err := c.SignalWorkflow(ctx, id, first, "release", id); err != nil {
		return err
	}
	if appLoss() {
		if err := app.crash(ctx, c, dir, id, first); err != nil {
			return err
		}
		app, err = startApp(ctx, id, 2)
		if err != nil {
			return err
		}
	}
	if growing {
		if err := historyPages(ctx, c, dir, id, first); err != nil {
			return err
		}
		if err := c.SignalWorkflow(ctx, id, first, "finish", id); err != nil {
			return err
		}
	}
	if inFlight(id) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case aid := <-started:
			if aid == "" {
				return errors.New("missing activity ID")
			}
			if err := handoff(ctx, c, dir, id, first, aid); err != nil {
				return err
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case release <- first:
		}
	}
	var result string
	if err := run.Get(ctx, &result); err != nil {
		return err
	}
	if result != id+"/attempt-2/child/continued" {
		return fmt.Errorf("wrong result %q", result)
	}
	h, err := collect(ctx, c, dir, id, first)
	if err != nil {
		return err
	}
	next := h.Events[len(h.Events)-1].GetWorkflowExecutionContinuedAsNewEventAttributes().GetNewExecutionRunId()
	if long && !growing {
		if err := historyPages(ctx, c, dir, id, first); err != nil {
			return err
		}
	}
	var child string
	for _, e := range h.Events {
		if ch := e.GetChildWorkflowExecutionStartedEventAttributes(); ch != nil {
			child = ch.GetWorkflowExecution().GetRunId()
		}
	}
	if _, err := collect(ctx, c, dir, id+"-child", child); err != nil {
		return err
	}
	if _, err := collect(ctx, c, dir, id, next); err != nil {
		return err
	}
	return write(dir, id+".result", []string{id, first, child, next, state, result})
}

func run() error {
	if len(os.Args) != 3 || os.Getenv("GITHUB_ACTIONS") != "true" {
		return errors.New("requires isolated Actions launcher")
	}
	ns, dir := os.Args[1], os.Args[2]
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	opts := client.Options{HostPort: "127.0.0.1:7233", Namespace: ns}
	var retryRelease chan struct{}
	if os.Getenv("CANARY_RETRY_HISTORY") == "true" {
		retryRelease = gateRetryPolls(&opts)
	}
	if os.Getenv("CANARY_WINDOW_CRASH") == "true" {
		if err := os.Mkdir(filepath.Join(dir, "application"), 0700); err != nil {
			return err
		}
		traceWindowCompletions(&opts)
	}
	if appLoss() && os.Getenv("CANARY_APP_ROUND") != "" {
		opts.Identity = appIdentity(os.Getpid())
		if appDefaults() {
			traceDispatch(&opts)
		}
	}
	c, err := client.DialContext(ctx, opts)
	if err != nil {
		return err
	}
	defer c.Close()
	if os.Getenv("CANARY_LOCAL_ACTIVITY") == "true" && os.Getenv("CANARY_APP_ROUND") != "" {
		return localWorker(c)
	}
	if appLoss() && os.Getenv("CANARY_APP_ROUND") != "" {
		return runApp(c)
	}
	if os.Getenv("CANARY_COLD_READ") == "true" {
		return coldReplay(ctx, c, dir)
	}
	_, err = c.WorkflowService().RegisterNamespace(ctx, &api.RegisterNamespaceRequest{
		Namespace: ns, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour),
	})
	if err != nil {
		return err
	}
	if err := poll(ctx, func() error {
		_, err := c.CountWorkflow(ctx, &api.CountWorkflowExecutionsRequest{Namespace: ns})
		return err
	}); err != nil {
		return err
	}
	if os.Getenv("CANARY_POLICY_HISTORY") == "true" {
		return policyCanary(ctx, c, ns, dir)
	}
	if os.Getenv("CANARY_RETRY") == "true" {
		return retryCanary(ctx, c, dir, retryRelease)
	}
	if os.Getenv("CANARY_WINDOW") == "true" {
		return windowCanary(ctx, c, dir)
	}
	if os.Getenv("CANARY_CHILD_CANCEL") == "true" {
		return childCancelCanary(ctx, c, ns, dir)
	}
	if os.Getenv("CANARY_SIGNAL_CHAIN") == "true" {
		return signalChain(ctx, c, ns, dir)
	}
	if os.Getenv("CANARY_TIMER_TIMEOUT") == "true" {
		return timerProbe(ctx, c, dir)
	}
	if os.Getenv("CANARY_RESET_SIGNALS") == "true" {
		return resetSignals(ctx, c, ns, dir)
	}
	if os.Getenv("CANARY_LOCAL_ACTIVITY") == "true" {
		return localCanary(ctx, c, dir)
	}
	if appLoss() {
		if err := os.Mkdir(filepath.Join(dir, "application"), 0700); err != nil {
			return err
		}
	} else if os.Getenv("CANARY_SEARCH_ATTRIBUTES") == "true" {
		return searchCanary(ctx, c, ns, dir)
	} else if os.Getenv("CANARY_BATCH_CANCEL") == "true" {
		return batchCancel(ctx, c, ns, dir)
	} else {
		w := worker.New(c, "sdk-canary", worker.Options{})
		w.RegisterWorkflow(Root)
		w.RegisterWorkflow(Child)
		w.RegisterActivity(Retry)
		if err := w.Start(); err != nil {
			return err
		}
		defer w.Stop()
	}
	if os.Getenv("CANARY_SOAK") == "true" {
		return soak(ctx, c, ns, dir)
	}
	ids := []string{"canary-01", "canary-02", "canary-03"}
	if err := write(dir, "plan.json", ids); err != nil {
		return err
	}
	for _, id := range ids {
		if err := round(ctx, c, dir, id); err != nil {
			return fmt.Errorf("%s: %w", id, err)
		}
	}
	return poll(ctx, func() error {
		// The namespace belongs exclusively to this arm. Include open and unexpected rows.
		page, err := c.ListWorkflow(ctx, &api.ListWorkflowExecutionsRequest{Namespace: ns, PageSize: 100})
		if err != nil {
			return err
		}
		data, err := protojson.Marshal(page)
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dir, "visibility.json"), data, 0600); err != nil {
			return err
		}
		if len(page.NextPageToken) > 0 || len(page.Executions) != len(ids)*3 {
			return fmt.Errorf("visibility rows %d, expected %d", len(page.Executions), len(ids)*3)
		}
		for _, row := range page.Executions {
			if row.CloseTime == nil {
				return fmt.Errorf("open %v", row.Execution)
			}
		}
		return nil
	})
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
