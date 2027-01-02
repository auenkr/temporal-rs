package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/go-jose/go-jose/v4"
	"github.com/golang-jwt/jwt/v4"
	"github.com/google/uuid"
	command "go.temporal.io/api/command/v1"
	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	failure "go.temporal.io/api/failure/v1"
	history "go.temporal.io/api/history/v1"
	nexus "go.temporal.io/api/nexus/v1"
	operator "go.temporal.io/api/operatorservice/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	commonnexus "go.temporal.io/server/common/nexus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func missingNexusEndpoint(ctx context.Context, client wf.WorkflowServiceClient, name, owner string) error {
	start := smokeStartRequest(name)
	resp, err := client.StartWorkflowExecution(ctx, start)
	if err != nil {
		return err
	}
	run := &common.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: resp.RunId}
	task, err := client.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: start.TaskQueue, Identity: start.Identity})
	if err != nil || !proto.Equal(task.GetWorkflowExecution(), run) {
		return fmt.Errorf("missing endpoint poll: %v", err)
	}
	missing := "missing-" + uuid.NewString()
	cmd := &command.Command{CommandType: enums.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION, Attributes: &command.Command_ScheduleNexusOperationCommandAttributes{
		ScheduleNexusOperationCommandAttributes: &command.ScheduleNexusOperationCommandAttributes{Endpoint: missing, Service: "test", Operation: "echo"},
	}}
	_, err = client.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, TaskToken: task.TaskToken, Identity: start.Identity, Commands: []*command.Command{cmd}})
	if status.Code(err) != codes.InvalidArgument || !strings.HasSuffix(status.Convert(err).Message(), fmt.Sprintf("endpoint %q not found", missing)) {
		return fmt.Errorf("missing endpoint status: %v", err)
	}
	h, err := fullLocalHistory(ctx, client, name, run)
	if err != nil || len(h.GetEvents()) != 5 || h.Events[3].GetWorkflowTaskFailedEventAttributes().GetCause() != enums.WORKFLOW_TASK_FAILED_CAUSE_BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES || h.Events[4].GetWorkflowTaskScheduledEventAttributes() == nil {
		return fmt.Errorf("missing endpoint history %v: %v", h, err)
	}
	fmt.Printf("Nexus missing endpoint rejected owner=%s\n", owner)
	return nil
}

func nexusPolicy(ctx context.Context, active *restoreCluster, db *workerCluster, name, sourceID, worker string, existing *common.WorkflowExecution) error {
	if mode := os.Getenv("REAPPLY_NEXUS_RECREATE"); mode != "" {
		for _, phase := range []string{"dispatch", "retry", "cancel"} {
			for _, target := range []string{"RUST_SERVER", "GO_SERVER"} {
				test := nexusLoss{phase: phase, recreate: mode}
				if err := nexusDeliveryCase(ctx, active, db, name, sourceID, worker, target, false, false, test); err != nil {
					return fmt.Errorf("recreation phase=%s target=%s: %w", phase, target, err)
				}
				fmt.Printf("Nexus recreation verified mode=%s phase=%s target=%s\n", mode, phase, target)
			}
		}
	}
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return err
	}
	public, err := json.Marshal(jose.JSONWebKeySet{Keys: []jose.JSONWebKey{{Key: &key.PublicKey, KeyID: "fixture", Algorithm: "RS256", Use: "sig"}}})
	if err != nil {
		return err
	}
	keys := filepath.Join(os.Getenv("RESULTS"), "fixture-jwks.json")
	if err := os.WriteFile(keys, public, 0600); err != nil {
		return err
	}
	defer os.Remove(keys)
	token := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
		"sub": "fixture", "permissions": []string{"temporal-system:admin"}, "exp": time.Now().Add(5 * time.Minute).Unix(),
	})
	token.Header["kid"] = "fixture"
	signed, err := token.SignedString(key)
	if err != nil {
		return err
	}
	admin := metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+signed)
	original := active.env
	policy := append(active.env, "TEMPORAL_AUTH_AUTHORIZER=default", "TEMPORAL_AUTH_CLAIM_MAPPER=default", "TEMPORAL_JWT_KEY_SOURCE1=file://"+keys)
	frontend := func(call context.Context, label string) error {
		if err := stopRestoreServer(active.frontend); err != nil {
			return err
		}
		active.frontend, err = active.launch(ctx, os.Getenv("GO_SERVER"), label, "frontend")
		if err != nil {
			return err
		}
		return active.ready(call)
	}
	if os.Getenv("REAPPLY_NEXUS_LOSS") == "true" {
		for _, phase := range []string{"dispatch", "retry", "cancel", "deny-cancel"} {
			for _, target := range []string{"RUST_SERVER", "GO_SERVER"} {
				test := nexusLoss{phase: phase}
				if phase == "deny-cancel" {
					test.configure = func() (context.Context, error) {
						active.env = policy
						return admin, frontend(admin, "cancel-"+target)
					}
				}
				if err := nexusDeliveryCase(ctx, active, db, name, sourceID, worker, target, false, false, test); err != nil {
					return fmt.Errorf("loss phase=%s target=%s: %w", phase, target, err)
				}
				fmt.Printf("Nexus loss verified phase=%s target=%s\n", phase, target)
				if phase == "deny-cancel" && target == "RUST_SERVER" {
					active.env = original
					if err := frontend(ctx, "cancel-restored"); err != nil {
						return err
					}
					if err := stopRestoreServer(active.peers[0]); err != nil {
						return err
					}
					active.peers[0], err = active.launch(ctx, os.Getenv(target), "cancel-allowed", "history")
					if err != nil {
						return err
					}
					if err := awaitRestore(ctx, "allowed History ready", func(call context.Context) error {
						_, err := fullLocalHistory(call, active.workflow, name, existing)
						return err
					}); err != nil {
						return err
					}
				}
			}
		}
	} else {
		active.env = policy
		if err := frontend(admin, "policy"); err != nil {
			return err
		}
	}
	for _, owner := range []string{"GO_SERVER", "RUST_SERVER", "restore"} {
		if owner != "GO_SERVER" {
			binary := os.Getenv(owner)
			if owner == "restore" {
				active.env = original
				binary = os.Getenv("GO_SERVER")
				if err := frontend(ctx, "restored"); err != nil {
					return err
				}
			}
			if err := stopRestoreServer(active.peers[0]); err != nil {
				return err
			}
			active.peers[0], err = active.launch(ctx, binary, "policy-"+owner, "history")
			if err != nil {
				return err
			}
			read := admin
			if owner == "restore" {
				read = ctx
			}
			if err := awaitRestore(read, "policy History ready "+owner, func(call context.Context) error {
				_, err := fullLocalHistory(call, active.workflow, name, existing)
				return err
			}); err != nil {
				return err
			}
			if owner == "restore" {
				return nil
			}
		}
		for _, ns := range []string{worker, name} {
			if err := nexusDelivery(admin, active, db, name, sourceID, ns, "deny-"+owner, false, true); err != nil {
				return fmt.Errorf("policy %s: %w", owner, err)
			}
		}
	}
	return nil
}

func nexusDelivery(suite context.Context, active *restoreCluster, db *workerCluster, name, sourceID, workerName, target string, buffered, synchronous bool) error {
	return nexusDeliveryCase(suite, active, db, name, sourceID, workerName, target, buffered, synchronous, nexusLoss{})
}

type nexusLoss struct {
	phase      string
	recreate   string
	outcome    string
	conflict   string
	recovery   bool
	concurrent bool
	configure  func() (context.Context, error)
}

func nexusDeliveryCase(suite context.Context, active *restoreCluster, db *workerCluster, name, sourceID, workerName, target string, buffered, synchronous bool, test nexusLoss) error {
	ctx, cancel := context.WithTimeout(suite, 90*time.Second)
	defer cancel()
	client := active.workflow
	cross := workerName
	backoff := test.phase == "backoff"
	move := test.phase == "" && os.Getenv("REAPPLY_NEXUS_POLICY") == "true" && name != cross && !buffered && !synchronous
	hold := filepath.Join(os.Getenv("RESULTS"), "lookup.hold")
	seen := filepath.Join(os.Getenv("RESULTS"), "lookup.seen")
	if move || test.recreate != "" {
		workerName = name
	}
	start, worker := smokeStartRequest(name), smokeStartRequest(workerName)
	endpoint := worker.TaskQueue.Name
	holdRetry := test.phase == "retry" && test.recreate != ""
	if move || test.phase == "dispatch" {
		if err := os.WriteFile(hold, nil, 0600); err != nil {
			return err
		}
	}
	if move || test.phase == "dispatch" || holdRetry {
		defer os.Remove(hold)
		defer os.Remove(seen)
	}
	created, err := operator.NewOperatorServiceClient(active.conn).CreateNexusEndpoint(ctx, &operator.CreateNexusEndpointRequest{
		Spec: &nexus.EndpointSpec{Name: endpoint, Target: &nexus.EndpointTarget{Variant: &nexus.EndpointTarget_Worker_{
			Worker: &nexus.EndpointTarget_Worker{Namespace: workerName, TaskQueue: endpoint},
		}}},
	})
	if err != nil {
		return err
	}
	versionID := created.Endpoint.Version
	currentID := created.Endpoint.Id
	remove := func() error {
		_, err := operator.NewOperatorServiceClient(active.conn).DeleteNexusEndpoint(ctx, &operator.DeleteNexusEndpointRequest{Id: currentID, Version: versionID})
		time.Sleep(500 * time.Millisecond)
		return err
	}
	var retired []*wf.PollNexusTaskQueueRequest
	replaceEndpoint := func() error {
		if err := remove(); err != nil || test.recreate == "" {
			return err
		}
		retired = append(retired, &wf.PollNexusTaskQueueRequest{Namespace: workerName, TaskQueue: worker.TaskQueue, Identity: worker.Identity})
		workerName, worker = cross, smokeStartRequest(cross)
		next, err := operator.NewOperatorServiceClient(active.conn).CreateNexusEndpoint(ctx, &operator.CreateNexusEndpointRequest{
			Spec: &nexus.EndpointSpec{Name: endpoint, Target: &nexus.EndpointTarget{Variant: &nexus.EndpointTarget_Worker_{
				Worker: &nexus.EndpointTarget_Worker{Namespace: cross, TaskQueue: worker.TaskQueue.Name},
			}}},
		})
		if err != nil || next.GetEndpoint().GetId() == "" || next.Endpoint.Id == created.Endpoint.Id || next.Endpoint.Id == currentID || next.Endpoint.Spec.Name != endpoint {
			return fmt.Errorf("same-name recreation: %v %v", next, err)
		}
		currentID, versionID = next.Endpoint.Id, next.Endpoint.Version
		retired = append(retired, &wf.PollNexusTaskQueueRequest{Namespace: name, TaskQueue: worker.TaskQueue, Identity: worker.Identity})
		time.Sleep(500 * time.Millisecond)
		return nil
	}
	retarget := func(ns string) error {
		retired = append(retired, &wf.PollNexusTaskQueueRequest{Namespace: workerName, TaskQueue: worker.TaskQueue, Identity: worker.Identity})
		next := smokeStartRequest(ns)
		resp, err := operator.NewOperatorServiceClient(active.conn).UpdateNexusEndpoint(ctx, &operator.UpdateNexusEndpointRequest{
			Id: created.Endpoint.Id, Version: versionID,
			Spec: &nexus.EndpointSpec{Name: endpoint, Target: &nexus.EndpointTarget{Variant: &nexus.EndpointTarget_Worker_{
				Worker: &nexus.EndpointTarget_Worker{Namespace: ns, TaskQueue: next.TaskQueue.Name},
			}}},
		})
		if err != nil || resp.GetEndpoint().GetId() != created.Endpoint.Id || resp.Endpoint.Version <= versionID {
			return fmt.Errorf("retarget to %s: %v %v", ns, resp, err)
		}
		versionID, workerName, worker = resp.Endpoint.Version, ns, next
		time.Sleep(500 * time.Millisecond)
		return nil
	}
	started, err := client.StartWorkflowExecution(ctx, start)
	if err != nil {
		return err
	}
	run := &common.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: started.RunId}
	poll := func() (*wf.PollWorkflowTaskQueueResponse, error) {
		task, err := client.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: start.TaskQueue, Identity: start.Identity})
		if err != nil || !proto.Equal(task.GetWorkflowExecution(), run) {
			return nil, fmt.Errorf("workflow poll: %v", err)
		}
		return task, nil
	}
	task, err := poll()
	if err != nil {
		return err
	}
	payload := &common.Payload{Metadata: map[string][]byte{"encoding": []byte("binary/plain")}, Data: []byte("loopback")}
	schedule := &command.Command{CommandType: enums.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION, Attributes: &command.Command_ScheduleNexusOperationCommandAttributes{
		ScheduleNexusOperationCommandAttributes: &command.ScheduleNexusOperationCommandAttributes{Endpoint: endpoint, Service: "test", Operation: "echo", Input: payload, ScheduleToCloseTimeout: durationpb.New(time.Minute)},
	}}
	complete := func(cmd ...*command.Command) error {
		_, err := client.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, TaskToken: task.TaskToken, Identity: start.Identity, Commands: cmd})
		return err
	}
	cancelCommand := &command.Command{CommandType: enums.COMMAND_TYPE_REQUEST_CANCEL_NEXUS_OPERATION, Attributes: &command.Command_RequestCancelNexusOperationCommandAttributes{
		RequestCancelNexusOperationCommandAttributes: &command.RequestCancelNexusOperationCommandAttributes{ScheduledEventId: 5},
	}}
	commands := []*command.Command{schedule}
	if test.phase == "command-before" {
		commands = append(commands, cancelCommand)
	}
	if err := complete(commands...); err != nil {
		return fmt.Errorf("schedule: %w", err)
	}
	before, err := fullLocalHistory(ctx, client, name, run)
	deny := strings.HasPrefix(target, "deny-")
	if err != nil || len(before.GetEvents()) < 5 || (!deny && len(before.Events) != 4+len(commands)) {
		return fmt.Errorf("schedule history %v: %v", before, err)
	}
	scheduled := before.Events[4].GetNexusOperationScheduledEventAttributes()
	if scheduled.GetWorkflowTaskCompletedEventId() != 4 || scheduled.GetEndpointId() != created.Endpoint.Id || scheduled.GetRequestId() == "" || !proto.Equal(scheduled.Input, payload) {
		return fmt.Errorf("schedule linkage %v", scheduled)
	}
	fmt.Printf("Nexus scheduled request=%s\n", scheduled.RequestId)
	if deny {
		call, stop := context.WithTimeout(ctx, 20*time.Second)
		window := time.AfterFunc(3*time.Second, stop)
		wrong, err := client.PollNexusTaskQueue(call, &wf.PollNexusTaskQueueRequest{Namespace: workerName, TaskQueue: worker.TaskQueue, Identity: worker.Identity})
		early := window.Stop()
		stop()
		if early || ctx.Err() != nil || (err != nil && status.Code(err) != codes.Canceled) || len(wrong.GetTaskToken()) != 0 || wrong.GetRequest() != nil {
			return fmt.Errorf("denied worker poll %v: %v", wrong, err)
		}
		h, err := fullLocalHistory(ctx, client, name, run)
		if err != nil || len(h.GetEvents()) != 7 {
			return fmt.Errorf("denial history %v: %v", h, err)
		}
		failed := h.Events[5].GetNexusOperationFailedEventAttributes()
		cause := failed.GetFailure().GetCause()
		if failed.GetScheduledEventId() != 5 || failed.GetRequestId() != scheduled.RequestId || cause.GetNexusHandlerFailureInfo().GetType() != "UNAUTHORIZED" || cause.GetMessage() != "permission denied" || h.Events[6].GetWorkflowTaskScheduledEventAttributes() == nil {
			return fmt.Errorf("unexpected denial %v", failed)
		}
		fmt.Printf("Nexus denial verified %s %v\n", target, cause)
		return nil
	}
	replace := func(owner string, next int) error {
		key := uuid.MustParse(run.RunId)
		row, err := db.sql(ctx, fmt.Sprintf("SELECT db_record_version FROM executions WHERE run_id=decode('%x','hex') AND next_event_id=%d", key[:], next))
		if err != nil {
			return err
		}
		version, err := strconv.ParseInt(row, 10, 64)
		if err != nil {
			return err
		}
		swap := resetSwap{target: owner, nextID: next, crash: test.recovery && owner != target}
		return swap.replace(suite, active, db, start, run.RunId, version)
	}
	emptyQueue := func(queue *wf.PollNexusTaskQueueRequest, duration time.Duration) error {
		call, stop := context.WithTimeout(ctx, 20*time.Second)
		window := time.AfterFunc(duration, stop)
		wrong, err := client.PollNexusTaskQueue(call, queue)
		early := window.Stop()
		stop()
		if early || ctx.Err() != nil || (err != nil && status.Code(err) != codes.Canceled) || len(wrong.GetTaskToken()) != 0 || wrong.GetRequest() != nil {
			return fmt.Errorf("extra delivery %v: %v", wrong, err)
		}
		return nil
	}
	observe := func(duration time.Duration) error {
		return emptyQueue(&wf.PollNexusTaskQueueRequest{Namespace: workerName, TaskQueue: worker.TaskQueue, Identity: worker.Identity}, duration)
	}
	empty := func() error { return observe(2 * time.Second) }
	checkRetired := func() error {
		for _, queue := range retired {
			if err := emptyQueue(queue, 2*time.Second); err != nil {
				return err
			}
		}
		return nil
	}
	deleted := func() error {
		if err := empty(); err != nil {
			return err
		}
		h, err := fullLocalHistory(ctx, client, name, run)
		if err != nil || len(h.GetEvents()) != 7 || h.Events[6].GetWorkflowTaskScheduledEventAttributes() == nil {
			return fmt.Errorf("deleted start history %v: %v", h, err)
		}
		failed := h.Events[5].GetNexusOperationFailedEventAttributes()
		cause := failed.GetFailure().GetCause()
		if failed.GetScheduledEventId() != 5 || failed.GetRequestId() != scheduled.RequestId || cause.GetNexusHandlerFailureInfo().GetType() != "NOT_FOUND" || cause.GetMessage() != "endpoint not registered" {
			return fmt.Errorf("deleted start failure %v", failed)
		}
		if err := replace(target, 8); err != nil {
			return err
		}
		if err := empty(); err != nil {
			return err
		}
		after, err := fullLocalHistory(ctx, client, name, run)
		if err != nil || !proto.Equal(h, after) {
			return fmt.Errorf("deleted start changed after replacement: %v %v", after, err)
		}
		return checkRetired()
	}
	waitLookup := func() error {
		until := time.Now().Add(10 * time.Second)
		for {
			if _, err := os.Stat(seen); err == nil {
				return nil
			}
			if time.Now().After(until) {
				return fmt.Errorf("lookup barrier missed")
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	if move || test.phase == "dispatch" {
		if err := waitLookup(); err != nil {
			return err
		}
		if test.phase == "dispatch" {
			if err := replaceEndpoint(); err != nil {
				return err
			}
		} else if err := retarget(cross); err != nil {
			return err
		}
		if err := os.Remove(hold); err != nil {
			return err
		}
		if test.phase == "dispatch" && test.recreate != "default" {
			return deleted()
		}
	}
	if workerName != name && test.phase == "" {
		call, stop := context.WithTimeout(ctx, 20*time.Second)
		window := time.AfterFunc(2*time.Second, stop)
		wrong, err := client.PollNexusTaskQueue(call, &wf.PollNexusTaskQueueRequest{Namespace: name, TaskQueue: worker.TaskQueue, Identity: "isolated-negative-control"})
		early := window.Stop()
		stop()
		if early || ctx.Err() != nil || (err != nil && status.Code(err) != codes.Canceled) || len(wrong.GetTaskToken()) != 0 || wrong.GetRequest() != nil {
			return fmt.Errorf("unexpected source namespace poll %v: %v", wrong, err)
		}
		_, err = client.DescribeWorkflowExecution(ctx, &wf.DescribeWorkflowExecutionRequest{Namespace: workerName, Execution: run})
		if status.Code(err) != codes.NotFound {
			return fmt.Errorf("source execution visible in worker namespace: %v", err)
		}
		fmt.Printf("Nexus namespace isolation verified source=%s worker=%s endpoint=%s\n", name, workerName, endpoint)
	}
	var due time.Time
	pollNexus := func() (*wf.PollNexusTaskQueueResponse, error) {
		call, stop := context.WithTimeout(ctx, 20*time.Second)
		defer stop()
		if !due.IsZero() && !time.Now().Before(due) {
			return nil, fmt.Errorf("missed backoff before poll, due %s", due)
		}
		job, err := client.PollNexusTaskQueue(call, &wf.PollNexusTaskQueueRequest{Namespace: workerName, TaskQueue: worker.TaskQueue, Identity: worker.Identity})
		if err == nil && !due.IsZero() {
			lag := time.Since(due)
			if lag < 0 || lag > 5*time.Second {
				return nil, fmt.Errorf("retry delivery offset %s", lag)
			}
			fmt.Printf("Nexus retry delivery offset=%s\n", lag)
			due = time.Time{}
		}
		return job, err
	}
	retry := func(job *wf.PollNexusTaskQueueResponse) error {
		previous, identity := workerName, worker.Identity
		startRetry := test.phase == "retry" && job.Request.GetStartOperation() != nil
		if startRetry && holdRetry {
			if err := os.WriteFile(hold, nil, 0600); err != nil {
				return err
			}
		} else if startRetry || (test.phase == "cancel" && job.Request.GetCancelOperation() != nil) {
			if err := replaceEndpoint(); err != nil {
				return err
			}
		}
		if move {
			if err := retarget(name); err != nil {
				return err
			}
		}
		_, err := client.RespondNexusTaskFailed(ctx, &wf.RespondNexusTaskFailedRequest{
			Namespace: previous, Identity: identity, TaskToken: job.TaskToken, PollerGroupId: job.PollerGroupId,
			Failure: &failure.Failure{Message: "retry later", FailureInfo: &failure.Failure_NexusHandlerFailureInfo{NexusHandlerFailureInfo: &failure.NexusHandlerFailureInfo{Type: "UNAVAILABLE", RetryBehavior: enums.NEXUS_HANDLER_ERROR_RETRY_BEHAVIOR_RETRYABLE}}},
		})
		if err == nil && startRetry && holdRetry {
			if err := waitLookup(); err != nil {
				return err
			}
			if err := replaceEndpoint(); err != nil {
				return err
			}
			return os.Remove(hold)
		}
		if err == nil && backoff {
			canceling := job.Request.GetCancelOperation() != nil
			due, err = nexusRetryDeadline(ctx, db, run.RunId, scheduled, canceling)
			if err != nil {
				return err
			}
			if err := replaceEndpoint(); err != nil {
				return err
			}
			owner, next := target, 6
			if canceling {
				next = 11
				if test.conflict == "" {
					owner = "GO_SERVER"
				}
				if test.conflict == "" && target == "GO_SERVER" {
					owner = "RUST_SERVER"
				}
			}
			return replace(owner, next)
		}
		return err
	}
	commandCase := strings.HasPrefix(test.phase, "command-")
	var callback string
	for attempt := 1; attempt <= 2; attempt++ {
		job, err := pollNexus()
		req := job.GetRequest().GetStartOperation()
		if err != nil || req.GetRequestId() != scheduled.RequestId || !proto.Equal(req.GetPayload(), payload) || req.GetService() != "test" || req.GetOperation() != "echo" {
			return fmt.Errorf("start attempt=%d request=%v: %v", attempt, req, err)
		}
		for key, value := range req.CallbackHeader {
			if strings.EqualFold(key, "Temporal-Callback-Token") {
				callback = value
			}
		}
		if attempt == 1 && !synchronous && test.conflict != "cancel" && !commandCase {
			if err := retry(job); err != nil {
				return err
			}
			if test.conflict == "start" {
				break
			}
			callback = ""
			if test.phase == "retry" && test.recreate != "default" {
				return deleted()
			}
			continue
		}
		success := &nexus.StartOperationResponse{Variant: &nexus.StartOperationResponse_AsyncSuccess{AsyncSuccess: &nexus.StartOperationResponse_Async{OperationToken: "test-token"}}}
		if synchronous {
			success.Variant = &nexus.StartOperationResponse_SyncSuccess{SyncSuccess: &nexus.StartOperationResponse_Sync{Payload: payload}}
		}
		_, err = client.RespondNexusTaskCompleted(ctx, &wf.RespondNexusTaskCompletedRequest{
			Namespace: workerName, Identity: worker.Identity, TaskToken: job.TaskToken, PollerGroupId: job.PollerGroupId,
			Response: &nexus.Response{Variant: &nexus.Response_StartOperation{StartOperation: success}},
		})
		if err != nil {
			return err
		}
		if test.conflict == "cancel" || commandCase {
			break
		}
		if synchronous {
			return awaitRestoreFor(ctx, 15*time.Second, "Nexus synchronous success owner="+target, func(call context.Context) error {
				h, err := fullLocalHistory(call, client, name, run)
				if err != nil || len(h.GetEvents()) != 7 || h.Events[6].GetWorkflowTaskScheduledEventAttributes() == nil {
					return fmt.Errorf("synchronous history: %v: %v", h, err)
				}
				done := h.Events[5].GetNexusOperationCompletedEventAttributes()
				if done.GetScheduledEventId() != 5 || done.GetRequestId() != scheduled.RequestId || !proto.Equal(done.GetResult(), payload) {
					return fmt.Errorf("synchronous result %v", done)
				}
				return nil
			})
		}
	}
	token, err := commonnexus.DecodeCallbackToken(callback)
	if err != nil {
		return err
	}
	ref, err := commonnexus.NewCallbackTokenGenerator().DecodeCompletion(token)
	if err != nil || ref.GetNamespaceId() != sourceID || ref.GetWorkflowId() != run.WorkflowId || ref.GetRequestId() != scheduled.RequestId || ref.GetRunId() != run.RunId {
		return fmt.Errorf("invalid callback reference: %v", err)
	}
	request := func(namespace, outcome string) (*http.Request, error) {
		path := "/nexus/callback"
		if namespace != "" {
			path = "/namespaces/" + url.PathEscape(namespace) + path
		}
		state, content, body := "succeeded", "application/octet-stream", payload.Data
		switch outcome {
		case "failed":
			state, content, body = "failed", "application/json", []byte(`{"message":"operation failed"}`)
		case "canceled":
			state, content, body = "canceled", "application/json", []byte(`{"message":"wrapper","metadata":{"type":"nexus.OperationError","unwrap-error":"true"},"details":{"state":"canceled"},"cause":{"message":"operation canceled"}}`)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, fmt.Sprintf("http://127.0.0.1:%d%s", active.httpPort, path), bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", content)
		req.Header.Set("Nexus-Operation-State", state)
		req.Header.Set("Nexus-Operation-Token", "test-token")
		req.Header.Set("Temporal-Callback-Token", callback)
		return req, nil
	}
	post := func(namespace, outcome string, want int) error {
		req, err := request(namespace, outcome)
		if err != nil {
			return err
		}
		local := http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
		if test.recovery && want == http.StatusOK {
			return nexusDropResponse(&local, req)
		}
		resp, err := local.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode != want {
			return fmt.Errorf("callback %s %s: HTTP %d, want %d", req.URL.Path, outcome, resp.StatusCode, want)
		}
		return nil
	}
	if commandCase {
		sendCancel := func() error {
			task, err = poll()
			if err != nil {
				return err
			}
			return complete(cancelCommand)
		}
		ack := func() error {
			job, err := pollNexus()
			if err != nil || job.GetRequest().GetCancelOperation().GetOperationToken() != "test-token" {
				return fmt.Errorf("cancel poll %v: %v", job.GetRequest(), err)
			}
			_, err = client.RespondNexusTaskCompleted(ctx, &wf.RespondNexusTaskCompletedRequest{
				Namespace: workerName, Identity: worker.Identity, TaskToken: job.TaskToken, PollerGroupId: job.PollerGroupId,
				Response: &nexus.Response{Variant: &nexus.Response_CancelOperation{CancelOperation: &nexus.CancelOperationResponse{}}},
			})
			return err
		}
		read := func() (*history.History, error) { return fullLocalHistory(ctx, client, name, run) }
		finish := func() error { return post(name, "canceled", http.StatusOK) }
		system := func() error { return nexusSystemCancel(ctx, db, sourceID, run.RunId) }
		return nexusCancelCommands(ctx, test.phase, target, scheduled, read, sendCancel, ack, finish, empty, system, replace)
	}
	conflict := func() error {
		read := func() (*history.History, error) { return fullLocalHistory(ctx, client, name, run) }
		if err := nexusConflict(ctx, db, run.RunId, name, cross, target, test, before, due, read, request, post, replace, observe); err != nil {
			return err
		}
		if err := empty(); err != nil {
			return err
		}
		return checkRetired()
	}
	if test.conflict == "start" {
		return conflict()
	}
	if err := awaitRestoreFor(ctx, 15*time.Second, "Nexus async retry started", func(call context.Context) error {
		h, err := fullLocalHistory(call, client, name, run)
		if err != nil || len(h.GetEvents()) != 7 || h.Events[5].GetNexusOperationStartedEventAttributes().GetScheduledEventId() != 5 {
			return fmt.Errorf("async start history %v: %v", h, err)
		}
		return nil
	}); err != nil {
		return err
	}
	if test.configure != nil {
		suite, err = test.configure()
		if err != nil {
			return err
		}
		ctx, cancel = context.WithTimeout(suite, 90*time.Second)
		defer cancel()
	}
	if !backoff {
		if err := replace(target, 8); err != nil {
			return err
		}
	}
	task, err = poll()
	if err != nil {
		return err
	}
	conn, err := grpc.NewClient("127.0.0.1:7234", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	public := func(namespace string, want int) error { return post(namespace, test.outcome, want) }
	finish := func() error {
		if test.recreate != "" {
			if err := public(cross, http.StatusBadRequest); err != nil {
				return err
			}
			return public(name, http.StatusOK)
		}
		_, err := hs.NewHistoryServiceClient(conn).CompleteNexusOperation(ctx, &hs.CompleteNexusOperationRequest{
			Completion: ref, OperationToken: "test-token", State: "succeeded", Outcome: &hs.CompleteNexusOperationRequest_Success{Success: payload},
		})
		return err
	}
	if buffered {
		if err := finish(); err != nil {
			return fmt.Errorf("buffer completion: %w", err)
		}
	}
	if move {
		if err := retarget(cross); err != nil {
			return err
		}
	}
	if err := complete(cancelCommand); err != nil {
		return fmt.Errorf("cancel command: %w", err)
	}
	if (test.phase == "cancel" && test.recreate != "default") || test.phase == "deny-cancel" {
		kind, message := "UNAUTHORIZED", "permission denied"
		if test.phase == "cancel" {
			job, err := pollNexus()
			if err != nil || job.GetRequest().GetCancelOperation().GetOperationToken() != "test-token" {
				return fmt.Errorf("pending cancel %v: %v", job, err)
			}
			if err := retry(job); err != nil {
				return err
			}
			kind, message = "NOT_FOUND", "endpoint not registered"
		}
		if err := empty(); err != nil {
			return err
		}
		h, err := fullLocalHistory(ctx, client, name, run)
		if err != nil || len(h.GetEvents()) < 11 {
			return fmt.Errorf("cancel failure history %v: %v", h, err)
		}
		failed := h.Events[10].GetNexusOperationCancelRequestFailedEventAttributes()
		f := failed.GetFailure()
		if failed.GetScheduledEventId() != 5 || failed.GetRequestedEventId() != 10 || f.GetNexusHandlerFailureInfo().GetType() != kind || f.GetMessage() != message || !h.Events[10].WorkerMayIgnore {
			return fmt.Errorf("cancel failure linkage %v", h.Events[10])
		}
		if err := finish(); err != nil {
			return err
		}
	} else if !buffered {
		job, err := pollNexus()
		if err != nil || job.GetRequest().GetCancelOperation().GetOperationToken() != "test-token" {
			return fmt.Errorf("cancel poll %v: %v", job.GetRequest(), err)
		}
		if err := retry(job); err != nil {
			return err
		}
		if test.conflict == "cancel" {
			return conflict()
		}
		again, err := pollNexus()
		if err != nil || !proto.Equal(again.GetRequest().GetCancelOperation(), job.Request.GetCancelOperation()) {
			return fmt.Errorf("cancel retry %v: %v", again.GetRequest(), err)
		}
		job = again
		_, err = client.RespondNexusTaskCompleted(ctx, &wf.RespondNexusTaskCompletedRequest{
			Namespace: workerName, Identity: worker.Identity, TaskToken: job.TaskToken, PollerGroupId: job.PollerGroupId,
			Response: &nexus.Response{Variant: &nexus.Response_CancelOperation{CancelOperation: &nexus.CancelOperationResponse{}}},
		})
		if err != nil {
			return err
		}
		if err := awaitRestoreFor(ctx, 15*time.Second, "cancel delivery acknowledged", func(call context.Context) error {
			h, err := fullLocalHistory(call, client, name, run)
			if err != nil || len(h.GetEvents()) < 11 || h.Events[10].GetNexusOperationCancelRequestCompletedEventAttributes().GetRequestedEventId() != 10 {
				return fmt.Errorf("cancel history %v: %v", h, err)
			}
			return nil
		}); err != nil {
			return err
		}
		if err := finish(); err != nil {
			return fmt.Errorf("completion: %w", err)
		}
	}
	final, err := fullLocalHistory(ctx, client, name, run)
	want := 13
	if buffered {
		want = 12
	}
	if err != nil || len(final.GetEvents()) != want || final.Events[9].GetNexusOperationCancelRequestedEventAttributes().GetScheduledEventId() != 5 || final.Events[9].GetNexusOperationCancelRequestedEventAttributes().GetWorkflowTaskCompletedEventId() != 9 {
		return fmt.Errorf("operation history %v: %v", final, err)
	}
	count := 0
	for _, event := range final.Events {
		if backoff && event.EventId != 13 && (event.GetNexusOperationFailedEventAttributes() != nil || event.GetNexusOperationCanceledEventAttributes() != nil || event.GetNexusOperationCompletedEventAttributes() != nil) {
			return fmt.Errorf("early terminal event %v", event)
		}
		if event.GetNexusOperationFailedEventAttributes() != nil || event.GetNexusOperationCanceledEventAttributes() != nil {
			if err := nexusTerminalFailure(event, scheduled, test.outcome); err != nil {
				return err
			}
			count++
		}
		if result := event.GetNexusOperationCompletedEventAttributes(); result != nil {
			if (backoff && test.outcome != "succeeded") || result.ScheduledEventId != 5 || result.RequestId != scheduled.RequestId || !proto.Equal(result.Result, payload) || (buffered && event.EventId != 11) {
				return fmt.Errorf("invalid completion: %v", event)
			}
			count++
		}
	}
	if test.recreate != "" {
		if count != 1 || !proto.Equal(final.Events[4], before.Events[4]) {
			return fmt.Errorf("terminal events=%d or changed scheduling event", count)
		}
		if err := public("", http.StatusNotFound); err != nil {
			return err
		}
		if err := checkRetired(); err != nil {
			return err
		}
		if err := empty(); err != nil {
			return err
		}
	} else if err := finish(); count != 1 || status.Code(err) != codes.NotFound {
		return fmt.Errorf("terminal events=%d duplicate=%v", count, err)
	}
	after, err := fullLocalHistory(ctx, client, name, run)
	if err != nil || !proto.Equal(final, after) {
		return fmt.Errorf("duplicate changed history: %v", err)
	}
	if backoff {
		started := final.Events[5].GetNexusOperationStartedEventAttributes()
		ack := final.Events[10].GetNexusOperationCancelRequestCompletedEventAttributes()
		if started.GetScheduledEventId() != 5 || started.GetOperationToken() != "test-token" || started.GetRequestId() != scheduled.RequestId ||
			ack.GetScheduledEventId() != 5 || ack.GetRequestedEventId() != 10 || !final.Events[10].WorkerMayIgnore ||
			final.Events[11].GetWorkflowTaskScheduledEventAttributes() == nil || final.Events[12].EventId != 13 {
			return fmt.Errorf("unexpected start, cancellation ACK or terminal ordering: %v", final)
		}
		if err := nexusTerminalState(ctx, db, run.RunId, 14); err != nil {
			return err
		}
		if err := replace(target, 14); err != nil {
			return err
		}
		if err := public(name, http.StatusNotFound); err != nil {
			return err
		}
		reloaded, err := fullLocalHistory(ctx, client, name, run)
		if err != nil || !proto.Equal(final, reloaded) {
			return fmt.Errorf("terminal history changed across takeover: %v", err)
		}
		if err := nexusTerminalState(ctx, db, run.RunId, 14); err != nil {
			return err
		}
	}
	if move {
		for _, queue := range append(retired, &wf.PollNexusTaskQueueRequest{Namespace: workerName, TaskQueue: worker.TaskQueue, Identity: worker.Identity}) {
			call, stop := context.WithTimeout(ctx, 20*time.Second)
			window := time.AfterFunc(time.Second, stop)
			wrong, err := client.PollNexusTaskQueue(call, queue)
			early := window.Stop()
			stop()
			if early || ctx.Err() != nil || (err != nil && status.Code(err) != codes.Canceled) || len(wrong.GetTaskToken()) != 0 || wrong.GetRequest() != nil {
				return fmt.Errorf("extra task on %v: %v %v", queue, wrong, err)
			}
		}
		fmt.Printf("Nexus retarget verified target=%s version=%d\n", target, versionID)
	}
	fmt.Printf("Nexus delivery verified target=%s buffered=%t events=%d\n", target, buffered, len(final.Events))
	return nil
}

func nexusCommandRejections(ctx context.Context, client wf.WorkflowServiceClient, name string) (func(context.Context) error, error) {
	schedule := enums.COMMAND_TYPE_SCHEDULE_NEXUS_OPERATION
	cancel := enums.COMMAND_TYPE_REQUEST_CANCEL_NEXUS_OPERATION
	badSchedule := enums.WORKFLOW_TASK_FAILED_CAUSE_BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES
	badCancel := enums.WORKFLOW_TASK_FAILED_CAUSE_BAD_REQUEST_CANCEL_NEXUS_OPERATION_ATTRIBUTES
	results := make(map[*common.WorkflowExecution]*history.History)
	for _, test := range []struct {
		cmd     *command.Command
		cause   enums.WorkflowTaskFailedCause
		message string
	}{
		{&command.Command{CommandType: schedule}, badSchedule, "empty ScheduleNexusOperationCommandAttributes"},
		{&command.Command{CommandType: cancel}, badCancel, "empty CancelNexusOperationCommandAttributes"},
		{&command.Command{CommandType: schedule, Attributes: &command.Command_ScheduleNexusOperationCommandAttributes{
			ScheduleNexusOperationCommandAttributes: &command.ScheduleNexusOperationCommandAttributes{Endpoint: "__temporal_system", NexusHeader: map[string]string{"x-test": "fixture"}},
		}}, badSchedule, "ScheduleNexusOperationCommandAttributes.NexusHeader must be empty when using __temporal_system endpoint"},
		{&command.Command{CommandType: cancel, Attributes: &command.Command_RequestCancelNexusOperationCommandAttributes{
			RequestCancelNexusOperationCommandAttributes: &command.RequestCancelNexusOperationCommandAttributes{ScheduledEventId: 99},
		}}, badCancel, "requested cancelation for a non-existing or already completed operation with scheduled event ID of 99"},
	} {
		start := smokeStartRequest(name)
		response, err := client.StartWorkflowExecution(ctx, start)
		if err != nil {
			return nil, err
		}
		run := &common.WorkflowExecution{WorkflowId: start.WorkflowId, RunId: response.RunId}
		task, err := client.PollWorkflowTaskQueue(ctx, &wf.PollWorkflowTaskQueueRequest{Namespace: name, TaskQueue: start.TaskQueue, Identity: start.Identity})
		if err != nil || !proto.Equal(task.GetWorkflowExecution(), run) {
			return nil, fmt.Errorf("Nexus task: %v", err)
		}
		_, err = client.RespondWorkflowTaskCompleted(ctx, &wf.RespondWorkflowTaskCompletedRequest{Namespace: name, Identity: start.Identity, TaskToken: task.TaskToken, Commands: []*command.Command{test.cmd}})
		if status.Code(err) != codes.InvalidArgument || !strings.HasSuffix(status.Convert(err).Message(), test.message) {
			return nil, fmt.Errorf("expected %s, got %v", test.message, err)
		}
		before, err := fullLocalHistory(ctx, client, name, run)
		if err != nil || len(before.GetEvents()) != 5 || before.Events[3].GetWorkflowTaskFailedEventAttributes().GetCause() != test.cause || before.Events[4].GetWorkflowTaskScheduledEventAttributes() == nil {
			return nil, fmt.Errorf("Nexus failure history %v: %v", before, err)
		}
		results[run] = before
		fmt.Printf("Nexus rejection cause=%s message=%s\n", test.cause, test.message)
	}
	return func(call context.Context) error {
		for run, before := range results {
			after, err := fullLocalHistory(call, client, name, run)
			if err != nil || !proto.Equal(before, after) {
				return fmt.Errorf("Nexus rejection changed after replacement %v: %v", after, err)
			}
		}
		fmt.Printf("Nexus rejection histories unchanged=%d\n", len(results))
		return nil
	}, nil
}
