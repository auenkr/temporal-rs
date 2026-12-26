package scenarios

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	failurepb "go.temporal.io/api/failure/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	tokenpb "go.temporal.io/server/api/token/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func MatchingNexus() Scenario {
	return Scenario{Name: "matching_nexus", Run: func(ctx context.Context, env *Env) error {
		ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
		if err != nil {
			return err
		}
		conn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		queue := &taskqueuepb.TaskQueue{Name: "nx-" + uuid.NewString(), Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
		probe := nexusMatchingProbe{matching.NewMatchingServiceClient(conn), ns.NamespaceInfo.Id, queue}
		return errors.Join(
			probe.endpoints(ctx), probe.cancelPoll(ctx),
			probe.dispatch(ctx, "complete", "5s"), probe.dispatch(ctx, "fail", "bad"),
			probe.dispatch(ctx, "cancel", "-1s"), probe.dispatch(ctx, "expire", "-1s"),
		)
	}}
}

type nexusMatchingProbe struct {
	matching.MatchingServiceClient
	ns    string
	queue *taskqueuepb.TaskQueue
}

func (probe nexusMatchingProbe) endpoints(ctx context.Context) error {
	var ids []string
	for _, suffix := range []string{"-one", "-two"} {
		spec := &persistence.NexusEndpointSpec{Name: probe.queue.Name + suffix, Target: &persistence.NexusEndpointTarget{
			Variant: &persistence.NexusEndpointTarget_Worker_{Worker: &persistence.NexusEndpointTarget_Worker{NamespaceId: probe.ns, TaskQueue: probe.queue.Name}},
		}}
		create := &matching.CreateNexusEndpointRequest{Spec: spec}
		created, err := probe.CreateNexusEndpoint(ctx, create)
		if err != nil || created.GetEntry().GetVersion() != 1 || !proto.Equal(created.GetEntry().GetEndpoint().GetSpec(), spec) {
			return fmt.Errorf("create endpoint: %v %v", created, err)
		}
		ids = append(ids, created.Entry.Id)
		if _, err := probe.CreateNexusEndpoint(ctx, create); status.Code(err) != codes.AlreadyExists {
			return fmt.Errorf("duplicate endpoint: %v", err)
		}
	}
	first, err := probe.ListNexusEndpoints(ctx, &matching.ListNexusEndpointsRequest{PageSize: 1})
	if err != nil || len(first.GetEntries()) != 1 || len(first.NextPageToken) == 0 {
		return fmt.Errorf("first endpoint page: %v %v", first, err)
	}
	next := &matching.ListNexusEndpointsRequest{PageSize: 1, NextPageToken: first.NextPageToken, LastKnownTableVersion: first.TableVersion}
	second, err := probe.ListNexusEndpoints(ctx, next)
	if err != nil || len(second.GetEntries()) != 1 || second.Entries[0].Id <= first.Entries[0].Id || second.TableVersion != first.TableVersion {
		return fmt.Errorf("second endpoint page: %v %v", second, err)
	}
	next.Wait = true
	if _, err := probe.ListNexusEndpoints(ctx, next); status.Code(err) != codes.InvalidArgument {
		return fmt.Errorf("waiting on second page: %v", err)
	}
	next.Wait = false
	entry := first.Entries[0]
	update := &matching.UpdateNexusEndpointRequest{Id: entry.Id, Version: entry.Version, Spec: entry.Endpoint.Spec}
	update.Spec.Target.GetWorker().TaskQueue += "-new"
	updated, err := probe.UpdateNexusEndpoint(ctx, update)
	if err != nil || updated.GetEntry().GetVersion() != 2 || !proto.Equal(updated.Entry.Endpoint.Spec, update.Spec) {
		return fmt.Errorf("update endpoint: %v %v", updated, err)
	}
	if _, err := probe.UpdateNexusEndpoint(ctx, update); status.Code(err) != codes.FailedPrecondition {
		return fmt.Errorf("stale update: %v", err)
	}
	if _, err := probe.ListNexusEndpoints(ctx, next); status.Code(err) != codes.FailedPrecondition {
		return fmt.Errorf("stale page: %v", err)
	}
	changed, err := probe.ListNexusEndpoints(ctx, &matching.ListNexusEndpointsRequest{PageSize: 10, Wait: true, LastKnownTableVersion: first.TableVersion})
	if err != nil || changed.GetTableVersion() != first.TableVersion+1 || len(changed.Entries) != 2 || !proto.Equal(changed.Entries[0], updated.Entry) || !proto.Equal(changed.Entries[1], second.Entries[0]) {
		return fmt.Errorf("endpoint change: %v %v", changed, err)
	}
	for _, id := range ids {
		remove := &matching.DeleteNexusEndpointRequest{Id: id}
		if _, err := probe.DeleteNexusEndpoint(ctx, remove); err != nil {
			return err
		}
		if _, err := probe.DeleteNexusEndpoint(ctx, remove); status.Code(err) != codes.NotFound {
			return fmt.Errorf("duplicate delete: %v", err)
		}
	}
	empty, err := probe.ListNexusEndpoints(ctx, &matching.ListNexusEndpointsRequest{PageSize: 10})
	if err != nil || empty.GetTableVersion() != changed.TableVersion+2 || len(empty.Entries) != 0 {
		return fmt.Errorf("endpoint table after deletes: %v %v", empty, err)
	}
	return nil
}

func (probe nexusMatchingProbe) poll(ctx context.Context, id string) (*workflowservice.PollNexusTaskQueueResponse, error) {
	resp, err := probe.PollNexusTaskQueue(ctx, &matching.PollNexusTaskQueueRequest{
		NamespaceId: probe.ns, PollerId: id, Request: &workflowservice.PollNexusTaskQueueRequest{Identity: "matching-nexus", TaskQueue: probe.queue},
	})
	return resp.GetResponse(), err
}

func (probe nexusMatchingProbe) cancelPoll(ctx context.Context) error {
	call, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	id := uuid.NewString()
	finished := make(chan error, 1)
	go func() {
		resp, err := probe.poll(call, id)
		if err != nil || resp != nil {
			err = fmt.Errorf("canceled poll: %v %v", resp, err)
		}
		finished <- err
	}()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case err := <-finished:
			return err
		case <-call.Done():
			return call.Err()
		case <-ticker.C:
			_, err := probe.CancelOutstandingPoll(call, &matching.CancelOutstandingPollRequest{NamespaceId: probe.ns, TaskQueue: probe.queue, TaskQueueType: enumspb.TASK_QUEUE_TYPE_NEXUS, PollerId: id})
			if err != nil {
				return err
			}
		}
	}
}

func (probe nexusMatchingProbe) dispatch(ctx context.Context, kind, timeout string) error {
	return probe.route(ctx, kind, timeout, probe, probe, nil)
}

func (probe nexusMatchingProbe) route(ctx context.Context, kind, timeout string, sender, poller nexusMatchingProbe, options *deploymentpb.WorkerDeploymentOptions) error {
	limit := 10 * time.Second
	if kind == "expire" {
		limit = 3 * time.Second
	}
	call, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	request := &nexuspb.Request{
		Header: map[string]string{"operation-timeout": timeout, "test": kind},
		Variant: &nexuspb.Request_StartOperation{StartOperation: &nexuspb.StartOperationRequest{
			Service: "service", Operation: "operation", RequestId: uuid.NewString(),
		}},
	}
	if kind == "cancel" {
		request.Variant = &nexuspb.Request_CancelOperation{CancelOperation: &nexuspb.CancelOperationRequest{Service: "service", Operation: "operation", OperationToken: "token"}}
	}
	type result struct {
		response *matching.DispatchNexusTaskResponse
		err      error
	}
	answer := make(chan result, 1)
	go func() {
		response, err := sender.DispatchNexusTask(call, &matching.DispatchNexusTaskRequest{NamespaceId: probe.ns, TaskQueue: sender.queue, Request: request})
		answer <- result{response, err}
	}()
	resultPoll, err := poller.PollNexusTaskQueue(call, &matching.PollNexusTaskQueueRequest{
		NamespaceId: probe.ns, PollerId: uuid.NewString(), Request: &workflowservice.PollNexusTaskQueueRequest{Identity: "matching-nexus", TaskQueue: poller.queue, DeploymentOptions: options},
	})
	polled := resultPoll.GetResponse()
	if err != nil || polled.GetRequest().GetHeader()["test"] != kind || !proto.Equal(polled.GetRequest().GetStartOperation(), request.GetStartOperation()) || !proto.Equal(polled.GetRequest().GetCancelOperation(), request.GetCancelOperation()) {
		return fmt.Errorf("%s poll: %v %v", kind, polled, err)
	}
	var token tokenpb.NexusTask
	if err := proto.Unmarshal(polled.TaskToken, &token); err != nil || token.NamespaceId != probe.ns || token.TaskQueue != probe.queue.Name || token.TaskQueueKind != probe.queue.Kind || token.TaskId == "" {
		return fmt.Errorf("%s token: %v %v", kind, &token, err)
	}
	var mismatch error
	for _, key := range []string{"request-timeout", "Request-Timeout"} {
		value := polled.Request.Header[key]
		duration, err := time.ParseDuration(value)
		if err != nil || duration <= 0 || duration >= limit {
			mismatch = errors.Join(mismatch, fmt.Errorf("%s %s=%q", kind, key, value))
		}
	}
	value := polled.Request.Header["operation-timeout"]
	budget, parseErr := time.ParseDuration(value)
	if (timeout == "bad" && value != timeout) || (timeout == "-1s" && (parseErr != nil || budget > -time.Second)) || (timeout == "5s" && (parseErr != nil || budget <= 0 || budget >= 5*time.Second)) {
		mismatch = errors.Join(mismatch, fmt.Errorf("%s operation-timeout=%q", kind, value))
	}
	started := &nexuspb.StartOperationResponse{Variant: &nexuspb.StartOperationResponse_AsyncSuccess{AsyncSuccess: &nexuspb.StartOperationResponse_Async{OperationToken: "token"}}}
	response := &nexuspb.Response{Variant: &nexuspb.Response_StartOperation{StartOperation: started}}
	if kind == "cancel" {
		response.Variant = &nexuspb.Response_CancelOperation{CancelOperation: &nexuspb.CancelOperationResponse{}}
	}
	failure := &failurepb.Failure{Message: "worker failure", FailureInfo: &failurepb.Failure_NexusHandlerFailureInfo{NexusHandlerFailureInfo: &failurepb.NexusHandlerFailureInfo{Type: "UNAVAILABLE"}}}
	reply := func() error {
		if kind == "fail" {
			_, err := probe.RespondNexusTaskFailed(ctx, &matching.RespondNexusTaskFailedRequest{NamespaceId: probe.ns, TaskQueue: probe.queue, TaskId: token.TaskId, Request: &workflowservice.RespondNexusTaskFailedRequest{Failure: failure}})
			return err
		}
		_, err := probe.RespondNexusTaskCompleted(ctx, &matching.RespondNexusTaskCompletedRequest{NamespaceId: probe.ns, TaskQueue: probe.queue, TaskId: token.TaskId, Request: &workflowservice.RespondNexusTaskCompletedRequest{Response: response}})
		return err
	}
	if kind == "interrupt" {
		cancel()
		got := <-answer
		if status.Code(got.err) != codes.Canceled || got.response != nil {
			return fmt.Errorf("interrupted dispatch: %v %v", got.response, got.err)
		}
		if err := probe.route(ctx, "cancel", timeout, sender, poller, options); err != nil {
			return fmt.Errorf("cancel operation after interrupted dispatch: %w", err)
		}
		if err := reply(); status.Code(err) != codes.NotFound || status.Convert(err).Message() != "Nexus task not found or already expired" {
			return fmt.Errorf("late response after interrupted dispatch: %v", err)
		}
		return mismatch
	}
	if kind != "expire" {
		if err := reply(); err != nil {
			return err
		}
	}
	got := <-answer
	if got.err != nil || (kind == "expire" && got.response.GetRequestTimeout() == nil) || (kind == "fail" && !proto.Equal(got.response.GetFailure(), failure)) || ((kind == "complete" || kind == "cancel") && !proto.Equal(got.response.GetResponse(), response)) {
		return fmt.Errorf("%s dispatch: %v %v", kind, got.response, got.err)
	}
	if err := reply(); status.Code(err) != codes.NotFound || status.Convert(err).Message() != "Nexus task not found or already expired" {
		mismatch = errors.Join(mismatch, fmt.Errorf("%s late response: %v", kind, err))
	}
	return mismatch
}
