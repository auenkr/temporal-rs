package scenarios

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/google/uuid"
	deploymentpb "go.temporal.io/api/deployment/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/converter"
	deploymentspb "go.temporal.io/server/api/deployment/v1"
	matching "go.temporal.io/server/api/matchingservice/v1"
	persistence "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func MatchingNexusHosts(impl, peerImpl string, verify func(int, string) (string, error)) Scenario {
	return Scenario{Name: "matching_nexus_hosts", Once: true, Run: func(ctx context.Context, env *Env) error {
		ns, err := env.Client.WorkflowService().DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: env.Namespace})
		if err != nil {
			return err
		}
		conn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		probe := nexusMatchingProbe{matching.NewMatchingServiceClient(conn), ns.NamespaceInfo.Id, &taskqueuepb.TaskQueue{Name: "nx-" + uuid.NewString(), Kind: enumspb.TASK_QUEUE_KIND_NORMAL}}
		observed := make(chan string, 2)
		server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			body, err := io.ReadAll(io.LimitReader(request.Body, 1024))
			if err != nil || request.Header.Get("Nexus-Request-Id") == "" {
				http.Error(writer, "invalid request", http.StatusBadRequest)
				return
			}
			select {
			case observed <- request.Method + " " + request.URL.Path + " " + string(body):
			default:
			}
			writer.Header().Set("Content-Type", "application/json")
			io.WriteString(writer, `"result"`)
		}))
		defer server.Close()
		spec := &persistence.NexusEndpointSpec{Name: probe.queue.Name, Target: &persistence.NexusEndpointTarget{Variant: &persistence.NexusEndpointTarget_External_{External: &persistence.NexusEndpointTarget_External{Url: server.URL}}}}
		created, err := probe.CreateNexusEndpoint(ctx, &matching.CreateNexusEndpointRequest{Spec: spec})
		if err != nil || created.GetEntry().GetVersion() != 1 || !proto.Equal(created.GetEntry().GetEndpoint().GetSpec(), spec) {
			return fmt.Errorf("external create: %v %v", created, err)
		}
		list := &matching.ListNexusEndpointsRequest{PageSize: 10}
		before, err := probe.ListNexusEndpoints(ctx, list)
		if err != nil || len(before.Entries) != 1 || !proto.Equal(before.Entries[0], created.Entry) {
			return fmt.Errorf("external list: %v %v", before, err)
		}
		version := &deploymentpb.WorkerDeploymentVersion{DeploymentName: "nx-deploy", BuildId: "current"}
		now := timestamppb.Now()
		routing := &deploymentpb.RoutingConfig{RevisionNumber: 1, CurrentDeploymentVersion: version, CurrentVersionChangedTime: now}
		data := &deploymentspb.WorkerDeploymentVersionData{RevisionNumber: 1, Status: enumspb.WORKER_DEPLOYMENT_VERSION_STATUS_CURRENT, UpdateTime: now}
		sync, err := probe.SyncDeploymentUserData(ctx, &matching.SyncDeploymentUserDataRequest{
			NamespaceId: probe.ns, TaskQueue: probe.queue.Name, DeploymentName: version.DeploymentName, TaskQueueTypes: []enumspb.TaskQueueType{enumspb.TASK_QUEUE_TYPE_NEXUS},
			UpdateRoutingConfig: routing, UpsertVersionsData: map[string]*deploymentspb.WorkerDeploymentVersionData{version.BuildId: data},
		})
		if err != nil || sync.GetVersion() <= 0 {
			return fmt.Errorf("deployment write: %v %v", sync, err)
		}
		check := func() error {
			got, err := probe.ListNexusEndpoints(ctx, list)
			if err != nil || !proto.Equal(got, before) {
				return fmt.Errorf("external reload: %v %v", got, err)
			}
			read, err := probe.GetTaskQueueUserData(ctx, &matching.GetTaskQueueUserDataRequest{NamespaceId: probe.ns, TaskQueue: probe.queue.Name, TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW})
			deployment := read.GetUserData().GetData().GetPerType()[int32(enumspb.TASK_QUEUE_TYPE_NEXUS)].GetDeploymentData().GetDeploymentsData()[version.DeploymentName]
			if err != nil || read.GetUserData().GetVersion() != sync.Version || !proto.Equal(deployment.GetRoutingConfig(), routing) || !proto.Equal(deployment.GetVersions()[version.BuildId], data) {
				return fmt.Errorf("deployment reload: %v %v", read, err)
			}
			return nil
		}
		if err := check(); err != nil {
			return err
		}
		if err := env.Cluster.SwapMatching(ctx, impl); err != nil {
			return err
		}
		if err := eventually(ctx, 30*time.Second, check); err != nil {
			return err
		}
		fmt.Println("Nexus endpoint and deployment reloaded", before.TableVersion, sync.Version)
		options := &deploymentpb.WorkerDeploymentOptions{DeploymentName: version.DeploymentName, BuildId: version.BuildId, WorkerVersioningMode: enumspb.WORKER_VERSIONING_MODE_VERSIONED}
		local := errors.Join(externalNexus(ctx, env, spec.Name, observed), probe.directed(ctx, options), nexusMetrics(ctx, env.Namespace))
		peer, err := env.Cluster.StartMatchingPeer(peerImpl)
		if err != nil {
			return errors.Join(local, err)
		}
		defer peer.Kill()
		for host, implementation := range map[*cluster.Cluster]string{env.Cluster: impl, peer: peerImpl} {
			pid := host.PIDs()["matching"]
			path, err := verify(pid, implementation)
			if err != nil {
				return errors.Join(local, err)
			}
			fmt.Printf("Nexus peer=%t impl=%s pid=%d executable=%s\n", host == peer, implementation, pid, path)
		}
		return errors.Join(local, probe.split(ctx, env, peer, before, observed))
	}}
}

func (probe nexusMatchingProbe) directed(ctx context.Context, options *deploymentpb.WorkerDeploymentOptions) error {
	call, cancel := context.WithCancel(ctx)
	defer cancel()
	finished := make(chan error, 1)
	go func() {
		response, err := probe.poll(call, uuid.NewString())
		if len(response.GetTaskToken()) != 0 || (err != nil && status.Code(err) != codes.Canceled) {
			finished <- fmt.Errorf("unversioned poll: %v %v", response, err)
			return
		}
		finished <- nil
	}()
	if err := nexusMetrics(ctx, "", "PollNexusTaskQueue"); err != nil {
		return err
	}
	result := errors.Join(probe.route(ctx, "complete", "5s", probe, probe, options), probe.route(ctx, "fail", "bad", probe, probe, options))
	cancel()
	return errors.Join(result, <-finished)
}

func externalNexus(ctx context.Context, env *Env, name string, observed chan string) error {
	service := env.Client.WorkflowService()
	input, err := converter.GetDefaultDataConverter().ToPayload("input")
	if err != nil {
		return err
	}
	start := &workflowservice.StartNexusOperationExecutionRequest{Namespace: env.Namespace, Endpoint: name, Service: "completion", Operation: "capture", OperationId: uuid.NewString(), RequestId: uuid.NewString(), Input: input, ScheduleToCloseTimeout: durationpb.New(30 * time.Second)}
	started, err := service.StartNexusOperationExecution(ctx, start)
	if err != nil {
		return fmt.Errorf("external start: %w", err)
	}
	return eventually(ctx, 35*time.Second, func() error {
		desc, err := service.DescribeNexusOperationExecution(ctx, &workflowservice.DescribeNexusOperationExecutionRequest{Namespace: env.Namespace, OperationId: start.OperationId, RunId: started.RunId, IncludeOutcome: true})
		var result string
		if err != nil || desc.GetInfo().GetStatus() != enumspb.NEXUS_OPERATION_EXECUTION_STATUS_COMPLETED || converter.GetDefaultDataConverter().FromPayload(desc.GetResult(), &result) != nil || result != "result" {
			return fmt.Errorf("external outcome: %v %v", desc, err)
		}
		if len(observed) != 1 || <-observed != `POST /completion/capture "input"` {
			return errors.New("external request mismatch")
		}
		fmt.Println("Nexus external POST and durable result matched")
		return nil
	})
}

func (probe nexusMatchingProbe) split(ctx context.Context, env *Env, second *cluster.Cluster, before *matching.ListNexusEndpointsResponse, observed chan string) error {
	const primary, peer = "127.0.0.1:7235", "127.0.0.1:7335"
	conn, err := grpc.NewClient(peer, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	hosts := map[string]matching.MatchingServiceClient{primary: probe.MatchingServiceClient, peer: matching.NewMatchingServiceClient(conn)}
	if err := env.Cluster.WaitHistoryMatching(ctx, 2); err != nil {
		return err
	}
	var owner matching.MatchingServiceClient
	var ownerAddr string
	if err := eventually(ctx, 30*time.Second, func() error {
		owner = nil
		for addr, host := range hosts {
			got, err := host.ListNexusEndpoints(ctx, &matching.ListNexusEndpointsRequest{PageSize: 10})
			if status.Code(err) == codes.Aborted {
				continue
			}
			if owner != nil || err != nil || !proto.Equal(got, before) {
				return fmt.Errorf("endpoint ownership %s: %v %v", addr, got, err)
			}
			owner = host
			ownerAddr = addr
		}
		if owner == nil {
			return errors.New("no endpoint owner")
		}
		return nil
	}); err != nil {
		return err
	}
	var failures error
	for rootAddr, childAddr := range map[string]string{primary: peer, peer: primary} {
		var root, child nexusMatchingProbe
		if err := eventually(ctx, 20*time.Second, func() error {
			name := "split-" + uuid.NewString()
			root = nexusMatchingProbe{hosts[rootAddr], probe.ns, &taskqueuepb.TaskQueue{Name: name, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}}
			child = nexusMatchingProbe{hosts[childAddr], probe.ns, &taskqueuepb.TaskQueue{Name: "/_sys/" + name + "/1", Kind: enumspb.TASK_QUEUE_KIND_NORMAL}}
			for queue, want := range map[string]string{name: rootAddr, child.queue.Name: childAddr} {
				key := fmt.Sprintf("%s:%s:%d", probe.ns, queue, enumspb.TASK_QUEUE_TYPE_NEXUS)
				for addr, host := range hosts {
					parts, err := host.ListTaskQueuePartitions(ctx, &matching.ListTaskQueuePartitionsRequest{Namespace: env.Namespace, NamespaceId: probe.ns, TaskQueue: &taskqueuepb.TaskQueue{Name: key}})
					if err != nil || len(parts.WorkflowTaskQueuePartitions) == 0 || parts.WorkflowTaskQueuePartitions[0].Key != key || parts.WorkflowTaskQueuePartitions[0].OwnerHostName != want {
						return fmt.Errorf("resolver %s want %s for %s: %v %v", addr, want, key, parts, err)
					}
				}
			}
			return nil
		}); err != nil {
			return errors.Join(failures, err)
		}
		fmt.Println("Nexus forwarding root", rootAddr, "child", childAddr, root.queue.Name)
		metrics := map[string]string{primary: "127.0.0.1:9097", peer: "127.0.0.1:9098"}
		if err := child.cancelForwarded(ctx, metrics[rootAddr], env.Namespace, root.queue.Name); err != nil {
			failures = errors.Join(failures, fmt.Errorf("root %s cancellation: %w", rootAddr, err))
		}
		for _, sendChild := range []bool{true, false} {
			sender, poller := child, root
			if !sendChild {
				sender, poller = root, child
			}
			for _, kind := range []string{"complete", "interrupt"} {
				if err := root.route(ctx, kind, "5s", sender, poller, nil); err != nil {
					failures = errors.Join(failures, fmt.Errorf("root %s dispatch child=%t: %w", rootAddr, sendChild, err))
				}
			}
		}
	}
	entry := before.Entries[0]
	spec := proto.Clone(entry.Endpoint.Spec).(*persistence.NexusEndpointSpec)
	spec.Description, err = converter.GetDefaultDataConverter().ToPayload("before takeover")
	if err != nil {
		return errors.Join(failures, err)
	}
	write := &matching.UpdateNexusEndpointRequest{Id: entry.Id, Version: entry.Version, Spec: spec}
	updated, err := owner.UpdateNexusEndpoint(ctx, write)
	if err != nil || updated.GetEntry().GetVersion() != entry.Version+1 || !proto.Equal(updated.GetEntry().GetEndpoint().GetSpec(), spec) {
		return errors.Join(failures, fmt.Errorf("before takeover: %v %v", updated, err))
	}
	victim, survivor := second, primary
	if ownerAddr == primary {
		victim, survivor = env.Cluster, peer
	}
	if err := victim.CrashService("matching"); err != nil {
		return errors.Join(failures, err)
	}
	owner = hosts[survivor]
	if err := eventually(ctx, time.Minute, func() error {
		got, err := owner.ListNexusEndpoints(ctx, &matching.ListNexusEndpointsRequest{PageSize: 10})
		if err != nil || got.TableVersion != before.TableVersion+1 || len(got.Entries) != 1 || !proto.Equal(got.Entries[0], updated.Entry) {
			return fmt.Errorf("endpoint takeover %s: %v %v", survivor, got, err)
		}
		return nil
	}); err != nil {
		return errors.Join(failures, err)
	}
	fmt.Println("Nexus endpoint owner killed", ownerAddr, "replacement", survivor, "version", updated.Entry.Version)
	if _, err := owner.UpdateNexusEndpoint(ctx, write); status.Code(err) != codes.FailedPrecondition {
		return errors.Join(failures, fmt.Errorf("stale write after takeover: %v", err))
	}
	failures = errors.Join(failures, externalNexus(ctx, env, spec.Name, observed))
	_, err = owner.DeleteNexusEndpoint(ctx, &matching.DeleteNexusEndpointRequest{Id: entry.Id})
	if err != nil {
		return errors.Join(failures, err)
	}
	after, err := owner.ListNexusEndpoints(ctx, &matching.ListNexusEndpointsRequest{PageSize: 10})
	if err != nil || after.TableVersion != before.TableVersion+2 || len(after.Entries) != 0 {
		return errors.Join(failures, fmt.Errorf("owner delete: %v %v", after, err))
	}
	return failures
}

func (probe nexusMatchingProbe) cancelForwarded(ctx context.Context, address, namespace, root string) error {
	call, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	id := uuid.NewString()
	finished := make(chan error, 1)
	go func() {
		response, err := probe.poll(call, id)
		if err != nil || response != nil {
			err = fmt.Errorf("canceled forwarded poll: %v %v", response, err)
		}
		finished <- err
	}()
	if err := eventually(call, 12*time.Second, func() error {
		req, err := http.NewRequestWithContext(call, http.MethodGet, "http://"+address+"/metrics", nil)
		if err != nil {
			return err
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			return err
		}
		var partition, total string
		for _, line := range strings.Split(string(body), "\n") {
			if !strings.Contains(line, `namespace="`+strings.ReplaceAll(namespace, "-", "_")+`"`) || strings.HasSuffix(line, " 0") {
				continue
			}
			if strings.HasPrefix(line, "forwarded_per_tl{") && strings.Contains(line, `operation="PollWorkflowTaskQueue"`) && strings.Contains(line, `task_type="Nexus"`) && strings.Contains(line, `partition="0"`) && strings.Contains(line, `taskqueue="`+strings.ReplaceAll(root, "-", "_")+`"`) && strings.HasSuffix(line, " 1") {
				partition = line
			}
			if strings.HasPrefix(line, "forwarded{") && strings.Contains(line, `operation="AddWorkflowTask"`) && strings.Contains(line, `service_role="matching"`) {
				total = line
			}
		}
		if partition == "" || total == "" {
			return fmt.Errorf("root forwarding metrics: %s %s", partition, total)
		}
		fmt.Println("Nexus forwarded", address, partition, total)
		return nil
	}); err != nil {
		return err
	}
	select {
	case err := <-finished:
		return fmt.Errorf("poll ended before cancellation: %v", err)
	default:
	}
	_, err := probe.CancelOutstandingPoll(call, &matching.CancelOutstandingPollRequest{NamespaceId: probe.ns, TaskQueue: probe.queue, TaskQueueType: enumspb.TASK_QUEUE_TYPE_NEXUS, PollerId: id})
	if err != nil {
		return err
	}
	return <-finished
}

func nexusMetrics(ctx context.Context, namespace string, initial ...string) error {
	namespace = strings.ReplaceAll(namespace, "-", "_")
	counts := map[string]string{"PollNexusTaskQueue": " 3", "RespondNexusTaskCompleted": " 2", "RespondNexusTaskFailed": " 2"}
	if len(initial) != 0 {
		counts = map[string]string{initial[0]: " 1"}
	}
	return eventually(ctx, 15*time.Second, func() error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://127.0.0.1:9097/metrics", nil)
		if err != nil {
			return err
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			return err
		}
		var samples []string
		for _, line := range strings.Split(string(body), "\n") {
			if !strings.HasPrefix(line, "#") && strings.Contains(line, "nexus_task_requests") {
				samples = append(samples, line)
			}
		}
		for op, count := range counts {
			found := false
			for _, line := range samples {
				if strings.Contains(line, `operation="`+op+`"`) && (namespace == "" || strings.Contains(line, `namespace="`+namespace+`"`)) && strings.Contains(line, `is_internal="false"`) && strings.Contains(line, `client_name="_unknown_"`) && strings.HasSuffix(line, count) {
					found = true
				}
			}
			if !found {
				return fmt.Errorf("Nexus metrics %s: %v", op, samples)
			}
		}
		fmt.Println("Nexus samples", samples)
		return nil
	})
}
