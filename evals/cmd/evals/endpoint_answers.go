package main

import (
	"context"
	"strings"

	commonpb "go.temporal.io/api/common/v1"
	nexuspb "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/operatorservice/v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// endpointAnswers creates, changes and deletes Nexus endpoints, and sends invalid requests. It leaves no
// endpoint behind, so that both frontends can be asked in turn. Only the IDs and times of the new endpoints are
// replaced, and the suffix is taken from their names. Every call needs its own suffix: matching keeps the first name of
// a renamed endpoint (nexusEndpointClient.UpdateNexusEndpoint), even after the endpoint is deleted.
func endpointAnswers(ctx context.Context, svc operatorservice.OperatorServiceClient, ns, suffix string) []standaloneAnswer {
	const missing = "d2595cb3-3b21-4026-a3e8-17bc32fb2a2b"
	var answers []standaloneAnswer
	absent, err := svc.RemoveRemoteCluster(ctx, &operatorservice.RemoveRemoteClusterRequest{ClusterName: "missing-" + ns})
	answers = append(answers, standaloneAnswer{"remove nonexistent cluster", absent, err})
	clusters, err := svc.ListClusters(ctx, &operatorservice.ListClustersRequest{})
	answers = append(answers, standaloneAnswer{"operator list clusters", clusters, err})
	page, err := svc.ListClusters(ctx, &operatorservice.ListClustersRequest{PageSize: 1})
	answers = append(answers, standaloneAnswer{"operator first cluster", page, err})
	if len(page.GetNextPageToken()) != 0 {
		next, err := svc.ListClusters(ctx, &operatorservice.ListClustersRequest{PageSize: 1, NextPageToken: page.GetNextPageToken()})
		answers = append(answers, standaloneAnswer{"operator cluster continuation", next, err})
	}
	restore, err := svc.DescribeNamespaceRestore(ctx, &operatorservice.DescribeNamespaceRestoreRequest{Namespace: ns})
	answers = append(answers, standaloneAnswer{"namespace restore status", restore, err})
	created := map[string]string{}
	normalize := func(endpoint *nexuspb.Endpoint) {
		name, ok := created[endpoint.GetId()]
		if !ok {
			return
		}
		endpoint.UrlPrefix = strings.ReplaceAll(endpoint.UrlPrefix, endpoint.Id, name)
		endpoint.Id = name
		endpoint.Spec.Name = strings.TrimSuffix(endpoint.Spec.Name, suffix)
		// Whether they are set is compared.
		for _, field := range []**timestamppb.Timestamp{&endpoint.CreatedTime, &endpoint.LastModifiedTime} {
			if *field != nil {
				*field = &timestamppb.Timestamp{}
			}
		}
	}
	add := func(name string, resp proto.Message, err error) {
		if err != nil {
			failure := status.Convert(err).Proto()
			for id, name := range created {
				failure.Message = strings.ReplaceAll(failure.Message, id, name)
			}
			failure.Message = strings.ReplaceAll(failure.Message, suffix, "")
			err = status.ErrorProto(failure)
		}
		answers = append(answers, standaloneAnswer{name, resp, err})
	}

	worker := func(namespace, queue string) *nexuspb.EndpointTarget {
		return &nexuspb.EndpointTarget{Variant: &nexuspb.EndpointTarget_Worker_{Worker: &nexuspb.EndpointTarget_Worker{Namespace: namespace, TaskQueue: queue}}}
	}
	external := func(url string) *nexuspb.EndpointTarget {
		return &nexuspb.EndpointTarget{Variant: &nexuspb.EndpointTarget_External_{External: &nexuspb.EndpointTarget_External{Url: url}}}
	}
	describe := func(size int) *commonpb.Payload {
		return &commonpb.Payload{Metadata: map[string][]byte{"encoding": []byte("json/plain")}, Data: []byte(strings.Repeat("1", size))}
	}

	specs := []struct {
		name string
		spec *nexuspb.EndpointSpec
	}{
		{"worker", &nexuspb.EndpointSpec{Name: "eval-worker" + suffix, Description: describe(10), Target: worker(ns, "queue")}},
		{"external", &nexuspb.EndpointSpec{Name: "eval-external" + suffix, Target: external("https://user@host:1/a%20b?c#d")}},
		{"duplicate", &nexuspb.EndpointSpec{Name: "eval-worker" + suffix, Target: worker(ns, "queue")}},
		{"nothing", nil},
		{"no target", &nexuspb.EndpointSpec{Name: "eval"}},
		{"empty variant", &nexuspb.EndpointSpec{Name: "a", Target: &nexuspb.EndpointTarget{}}},
		{"bad name", &nexuspb.EndpointSpec{Name: "a_b", Target: worker(ns, "queue")}},
		{"long name", &nexuspb.EndpointSpec{Name: strings.Repeat("a", 201) + "-", Target: worker(ns, "queue")}},
		{"empty worker", &nexuspb.EndpointSpec{Name: "eval", Target: worker("", "")}},
		{"reserved queue", &nexuspb.EndpointSpec{Name: "eval", Target: worker(ns, "/_sys/queue/1")}},
		{"long queue", &nexuspb.EndpointSpec{Name: "eval", Target: worker(ns, strings.Repeat("q", 1001))}},
		{"missing namespace", &nexuspb.EndpointSpec{Name: "eval", Target: worker("missing", "queue")}},
		{"no URL", &nexuspb.EndpointSpec{Name: "eval", Target: external("")}},
		{"long URL", &nexuspb.EndpointSpec{Name: "eval", Target: external("http://" + strings.Repeat("a", 4096))}},
		{"bad URL", &nexuspb.EndpointSpec{Name: "eval", Target: external("http://a b/%")}},
		{"bad port", &nexuspb.EndpointSpec{Name: "eval", Target: external("http://a:b")}},
		{"bad scheme", &nexuspb.EndpointSpec{Name: "eval", Target: external("ftp://host")}},
		{"no scheme", &nexuspb.EndpointSpec{Name: "eval", Target: external("host")}},
		{"long description", &nexuspb.EndpointSpec{Name: "-", Description: describe(20001), Target: worker(ns, "")}},
	}
	for _, c := range specs {
		resp, err := svc.CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{Spec: c.spec})
		if err == nil {
			created[resp.Endpoint.Id] = c.name
			normalize(resp.Endpoint)
		}
		add("create endpoint "+c.name, resp, err)
	}
	ids := map[string]string{"missing": missing, "empty": "", "short": "x", "bad": strings.Repeat("x", 36), "bad URN": "urn:uuix:" + missing}
	for id, name := range created {
		ids[name] = id
	}

	get := func(when string) {
		for name, id := range ids {
			resp, err := svc.GetNexusEndpoint(ctx, &operatorservice.GetNexusEndpointRequest{Id: id})
			normalize(resp.GetEndpoint())
			add("get endpoint "+name+" "+when, resp, err)
		}
	}
	get("after create")
	// The second update has an old version.
	for _, attempt := range []string{"first", "second"} {
		for name, id := range ids {
			resp, err := svc.UpdateNexusEndpoint(ctx, &operatorservice.UpdateNexusEndpointRequest{
				Id: id, Version: 1, Spec: &nexuspb.EndpointSpec{Name: "eval-updated-" + strings.ReplaceAll(name, " ", "") + suffix, Target: worker(ns, "other")},
			})
			normalize(resp.GetEndpoint())
			add(attempt+" update of endpoint "+name, resp, err)
		}
	}
	invalid, err := svc.UpdateNexusEndpoint(ctx, &operatorservice.UpdateNexusEndpointRequest{Id: missing, Version: 1})
	add("update endpoint without specification", invalid, err)
	get("after update")

	list := func(name string, req *operatorservice.ListNexusEndpointsRequest) {
		resp, err := svc.ListNexusEndpoints(ctx, req)
		for _, endpoint := range resp.GetEndpoints() {
			normalize(endpoint)
		}
		add("list endpoints "+name, resp, err)
	}
	list("by name", &operatorservice.ListNexusEndpointsRequest{Name: "eval-updated-worker" + suffix, PageSize: -1})
	list("by old name", &operatorservice.ListNexusEndpointsRequest{Name: "eval-worker" + suffix})
	list("with negative size", &operatorservice.ListNexusEndpointsRequest{PageSize: -1})
	list("with large size", &operatorservice.ListNexusEndpointsRequest{PageSize: 1001})

	for _, version := range []int64{0, 1} {
		for name, id := range ids {
			resp, err := svc.DeleteNexusEndpoint(ctx, &operatorservice.DeleteNexusEndpointRequest{Id: id, Version: version})
			add("delete endpoint "+name+" at version "+string(rune('0'+version)), resp, err)
		}
	}
	get("after delete")

	// Only the endpoints that were there before are left. Their order depends on random IDs.
	list("that are left", &operatorservice.ListNexusEndpointsRequest{})
	list("one by one", &operatorservice.ListNexusEndpointsRequest{PageSize: 1})
	return answers
}
