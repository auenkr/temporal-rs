package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	namespacepb "go.temporal.io/api/namespace/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func frontendLifecycle(system, admin, reader context.Context, service wf.WorkflowServiceClient, first, second string) error {
	var differences []error
	compare := func(label string, got proto.Message) {
		if err := compareLifecycle(label, got); err != nil {
			differences = append(differences, err)
		}
	}
	failure := func(label string, err error, code codes.Code, detail string) {
		if status.Code(err) != code {
			differences = append(differences, fmt.Errorf("%s expected %s, got %v", label, code, err))
			return
		}
		result := status.Convert(err).Proto()
		if detail != "" && (len(result.Details) != 1 || string(result.Details[0].MessageName().Name()) != detail) {
			differences = append(differences, fmt.Errorf("%s missing %s: %v", label, detail, result))
		}
		fmt.Printf("lifecycle %s %s %q details=%d\n", label, code, result.Message, len(result.Details))
		compare(label, result)
	}
	request := &wf.RegisterNamespaceRequest{
		Namespace: first, Description: "original", OwnerEmail: "owner@example.test",
		Data: map[string]string{"keep": "yes", "edit": "old"}, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour),
	}
	_, err := service.RegisterNamespace(reader, request)
	failure("reader-register", err, codes.PermissionDenied, "")
	if _, err := service.RegisterNamespace(admin, request); err != nil {
		return fmt.Errorf("admin register: %w", err)
	}
	_, err = service.RegisterNamespace(admin, request)
	failure("duplicate", err, codes.AlreadyExists, "NamespaceAlreadyExistsFailure")
	for _, name := range []string{second, "lifecycle-third"} {
		if _, err := service.RegisterNamespace(system, &wf.RegisterNamespaceRequest{
			Namespace: name, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour),
		}); err != nil {
			return err
		}
	}
	_, err = service.RegisterNamespace(system, &wf.RegisterNamespaceRequest{Namespace: "lifecycle-invalid"})
	failure("missing-retention", err, codes.InvalidArgument, "")
	_, err = service.DescribeNamespace(system, &wf.DescribeNamespaceRequest{Namespace: "lifecycle-absent"})
	failure("missing", err, codes.NotFound, "NamespaceNotFoundFailure")
	_, err = service.ListNamespaces(admin, &wf.ListNamespacesRequest{})
	failure("namespace-admin-list", err, codes.PermissionDenied, "")
	describe := &wf.DescribeNamespaceRequest{Namespace: first}
	initial, err := service.DescribeNamespace(reader, describe)
	if err != nil {
		return err
	}
	id := initial.GetNamespaceInfo().GetId()
	if _, err := uuid.Parse(id); err != nil || initial.GetNamespaceInfo().GetState() != enumspb.NAMESPACE_STATE_REGISTERED {
		return fmt.Errorf("invalid registered namespace: %v", initial)
	}
	byID, err := service.DescribeNamespace(system, &wf.DescribeNamespaceRequest{Id: id})
	if err != nil || !proto.Equal(initial, byID) {
		return fmt.Errorf("ID lookup: %v %v", byID, err)
	}
	for _, weak := range []bool{false, true} {
		_, err := service.DescribeNamespace(system, &wf.DescribeNamespaceRequest{Namespace: first, Id: id, WeakConsistency: weak})
		failure(fmt.Sprintf("both-identifiers-%t", weak), err, codes.InvalidArgument, "")
	}
	if err := lifecyclePages(system, service, initial, second); err != nil {
		return err
	}
	initial.NamespaceInfo.Id = ""
	compare("registered", initial)
	update := &wf.UpdateNamespaceRequest{
		Namespace: first, UpdateInfo: &namespacepb.UpdateNamespaceInfo{Description: "changed", Data: map[string]string{"edit": "new"}},
		Config: &namespacepb.NamespaceConfig{WorkflowExecutionRetentionTtl: durationpb.New(48 * time.Hour)},
	}
	_, err = service.UpdateNamespace(reader, update)
	failure("reader-update", err, codes.PermissionDenied, "")
	updated, err := service.UpdateNamespace(admin, update)
	if err != nil {
		return err
	}
	info := updated.GetNamespaceInfo()
	if info.GetId() != id || info.GetData()["keep"] != "yes" || info.GetData()["edit"] != "new" || info.GetDescription() != "changed" ||
		info.GetOwnerEmail() != request.OwnerEmail || updated.GetConfig().GetWorkflowExecutionRetentionTtl().AsDuration() != 48*time.Hour {
		return fmt.Errorf("update lost fields: %v", updated)
	}
	info.Id = ""
	compare("updated", updated)
	deprecate := &wf.DeprecateNamespaceRequest{Namespace: first}
	_, err = service.DeprecateNamespace(reader, deprecate)
	failure("reader-deprecate", err, codes.PermissionDenied, "")
	if _, err := service.DeprecateNamespace(admin, deprecate); err != nil {
		return err
	}
	deprecated, err := service.DescribeNamespace(reader, describe)
	if err != nil || deprecated.GetNamespaceInfo().GetId() != id || deprecated.GetNamespaceInfo().GetState() != enumspb.NAMESPACE_STATE_DEPRECATED {
		return fmt.Errorf("deprecation: %v %v", deprecated, err)
	}
	if err := lifecyclePages(system, service, deprecated, second); err != nil {
		return err
	}
	deprecated.NamespaceInfo.Id = ""
	compare("deprecated", deprecated)
	return errors.Join(differences...)
}

func lifecyclePages(ctx context.Context, service wf.WorkflowServiceClient, primary *wf.DescribeNamespaceResponse, second string) error {
	all, err := service.ListNamespaces(ctx, &wf.ListNamespacesRequest{})
	if err != nil {
		return err
	}
	seen := map[string]bool{}
	for _, item := range all.Namespaces {
		name := item.GetNamespaceInfo().GetName()
		if seen[name] || name == "lifecycle-invalid" {
			return fmt.Errorf("unexpected namespace %s", name)
		}
		seen[name] = true
		if name == primary.NamespaceInfo.Name && !proto.Equal(item, primary) {
			return fmt.Errorf("list and describe disagree: %v vs %v", item, primary)
		}
	}
	if !seen[primary.NamespaceInfo.Name] || !seen[second] || !seen["lifecycle-third"] || len(all.NextPageToken) != 0 {
		return fmt.Errorf("unexpected default list: %v", seen)
	}
	for _, size := range []int32{1, 2} {
		request := &wf.ListNamespacesRequest{PageSize: size}
		offset := 0
		for {
			page, err := service.ListNamespaces(ctx, request)
			if err != nil {
				return err
			}
			if len(page.Namespaces) > int(size) || len(page.Namespaces) == 0 && len(page.NextPageToken) != 0 {
				return fmt.Errorf("invalid page size or no progress: %v", page)
			}
			for _, item := range page.Namespaces {
				if offset >= len(all.Namespaces) || !proto.Equal(item, all.Namespaces[offset]) {
					return fmt.Errorf("pagination mismatch at offset %d size %d", offset, size)
				}
				offset++
			}
			if len(page.NextPageToken) == 0 {
				break
			}
			request.NextPageToken = page.NextPageToken
		}
		if offset != len(all.Namespaces) {
			return fmt.Errorf("pagination ended at %d of %d", offset, len(all.Namespaces))
		}
		fmt.Printf("lifecycle state=%s pageSize=%d verified=%d\n", primary.NamespaceInfo.State, size, offset)
	}
	return nil
}

func compareLifecycle(label string, got proto.Message) error {
	name := filepath.Join(os.Getenv("RESULTS"), "lifecycle-"+label+".json")
	if os.Getenv("FRONTEND_IMPL") == "go" {
		data, err := protojson.Marshal(got)
		if err != nil {
			return err
		}
		return os.WriteFile(name, data, 0600)
	}
	data, err := os.ReadFile(name)
	if err != nil {
		return err
	}
	want := got.ProtoReflect().New().Interface()
	if err := protojson.Unmarshal(data, want); err != nil {
		return err
	}
	if !proto.Equal(got, want) {
		return fmt.Errorf("%s Rust %v Go %v", label, got, want)
	}
	return nil
}
