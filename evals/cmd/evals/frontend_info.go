package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	"github.com/auenkr/temporal-rs/evals/internal/scenarios"
	"github.com/google/uuid"
	rules "go.temporal.io/api/rules/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func frontendInfo(ctx context.Context, env *scenarios.Env) error {
	if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("FRONTEND_TRACE_DIR") == "" || os.Getenv("RESULTS") == "" {
		return errors.New("frontend_info requires the paired Actions trace")
	}
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	client := wf.NewWorkflowServiceClient(conn)
	var differences []error
	compare := func(label string, value proto.Message) {
		if err := compareLifecycle("info-"+label, value); err != nil {
			differences = append(differences, err)
		}
	}
	reject := func(label string, err error, expected codes.Code) {
		if status.Code(err) != expected {
			differences = append(differences, fmt.Errorf("%s expected %s, got %v", label, expected, err))
			return
		}
		fmt.Printf("INFO %s %s %q\n", label, expected, status.Convert(err).Message())
		compare(label, status.Convert(err).Proto())
	}
	info, err := client.GetClusterInfo(ctx, &wf.GetClusterInfoRequest{})
	if err != nil {
		return err
	}
	if id, err := uuid.Parse(info.ClusterId); err != nil || id == uuid.Nil {
		return fmt.Errorf("invalid cluster ID %q", info.ClusterId)
	}
	info.ClusterId = ""
	compare("cluster", info)
	system, err := client.GetSystemInfo(ctx, &wf.GetSystemInfoRequest{})
	if err != nil {
		return err
	}
	compare("system", system)
	attrs, err := client.GetSearchAttributes(ctx, &wf.GetSearchAttributesRequest{})
	if err != nil {
		return err
	}
	compare("search", attrs)
	fmt.Printf("INFO cluster=%s version=%s keys=%d\n", info.ClusterName, system.ServerVersion, len(attrs.Keys))
	const enabled = "rules-enabled"
	_, err = client.RegisterNamespace(ctx, &wf.RegisterNamespaceRequest{Namespace: enabled, WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour)})
	if err != nil {
		return err
	}
	_, err = client.CreateWorkflowRule(ctx, &wf.CreateWorkflowRuleRequest{Namespace: env.Namespace})
	reject("disabled-create", err, codes.Unimplemented)
	_, err = client.DescribeWorkflowRule(ctx, &wf.DescribeWorkflowRuleRequest{Namespace: env.Namespace})
	reject("disabled-describe", err, codes.Unimplemented)
	_, err = client.ListWorkflowRules(ctx, &wf.ListWorkflowRulesRequest{Namespace: env.Namespace})
	reject("disabled-list", err, codes.Unimplemented)
	_, err = client.DeleteWorkflowRule(ctx, &wf.DeleteWorkflowRuleRequest{Namespace: env.Namespace})
	reject("disabled-delete", err, codes.Unimplemented)
	_, err = client.TriggerWorkflowRule(ctx, &wf.TriggerWorkflowRuleRequest{Namespace: enabled})
	reject("unsupported-trigger", err, codes.Unimplemented)
	request := &wf.CreateWorkflowRuleRequest{Namespace: enabled, Identity: "evals", Description: "round trip"}
	_, err = client.CreateWorkflowRule(ctx, request)
	reject("missing-spec", err, codes.InvalidArgument)
	request.Spec = &rules.WorkflowRuleSpec{Id: "rule-one"}
	created, err := client.CreateWorkflowRule(ctx, request)
	if err != nil {
		return errors.Join(append(differences, err)...)
	}
	if created.GetRule().GetCreateTime().CheckValid() != nil || !proto.Equal(created.Rule.Spec, request.Spec) {
		return fmt.Errorf("invalid created rule: %v", created)
	}
	_, err = client.CreateWorkflowRule(ctx, request)
	reject("duplicate", err, codes.InvalidArgument)
	read := &wf.DescribeWorkflowRuleRequest{Namespace: enabled, RuleId: request.Spec.Id}
	described, err := client.DescribeWorkflowRule(ctx, read)
	if err != nil || !proto.Equal(described.GetRule(), created.Rule) {
		return fmt.Errorf("describe %v: %v", described, err)
	}
	list := &wf.ListWorkflowRulesRequest{Namespace: enabled}
	listed, err := client.ListWorkflowRules(ctx, list)
	if err != nil || len(listed.Rules) != 1 || !proto.Equal(listed.Rules[0], created.Rule) {
		return fmt.Errorf("list %v: %v", listed, err)
	}
	created.Rule.CreateTime = nil
	described.Rule.CreateTime = nil
	listed.Rules[0].CreateTime = nil
	compare("create", created)
	compare("describe", described)
	compare("list", listed)
	remove := &wf.DeleteWorkflowRuleRequest{Namespace: enabled, RuleId: request.Spec.Id}
	deleted, err := client.DeleteWorkflowRule(ctx, remove)
	if err != nil {
		return err
	}
	compare("delete", deleted)
	_, err = client.DeleteWorkflowRule(ctx, remove)
	reject("repeat-delete", err, codes.InvalidArgument)
	_, err = client.DescribeWorkflowRule(ctx, read)
	reject("after-delete", err, codes.InvalidArgument)
	empty, err := client.ListWorkflowRules(ctx, list)
	if err != nil || len(empty.Rules) != 0 {
		return fmt.Errorf("list after delete %v: %v", empty, err)
	}
	compare("empty", empty)
	return errors.Join(differences...)
}
