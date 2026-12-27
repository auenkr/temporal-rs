package scenarios

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/server/api/adminservice/v1"
	historyspb "go.temporal.io/server/api/history/v1"
	"go.temporal.io/server/api/historyservice/v1"
	tokenspb "go.temporal.io/server/api/token/v1"
	"go.temporal.io/server/common"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func rawTokenPrecedence(ctx context.Context, ns string, execution, alternate *commonpb.WorkflowExecution, version string, saved []byte, histories *historyspb.VersionHistories) error {
	direct, err := historyConn(ctx)
	if err != nil {
		return err
	}
	defer direct.Close()
	front, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
	if err != nil {
		return err
	}
	defer front.Close()
	host := historyservice.NewHistoryServiceClient(direct)
	admin := adminservice.NewAdminServiceClient(front)
	type request = adminservice.GetWorkflowExecutionRawHistoryV2Request
	call := func(ctx context.Context, viaAdmin bool, req *request) (rawSwitchPage, error) {
		if version == "V1" {
			legacy := &adminservice.GetWorkflowExecutionRawHistoryRequest{
				NamespaceId: ns, Execution: req.Execution, MaximumPageSize: req.MaximumPageSize, NextPageToken: req.NextPageToken,
				StartEventId: req.StartEventId, StartEventVersion: req.StartEventVersion, EndEventId: req.EndEventId, EndEventVersion: req.EndEventVersion,
			}
			if viaAdmin {
				return admin.GetWorkflowExecutionRawHistory(ctx, legacy)
			}
			reply, err := host.GetWorkflowExecutionRawHistory(ctx, &historyservice.GetWorkflowExecutionRawHistoryRequest{NamespaceId: ns, Request: legacy})
			return reply.GetResponse(), err
		}
		if viaAdmin {
			return admin.GetWorkflowExecutionRawHistoryV2(ctx, req)
		}
		reply, err := host.GetWorkflowExecutionRawHistoryV2(ctx, &historyservice.GetWorkflowExecutionRawHistoryV2Request{NamespaceId: ns, Request: req})
		return reply.GetResponse(), err
	}
	type expected struct {
		code codes.Code
		text string
	}
	invalid := func(text string) expected { return expected{codes.InvalidArgument, text} }
	malformed := expected{codes.Unknown, "proto:\u00a0cannot parse invalid wire-format data"}
	masked := expected{codes.Unknown, "something went wrong, please retry (8ebadbc7)"}
	missing, err := proto.Marshal(&tokenspb.RawHistoryContinuation{RunId: execution.RunId})
	if err != nil {
		return err
	}
	bad := []byte{0xff}
	var failures []error
	check := func(name string, req *request, directWant, adminWant expected) {
		req.NamespaceId = ns
		if req.Execution == nil {
			req.Execution = execution
		}
		var directStatus *status.Status
		for index, want := range []expected{directWant, adminWant} {
			bounded, cancel := context.WithTimeout(ctx, 8*time.Second)
			page, err := call(bounded, index == 1, req)
			surface := []string{"History", "Admin"}[index]
			first := status.Convert(err)
			fmt.Printf("%s %s %s first: %s %q\n", version, surface, name, first.Code(), first.Message())
			retries := 0
			for index == 1 && status.Code(err) == codes.Unavailable && strings.Contains(err.Error(), "127.0.0.1:7234: connect: connection refused") && bounded.Err() == nil {
				time.Sleep(100 * time.Millisecond)
				retries++
				page, err = call(bounded, true, req)
			}
			cancel()
			actual := status.Convert(err)
			message := actual.Message()
			if index == 0 {
				directStatus = actual
				if want.code == codes.Internal {
					message, want.text = rawDiagnosticText(message), rawDiagnosticText(want.text)
				}
			} else if want.code == codes.Internal {
				want.text = "something went wrong, please retry (" + common.ErrorHash(directStatus.Err()) + ")"
			}
			if retries > 0 {
				fmt.Printf("%s %s %s after %d retries: %s %q\n", version, surface, name, retries, actual.Code(), actual.Message())
			}
			if actual.Code() != want.code || message != want.text || len(page.GetHistoryBatches())+len(page.GetHistoryNodeIds())+len(page.GetNextPageToken()) != 0 || page.GetVersionHistory() != nil {
				failures = append(failures, fmt.Errorf("%s %s expected %s %q without data, got %v, %v", surface, name, want.code, want.text, page, err))
			}
		}
	}
	check("truncated varint", &request{MaximumPageSize: 1, StartEventId: 1, NextPageToken: bad}, malformed, masked)
	check("truncated field", &request{MaximumPageSize: 1, StartEventId: 1, NextPageToken: []byte{0x0a, 3, 'x'}}, malformed, masked)
	noHistory := invalid("Invalid version histories.")
	check("missing histories", &request{MaximumPageSize: 1, StartEventId: 1, NextPageToken: missing}, noHistory, noHistory)
	pageSize, noRange := invalid("Invalid PageSize."), invalid("Invalid event query range.")
	if version == "V1" {
		check("zero page and bad token", &request{StartEventId: 1, NextPageToken: bad}, pageSize, pageSize)
		check("empty range and bad token", &request{MaximumPageSize: 1, NextPageToken: bad}, noRange, noRange)
	} else {
		check("zero page and bad token", &request{StartEventId: 1, NextPageToken: bad}, malformed, pageSize)
		check("empty range and bad token", &request{MaximumPageSize: 1, NextPageToken: bad}, malformed, noRange)
		check("bad run and bad token", &request{Execution: &commonpb.WorkflowExecution{WorkflowId: execution.WorkflowId, RunId: "bad"}, MaximumPageSize: 1, StartEventId: 1, NextPageToken: bad}, malformed, invalid("Invalid RunId."))
		other := &commonpb.WorkflowExecution{WorkflowId: execution.WorkflowId, RunId: alternate.RunId}
		unknown := expected{codes.Internal, fmt.Sprintf("version histories does not contains given item: %v, %v", &historyspb.VersionHistoryItem{EventId: 3, Version: 9}, histories)}
		maskedVersion := expected{code: codes.Internal}
		check("unknown end and wrong run", &request{Execution: other, MaximumPageSize: 1, EndEventId: 4, EndEventVersion: 9, NextPageToken: saved}, unknown, maskedVersion)
		negative := invalid("Invalid FirstEventId and NextEventId combination.")
		check("negative start and wrong run", &request{Execution: other, MaximumPageSize: 1, StartEventId: -1, StartEventVersion: 10, NextPageToken: saved}, negative, negative)
		mismatch := invalid("Invalid pagination token.")
		for _, start := range []int64{4, 5} {
			check(fmt.Sprintf("changed bounds %d..4", start), &request{MaximumPageSize: 1, StartEventId: start, StartEventVersion: 10, EndEventId: 4, EndEventVersion: 10, NextPageToken: saved}, mismatch, mismatch)
		}
	}
	return errors.Join(failures...)
}
