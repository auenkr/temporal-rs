package scenarios

import (
	"context"
	"fmt"
	"maps"
	"time"

	"github.com/auenkr/temporal-rs/evals/internal/cluster"
	wf "go.temporal.io/api/workflowservice/v1"
	activitypb "go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func HistoryStandaloneWaitSwap(original string) Scenario {
	return standaloneReplacement(original, "history_standalone_wait_swap")
}

type activityWaitResult struct {
	response *wf.DescribeActivityExecutionResponse
	err      error
}

type localWaitDeadline struct{ context.Context }

func (localWaitDeadline) Deadline() (time.Time, bool) { return time.Time{}, false }

func interruptActivityWait(ctx context.Context, query *wf.DescribeActivityExecutionRequest, snapshot *wf.DescribeActivityExecutionResponse, want codes.Code) error {
	rows, err := canceledRows(ctx, query)
	if err != nil {
		return err
	}
	sent := make(closePollSent, 1)
	conn, err := grpc.NewClient(cluster.FrontendAddress, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry(), grpc.WithStatsHandler(sent))
	if err != nil {
		return err
	}
	defer conn.Close()
	api := wf.NewWorkflowServiceClient(conn)
	budget := 10 * time.Second
	if want == codes.DeadlineExceeded {
		budget = 2 * time.Second
	}
	call, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	if want == codes.DeadlineExceeded {
		call = localWaitDeadline{call}
	}
	done := make(chan activityWaitResult, 1)
	start := time.Now()
	go func() { done <- describeWithToken(call, api, query, snapshot) }()
	select {
	case <-sent:
	case early := <-done:
		return fmt.Errorf("Describe failed before send: %v", early.err)
	case <-call.Done():
		return fmt.Errorf("Describe not sent: %w", call.Err())
	}
	select {
	case early := <-done:
		return fmt.Errorf("Describe did not remain pending: %v %v", early.response, early.err)
	case <-time.After(500 * time.Millisecond):
	}
	if want == codes.Canceled {
		cancel()
	}
	select {
	case observed := <-done:
		if ctx.Err() != nil || observed.response != nil || status.Code(observed.err) != want || status.FromContextError(call.Err()).Code() != want {
			return fmt.Errorf("interrupted Describe want=%s response=%v err=%v context=%v", want, observed.response, observed.err, call.Err())
		}
	case <-time.After(4 * time.Second):
		return fmt.Errorf("Describe did not stop on %s", want)
	}
	after, err := canceledRows(ctx, query)
	if err != nil || !maps.Equal(rows, after) {
		return fmt.Errorf("interrupted Describe changed SQL: %v", err)
	}
	fmt.Printf("pending Describe run=%s code=%s elapsed=%s SQL=unchanged\n", query.RunId, want, time.Since(start))
	return nil
}

func describeWithToken(ctx context.Context, api wf.WorkflowServiceClient, query *wf.DescribeActivityExecutionRequest, snapshot *wf.DescribeActivityExecutionResponse) activityWaitResult {
	if len(snapshot.GetLongPollToken()) == 0 || snapshot.GetRunId() != query.RunId {
		return activityWaitResult{err: fmt.Errorf("missing or wrong-run snapshot for %s", query.RunId)}
	}
	request := proto.Clone(query).(*wf.DescribeActivityExecutionRequest)
	request.LongPollToken = snapshot.GetLongPollToken()
	response, err := api.DescribeActivityExecution(ctx, request)
	return activityWaitResult{response: response, err: err}
}

func unchangedActivityWait(ctx context.Context, api wf.WorkflowServiceClient, query *wf.DescribeActivityExecutionRequest, snapshot *wf.DescribeActivityExecutionResponse) error {
	deadline, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	start := time.Now()
	observed := describeWithToken(deadline, api, query, snapshot)
	elapsed := time.Since(start)
	if elapsed < time.Second || deadline.Err() != nil || observed.err != nil || !proto.Equal(observed.response, &wf.DescribeActivityExecutionResponse{}) {
		return fmt.Errorf("unchanged %s run=%s elapsed=%s response=%v error=%v", snapshot.GetInfo().GetStatus(), query.RunId, elapsed, observed.response, observed.err)
	}
	fmt.Printf("unchanged %s run=%s elapsed=%s empty=true\n", snapshot.GetInfo().GetStatus(), query.RunId, elapsed)
	return nil
}

func advancedActivityWait(ctx context.Context, api wf.WorkflowServiceClient, query *wf.DescribeActivityExecutionRequest, before, started *wf.DescribeActivityExecutionResponse) error {
	rows, err := canceledRows(ctx, query)
	if err != nil {
		return err
	}
	deadline, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	observed := describeWithToken(deadline, api, query, before)
	return compareActivityWait(ctx, query, rows, false, observed, started)
}

func compareActivityWait(ctx context.Context, query *wf.DescribeActivityExecutionRequest, rows map[string]string, closed bool, observed activityWaitResult, expected *wf.DescribeActivityExecutionResponse) error {
	after, err := canceledRows(ctx, query)
	if err != nil || !maps.Equal(rows, after) {
		return fmt.Errorf("wait SQL changed run=%s closed=%t: %v", query.RunId, closed, err)
	}
	if observed.err != nil || observed.response.GetInfo() == nil {
		return fmt.Errorf("wait response=%v error=%v", observed.response, observed.err)
	}
	actual := proto.Clone(observed.response).(*wf.DescribeActivityExecutionResponse)
	fmt.Printf("wait run=%s closed=%t SQL=unchanged estimated-bytes=%d->%d\n", query.RunId, closed, expected.Info.StateSizeBytes, actual.Info.StateSizeBytes)
	actual.Info.StateSizeBytes = expected.Info.StateSizeBytes
	if !proto.Equal(actual, expected) {
		return fmt.Errorf("wait response=%v info=%v outcome=%v", cancelFields(expected, actual, false), cancelFields(expected.Info, actual.Info, true), cancelFields(expected.GetOutcome(), actual.GetOutcome(), true))
	}
	return nil
}

// Observe the original calls before starting the replacement. A successful
// resubmission must not mask how either transport reported process loss.
func replaceDuringDescribe(ctx context.Context, env *Env, api wf.WorkflowServiceClient, query *wf.DescribeActivityExecutionRequest, snapshot *wf.DescribeActivityExecutionResponse, from, to string) error {
	ns, err := api.DescribeNamespace(ctx, &wf.DescribeNamespaceRequest{Namespace: query.Namespace})
	if err != nil {
		return err
	}
	rows, err := canceledRows(ctx, query)
	if err != nil {
		return err
	}
	checkRows := func(phase string) error {
		after, err := canceledRows(ctx, query)
		if err != nil || !maps.Equal(rows, after) {
			return fmt.Errorf("pending Describe SQL changed %s: %v", phase, err)
		}
		return nil
	}
	call, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	type outcome struct {
		path        string
		nilResponse bool
		err         error
	}
	done := make(chan outcome, 2)
	for _, address := range []string{"127.0.0.1:7234", cluster.FrontendAddress} {
		sent := make(closePollSent, 1)
		conn, err := grpc.NewClient("passthrough:///"+address, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry(), grpc.WithStatsHandler(sent))
		if err != nil {
			return err
		}
		defer conn.Close()
		go func() {
			if address == cluster.FrontendAddress {
				result := describeWithToken(call, wf.NewWorkflowServiceClient(conn), query, snapshot)
				done <- outcome{"frontend", result.response == nil, result.err}
				return
			}
			input := proto.Clone(query).(*wf.DescribeActivityExecutionRequest)
			input.LongPollToken = snapshot.GetLongPollToken()
			resp, err := activitypb.NewActivityServiceClient(conn).DescribeActivityExecution(call, &activitypb.DescribeActivityExecutionRequest{NamespaceId: ns.GetNamespaceInfo().GetId(), FrontendRequest: input})
			done <- outcome{"history", resp == nil, err}
		}()
		select {
		case <-sent:
		case result := <-done:
			return fmt.Errorf("early Describe %s: %v", result.path, result.err)
		case <-call.Done():
			return call.Err()
		}
	}
	select {
	case result := <-done:
		return fmt.Errorf("Describe did not remain pending %s: %v", result.path, result.err)
	case <-time.After(500 * time.Millisecond):
	}
	if err := checkRows("before crash"); err != nil {
		return err
	}
	if len(done) != 0 || call.Err() != nil {
		return fmt.Errorf("wait ended before History crash")
	}
	start := time.Now()
	if err := env.Cluster.CrashService("history"); err != nil {
		return err
	}
	for range 2 {
		result := <-done
		fmt.Printf("Describe crash %s->%s run=%s path=%s nil=%t code=%s elapsed=%s err=%v\n", from, to, query.RunId, result.path, result.nilResponse, status.Code(result.err), time.Since(start), result.err)
		if call.Err() != nil || !result.nilResponse || status.Code(result.err) != codes.Unavailable {
			return fmt.Errorf("unexpected interrupted Describe %s: %v context=%v", result.path, result.err, call.Err())
		}
	}
	if err := checkRows("after crash"); err != nil {
		return err
	}
	if err := env.Cluster.StartStoppedHistory(ctx, to); err != nil {
		return err
	}
	if err := checkRows("after replacement"); err != nil {
		return err
	}
	fmt.Printf("Describe crash %s->%s run=%s SQL=unchanged fields=%d\n", from, to, query.RunId, len(rows))
	return nil
}
