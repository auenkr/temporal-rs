package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	nexuspb "go.temporal.io/api/nexus/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Go ranges over a map, so either value can win. Both entries contribute to
// the normalized byte count even though only one key is stored.
func (s *standaloneTargets) checkHeaderCollisions(ctx context.Context, api wf.WorkflowServiceClient, ns, writer string) error {
	if os.Getenv("EVALS_NEXUS_PREFIX_CASE") == "true" {
		req := s.nexusStart(ns, "blocked-"+writer)
		req.NexusHeader = map[string]string{"I-Probe": "a", "i-probe": "b"}
		_, err := api.StartNexusOperationExecution(ctx, req)
		if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != `nexus_header contains keys with a rejected prefix: ["i-probe"]` {
			return fmt.Errorf("%s configured collision: %v", writer, err)
		}
		fmt.Printf("Nexus configured prefix writer=%s rejected once\n", writer)
	}
	wins := [2]int{}
	for i := 0; i < 6; i++ {
		key := []string{"X-I", "X-İ"}[i%2]
		first, second := "one", "two"
		if i < 2 {
			first = strings.Repeat("a", 4093)
			second = strings.Repeat("b", 4093)
		}
		req := s.nexusStart(ns, fmt.Sprintf("collision-%s-%d", writer, i))
		req.NexusHeader = map[string]string{key: first, "x-i": second}
		start, err := api.StartNexusOperationExecution(ctx, req)
		if err != nil || !start.GetStarted() || start.GetRunId() == "" {
			return fmt.Errorf("%s start collision %d: %v %v", writer, i, start, err)
		}
		desc, err := api.DescribeNexusOperationExecution(ctx, &wf.DescribeNexusOperationExecutionRequest{
			Namespace: ns, OperationId: req.OperationId, RunId: start.RunId,
		})
		h := desc.GetInfo().GetNexusHeader()
		if err != nil || desc.GetRunId() != start.RunId || len(h) != 1 || (h["x-i"] != first && h["x-i"] != second) {
			return fmt.Errorf("%s collision %d did not retain one normalized input: %v", writer, i, err)
		}
		if h["x-i"] == first {
			wins[0]++
		} else {
			wins[1]++
		}
		if i < 2 {
			over := s.nexusStart(ns, fmt.Sprintf("oversize-%s-%d", writer, i))
			over.NexusHeader = map[string]string{key: first, "x-i": second + "!"}
			_, err := api.StartNexusOperationExecution(ctx, over)
			if status.Code(err) != codes.InvalidArgument || status.Convert(err).Message() != "nexus_header exceeds size limit" {
				return fmt.Errorf("%s collision at 8193 bytes: %v", writer, err)
			}
		}
	}
	fmt.Printf("Nexus map collisions writer=%s original=%d lowercase=%d limit=8192 over=rejected\n", writer, wins[0], wins[1])
	return checkNexusHTTPNames(ctx, api, ns, writer)
}

// Write the literal HTTP/1.1 field names on the fixture's loopback socket.
// net/http's client otherwise canonicalizes or rejects them before sending.
func nexusFieldRequest(ctx context.Context, path, fields string) (int, string, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", "127.0.0.1:7243")
	if err != nil {
		return 0, "", err
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(15 * time.Second)); err != nil {
		return 0, "", err
	}
	_, err = fmt.Fprintf(conn, "POST %s HTTP/1.1\r\nHost: 127.0.0.1:7243\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: 2\r\n%s\r\n\r\n42", path, fields)
	if err != nil {
		return 0, "", err
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodPost})
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body), err
}

func checkNexusHTTPNames(ctx context.Context, api wf.WorkflowServiceClient, ns, writer string) error {
	queue := "header-" + uuid.NewString()
	path := "/namespaces/" + ns + "/task-queues/" + queue + "/nexus-services/svc/echo"
	// The invalid timeout is a handler marker. A parser-level 400 must not
	// be mistaken for Nexus rejecting a request it successfully received.
	for _, name := range []string{"X-I", "X-İ", "X-ΟΣ", "X Bad"} {
		code, body, err := nexusFieldRequest(ctx, path, name+": v\r\nRequest-Timeout: 1h")
		reached := strings.Contains(body, "invalid request timeout header")
		if err != nil || code != http.StatusBadRequest || reached != (name == "X-I") {
			return fmt.Errorf("%s HTTP field %q: status=%d body=%q err=%v", writer, name, code, body, err)
		}
	}
	for _, names := range [][2]string{{"X-Case", "x-case"}, {"x-case", "X-Case"}} {
		call, cancel := context.WithTimeout(ctx, 25*time.Second)
		done := headerWorker(call, api, ns, queue, "first", "")
		code, body, err := nexusFieldRequest(call, path, names[0]+": first\r\n"+names[1]+": second")
		if err != nil || code != http.StatusOK || body != "42" {
			cancel()
		}
		pollErr := <-done
		cancel()
		if err != nil || code != http.StatusOK || body != "42" || pollErr != nil {
			return fmt.Errorf("%s HTTP repeated fields %v: status=%d body=%q err=%v worker=%v", writer, names, code, body, err, pollErr)
		}
	}
	fmt.Printf("Nexus HTTP fields writer=%s invalid=3 valid=1 first-value=2\n", writer)
	return nil
}

func headerWorker(call context.Context, api wf.WorkflowServiceClient, ns, queue, want, prefix string) <-chan error {
	done := make(chan error, 1)
	go func() {
		task, err := api.PollNexusTaskQueue(call, &wf.PollNexusTaskQueueRequest{
			Namespace: ns, Identity: "header-worker", TaskQueue: &taskqueuepb.TaskQueue{Name: queue},
		})
		input := task.GetRequest()
		if err != nil || input.GetHeader()["x-case"] != want || input.GetHeader()["i-probe"] != prefix || input.GetStartOperation().GetOperation() != "echo" {
			done <- fmt.Errorf("worker header length=%d: %v", len(input.GetHeader()["x-case"]), err)
			return
		}
		out := &nexuspb.StartOperationResponse{Variant: &nexuspb.StartOperationResponse_SyncSuccess{
			SyncSuccess: &nexuspb.StartOperationResponse_Sync{Payload: input.GetStartOperation().GetPayload()},
		}}
		_, err = api.RespondNexusTaskCompleted(call, &wf.RespondNexusTaskCompletedRequest{
			Namespace: ns, Identity: "header-worker", TaskToken: task.TaskToken, PollerGroupId: task.PollerGroupId,
			Response: &nexuspb.Response{Variant: &nexuspb.Response_StartOperation{StartOperation: out}},
		})
		done <- err
	}()
	return done
}
