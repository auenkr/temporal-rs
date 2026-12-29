package scenarios

import (
	"context"
	"crypto/tls"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	enums "go.temporal.io/api/enums/v1"
	nexus "go.temporal.io/api/nexus/v1"
	"go.temporal.io/api/operatorservice/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/types/known/durationpb"
)

func nexusTLSReceiver(role string, handler http.Handler, hellos *atomic.Int64) (*httptest.Server, error) {
	dir := filepath.Join(os.Getenv("RUNNER_TEMP"), "nexus-history-tls")
	pair, err := tls.LoadX509KeyPair(filepath.Join(dir, role+".pem"), filepath.Join(dir, role+".key"))
	if err != nil {
		return nil, err
	}
	server := httptest.NewUnstartedServer(handler)
	server.TLS = &tls.Config{Certificates: []tls.Certificate{pair}, MinVersion: tls.VersionTLS12}
	if hellos != nil {
		server.TLS.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) {
			hellos.Add(1)
			return nil, nil
		}
	}
	server.StartTLS()
	return server, nil
}

// Require a real TLS attempt and a persisted backoff, not just an idle receiver.
func rejectedNexusTLS(ctx context.Context, env *Env, role string) error {
	var hellos, requests atomic.Int64
	server, err := nexusTLSReceiver(role, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusBadRequest)
	}), &hellos)
	if err != nil {
		return err
	}
	defer server.Close()
	id := uuid.NewString()
	name := "tls-" + id
	_, err = env.Client.OperatorService().CreateNexusEndpoint(ctx, &operatorservice.CreateNexusEndpointRequest{
		Spec: &nexus.EndpointSpec{Name: name, Target: &nexus.EndpointTarget{
			Variant: &nexus.EndpointTarget_External_{External: &nexus.EndpointTarget_External{Url: server.URL + "/fixture"}},
		}},
	})
	if err != nil {
		return err
	}
	service := env.Client.WorkflowService()
	start, err := service.StartNexusOperationExecution(ctx, &wf.StartNexusOperationExecutionRequest{
		Namespace: env.Namespace, OperationId: id, RequestId: uuid.NewString(), Endpoint: name,
		Service: "completion", Operation: "capture", ScheduleToCloseTimeout: durationpb.New(time.Minute),
	})
	if err != nil || !start.GetStarted() || start.GetRunId() == "" {
		return fmt.Errorf("start: %v", err)
	}
	wait, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	for {
		desc, err := service.DescribeNexusOperationExecution(wait, &wf.DescribeNexusOperationExecutionRequest{
			Namespace: env.Namespace, OperationId: id, RunId: start.RunId,
		})
		if err != nil {
			return err
		}
		info := desc.GetInfo()
		if requests.Load() != 0 || info.GetStatus() != enums.NEXUS_OPERATION_EXECUTION_STATUS_RUNNING {
			return fmt.Errorf("unexpected HTTP delivery or terminal state: requests=%d status=%v", requests.Load(), info.GetStatus())
		}
		if info.GetState() == enums.PENDING_NEXUS_OPERATION_STATE_BACKING_OFF {
			if hellos.Load() < 1 || info.GetAttempt() != 1 || info.GetLastAttemptFailure() == nil || info.GetNextAttemptScheduleTime() == nil {
				return fmt.Errorf("missing TLS rejection evidence: client hellos=%d attempt=%d", hellos.Load(), info.GetAttempt())
			}
			break
		}
		select {
		case <-wait.Done():
			return wait.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
	_, err = service.TerminateNexusOperationExecution(ctx, &wf.TerminateNexusOperationExecutionRequest{
		Namespace: env.Namespace, OperationId: id, RunId: start.RunId, RequestId: uuid.NewString(), Reason: "TLS control complete",
	})
	if err != nil {
		return err
	}
	server.Close()
	if requests.Load() != 0 {
		return fmt.Errorf("unexpected HTTP request after rejected handshake")
	}
	fmt.Printf("Nexus TLS control %s hellos=%d requests=0 backoff=1\n", role, hellos.Load())
	return nil
}
