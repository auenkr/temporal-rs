package scenarios

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/google/uuid"
	enumspb "go.temporal.io/api/enums/v1"
	errordetailspb "go.temporal.io/api/errordetails/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/matchingservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// Keep the namespace index intact. Matching refreshes only once an hour here.
func QuorumRPC(impl string) Scenario {
	return Scenario{Name: "quorum_rpc", Once: true, Run: func(ctx context.Context, e *Env) error {
		if os.Getenv("GITHUB_ACTIONS") != "true" || os.Getenv("RPC_QUORUM") != "true" || os.Getenv("DBNAME") != "temporal_rename_rpc_"+impl {
			return fmt.Errorf("requires disposable RPC ring")
		}
		peers := e.Cluster.PIDs()
		conn, err := grpc.NewClient("127.0.0.1:7235", grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		matching := matchingservice.NewMatchingServiceClient(conn)
		type probe struct{ method, suffix, name, id, queue, cache string }
		var probes []probe
		verify := func(p probe) (string, error) {
			cmd := exec.CommandContext(ctx, "../bin/rename-fixture", "healthy", p.name, p.suffix)
			cmd.Stderr = os.Stderr
			raw, err := cmd.Output()
			if err != nil {
				return "", err
			}
			id := strings.TrimSpace(string(raw))
			_, err = uuid.Parse(id)
			return id, err
		}
		ring := func(mode string) error {
			out, err := exec.CommandContext(ctx, "bash", "matching/testdata/cassandra/ring.sh", mode).CombinedOutput()
			fmt.Printf("ring %s %s\n", mode, out)
			return err
		}
		call := func(p probe, phase string) error {
			c, cancel := context.WithTimeout(ctx, 12*time.Second)
			defer cancel()
			var err error
			if p.method == "GetTaskQueueUserData" {
				_, err = matching.GetTaskQueueUserData(c, &matchingservice.GetTaskQueueUserDataRequest{NamespaceId: p.id, TaskQueue: p.queue, TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW})
			} else {
				_, err = matching.DescribeTaskQueue(c, &matchingservice.DescribeTaskQueueRequest{NamespaceId: p.id, DescRequest: &workflowservice.DescribeTaskQueueRequest{Namespace: p.name, TaskQueue: &taskqueuepb.TaskQueue{Name: p.queue}, TaskQueueType: enumspb.TASK_QUEUE_TYPE_WORKFLOW}})
			}
			code := status.Code(err)
			missing := false
			if err != nil {
				for _, d := range status.Convert(err).Details() {
					fmt.Printf("detail %T %v\n", d, d)
					if detail, ok := d.(*errordetailspb.NamespaceNotFoundFailure); ok {
						if detail.GetNamespace() != p.id || status.Convert(err).Message() != "Namespace "+p.id+" is not found." {
							return fmt.Errorf("wrong missing namespace: %v", err)
						}
						missing = true
					}
				}
			}
			fmt.Printf("quorum impl=%s phase=%s cache=%s pid=%d id=%s method=%s code=%s namespaceMissing=%t err=%v\n", impl, phase, p.cache, e.Cluster.PIDs()["matching"], p.id, p.method, code, missing, err)
			if phase == "outage" {
				if p.cache == "loaded" {
					return err
				}
				if p.cache == "warm" && code == codes.Unavailable && !missing {
					return nil
				}
				if p.cache == "cold" && code == codes.NotFound && missing {
					return nil
				}
				return fmt.Errorf("unexpected outage status %s %v", code, err)
			}
			return err
		}
		for _, cache := range []string{"loaded", "cold"} {
			suffix := uuid.NewString()
			p := probe{suffix: suffix, name: "evals-rename-" + suffix, cache: cache}
			if err := e.registerNamespace(ctx, p.name); err != nil {
				return err
			}
			p.id, err = verify(p)
			if err != nil {
				return err
			}
			for _, method := range []string{"DescribeTaskQueue", "GetTaskQueueUserData"} {
				p.method, p.queue = method, "queue-"+uuid.NewString()
				probes = append(probes, p)
				if cache == "loaded" {
					if err := call(p, "prime"); err != nil {
						return err
					}
					warm := p
					warm.cache, warm.queue = "warm", "new-"+uuid.NewString()
					probes = append(probes, warm)
				}
			}
		}
		if err := ring("outage"); err != nil {
			return err
		}
		var failure error
		checked := make(map[string]bool)
		for _, p := range probes {
			if !checked[p.id] {
				checked[p.id] = true
				cmd := exec.CommandContext(ctx, "../bin/rename-fixture", "outage", p.name, p.suffix)
				cmd.Env = append(os.Environ(), "PROBE_ID="+p.id)
				cmd.Stderr = os.Stderr
				if err := cmd.Run(); err != nil {
					failure = fmt.Errorf("storage probe: %w", err)
				}
			}
			if err := call(p, "outage"); err != nil {
				failure = err
			}
		}
		if err := ring("restore"); err != nil {
			return err
		}
		for _, p := range probes {
			id, err := verify(p)
			if err != nil || id != p.id {
				return fmt.Errorf("index after recovery %q: %v", id, err)
			}
			if err := eventually(ctx, 25*time.Second, func() error { return call(p, "retry") }); err != nil {
				return err
			}
		}
		for _, service := range []string{"matching", "frontend", "history", "worker"} {
			if peers[service] != e.Cluster.PIDs()[service] {
				return fmt.Errorf("restarted %s", service)
			}
		}
		if err := renameDispatch(ctx, probes[0].name, probes[0].id); err != nil {
			return err
		}
		return failure
	}}
}
