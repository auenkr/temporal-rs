package computeprovider

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
)

const function = "arn:aws:lambda:us-east-1:000000000000:function:fixture"

type fakeCloud struct {
	t                         *testing.T
	scenario                  string
	requests, desired, events int
}

var cloud *fakeCloud

// Replaces only SDK configuration in a disposable copy of pinned Go.
// No default credentials, metadata lookup or network transport.
func fixtureConfig(_ context.Context, region string) (aws.Config, error) {
	return aws.Config{Region: region, Credentials: aws.AnonymousCredentials{}, HTTPClient: cloud, RetryMaxAttempts: 2}, nil
}

func (f *fakeCloud) Do(r *http.Request) (*http.Response, error) {
	f.requests++
	body := ""
	if r.Body != nil {
		data, err := io.ReadAll(r.Body)
		if err != nil {
			f.t.Fatal(err)
		}
		body = string(data)
	}
	status, reply := 200, "{}"
	header := http.Header{}
	header.Set("Content-Type", "application/json")
	op := r.Header.Get("X-Amz-Target")
	switch {
	case strings.HasSuffix(op, ".DescribeServices"), strings.HasSuffix(op, ".UpdateService"):
		var args map[string]any
		if json.Unmarshal([]byte(body), &args) != nil || args["cluster"] != "fixture" || r.Method != "POST" {
			f.t.Fatal(body)
		}
		if strings.HasSuffix(op, ".DescribeServices") {
			if fmt.Sprint(args["services"]) != "[example]" {
				f.t.Fatal(body)
			}
			reply = `{"services":[{"status":"ACTIVE"}]}`
			if f.scenario == "inactive" {
				reply = `{"services":[{"status":"DRAINING"}]}`
			}
		} else {
			if args["service"] != "example" || args["desiredCount"] != float64(7) || len(args) != 3 {
				f.t.Fatal(body)
			}
			if f.scenario != "throttle" {
				f.desired = int(args["desiredCount"].(float64))
			}
		}
	case r.Method == "GET" && r.URL.Path == "/2015-03-31/functions/"+function:
		if f.scenario == "missing" {
			status = 404
			header.Set("X-Amzn-Errortype", "ResourceNotFoundException")
		}
	case r.Method == "POST" && r.URL.Path == "/2015-03-31/functions/"+function+"/invocations":
		if r.Header.Get("X-Amz-Invocation-Type") != "Event" || body != "" {
			f.t.Fatal("unexpected invocation")
		}
		status = 202
		if f.scenario != "denied" {
			f.events++
		}
	default:
		f.t.Fatalf("unexpected %s %s %s", r.Method, r.URL.Path, op)
	}
	switch f.scenario {
	case "lost":
		if f.requests == 1 {
			status, reply = 503, `{"message":"lost acknowledgement"}`
		}
	case "throttle":
		status, reply = 400, `{"__type":"ThrottlingException","message":"slow"}`
	case "denied":
		status = 403
		header.Set("X-Amzn-Errortype", "AccessDeniedException")
	}
	return &http.Response{StatusCode: status, Header: header, Body: io.NopCloser(strings.NewReader(reply)), Request: r}, nil
}

func TestFakeLifecycle(t *testing.T) {
	ctx := context.Background()
	rc := RequestContext{}
	ecs := &awsECSComputeProvider{}
	lambda := &awsLambdaComputeProvider{}
	ec := ComputeProviderConfig{"cluster": "fixture", "service": "example", "region": "us-east-1"}
	lc := ComputeProviderConfig{"arn": function}
	for _, name := range []string{"active", "inactive", "exists", "missing", "resize", "invoke", "unsupported-ecs", "unsupported-lambda"} {
		scenarios := []string{name}
		if name == "resize" {
			scenarios = []string{"repeat", "lost", "throttle"}
		}
		if name == "invoke" {
			scenarios = []string{"repeat", "lost", "denied"}
		}
		for _, scenario := range scenarios {
			cloud = &fakeCloud{t: t, scenario: scenario}
			call := func() error {
				switch name {
				case "active", "inactive":
					return ecs.ValidateConfig(ctx, rc, ec)
				case "exists", "missing":
					return lambda.ValidateConfig(ctx, rc, lc)
				case "resize":
					return ecs.UpdateWorkerSetSize(ctx, rc, ec, 7)
				case "invoke":
					return lambda.InvokeWorker(ctx, rc, lc)
				case "unsupported-ecs":
					return ecs.InvokeWorker(ctx, rc, ec)
				default:
					return lambda.UpdateWorkerSetSize(ctx, rc, lc, 7)
				}
			}
			err := call()
			if scenario == "repeat" && err == nil {
				err = call()
			}
			result := "ok"
			var pe *ProviderError
			switch {
			case errors.Is(err, errors.ErrUnsupported):
				result = "unsupported"
			case errors.As(err, &pe) && pe.Class == FailureThrottled:
				result = "throttled"
			case errors.As(err, &pe) && pe.Class == FailureAccessDenied:
				result = "denied"
			case err != nil && scenario == "inactive" && strings.Contains(err.Error(), "is not ACTIVE"):
				result = "inactive"
			case err != nil && scenario == "missing" && strings.Contains(err.Error(), "ResourceNotFoundException"):
				result = "missing"
			case err != nil:
				t.Fatalf("%s %s: %v", name, scenario, err)
			}
			fmt.Printf("case=%s/%s result=%s requests=%d desired=%d events=%d\n", name, scenario, result, cloud.requests, cloud.desired, cloud.events)
		}
	}
}
