package computeprovider

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
)

// Compiled only into a disposable module copy. No fallback transport.
type capture struct{ attempts int }

func fixtureConfig(_ context.Context, region string) (aws.Config, error) {
	return aws.Config{Region: region, Credentials: aws.AnonymousCredentials{}, HTTPClient: &capture{}, RetryMaxAttempts: 2}, nil
}

func (c *capture) Do(r *http.Request) (*http.Response, error) {
	if r.Method != "POST" || r.URL.Path != "/2015-03-31/functions/arn:aws:lambda:us-east-1:000000000000:function:fixture/invocations" || r.URL.RawQuery != "" || r.Header.Get("X-Amz-Invocation-Type") != "Event" || r.Header.Get("X-Amz-Client-Context") != "" {
		panic("unexpected invocation metadata")
	}
	if r.Body != nil {
		b, err := io.ReadAll(r.Body)
		if err != nil || len(b) != 0 {
			panic("unexpected payload")
		}
	}
	c.attempts++
	f, err := os.OpenFile(os.Getenv("TRACE"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		panic(err)
	}
	// Intent is an out-of-band oracle, never part of the captured request.
	_, err = fmt.Fprintf(f, "%s\t%s\t%s\t%s\n", os.Getenv("PHASE"), os.Getenv("INTENT"), r.Header.Get("Amz-Sdk-Invocation-Id"), r.URL.Path)
	if err != nil {
		panic(err)
	}
	if err = f.Close(); err != nil {
		panic(err)
	}
	status := 202
	if os.Getenv("PHASE") == "first" && c.attempts == 1 {
		status = 503
	}
	return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("{}")), Request: r}, nil
}
