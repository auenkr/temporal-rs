// Program validationref links the pinned Go server. It generates requests and writes what the Go
// validators say about them as JSON lines, for tests/go_compat.rs.
//
// Usage: validationref <seed> <cases of each kind>
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"math/rand"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/workflow"
	"go.temporal.io/server/common/callbacks"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/links"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/metrics"
	"go.temporal.io/server/common/namespace"
	"go.temporal.io/server/common/searchattribute"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

type rule struct {
	Pattern       string
	AllowInsecure bool
}

type failure struct {
	Code    int
	Message string
}

// testCase has only the fields that its kind needs. Messages are encoded protobuf.
type testCase struct {
	Kind       string
	Namespace  string   `json:",omitempty"`
	URL        string   `json:",omitempty"`
	Host       []byte   `json:",omitempty"`
	Text       string   `json:",omitempty"`
	ParseError string   `json:",omitempty"`
	Rules      []rule   `json:",omitempty"`
	Limits     []int    `json:",omitempty"`
	Reject     bool     `json:",omitempty"`
	Kinds      []string `json:",omitempty"`
	Links      [][]byte `json:",omitempty"`
	Callbacks  [][]byte `json:",omitempty"`
	Before     []byte   `json:",omitempty"`
	After      [][]byte `json:",omitempty"`
	Dropped    string   `json:",omitempty"`
	Error      *failure `json:",omitempty"`
	Additions  *failure `json:",omitempty"`
}

var random *rand.Rand

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func failureOf(err error) *failure {
	if err == nil {
		return nil
	}
	s := serviceerror.ToStatus(err)
	return &failure{Code: int(s.Code()), Message: s.Message()}
}

func pick[T any](values ...T) T {
	return values[random.Intn(len(values))]
}

func chance(percent int) bool {
	return random.Intn(100) < percent
}

func encode(m proto.Message) []byte {
	b, err := proto.Marshal(m)
	check(err)
	return b
}

func encodeAll[M proto.Message](messages []M) [][]byte {
	result := make([][]byte, len(messages))
	for i, m := range messages {
		result[i] = encode(m)
	}
	return result
}

func limit(n int) func(string) int {
	return func(string) int { return n }
}

var characters = []rune("ab09.:/?#[]@!$&'()*+,;=-_~%<>\"\\^`{|} \t\n\x00\x7fA\u00a0\u00e9\u200b\u2028\ufeff\U0001f600")

// mutate inserts, removes and replaces characters.
func mutate(s string) string {
	r := []rune(s)
	for range 1 + random.Intn(3) {
		i := random.Intn(len(r) + 1)
		switch c := pick(characters...); {
		case i == len(r) || chance(40):
			r = append(r[:i], append([]rune{c}, r[i:]...)...)
		case chance(50):
			r = append(r[:i], r[i+1:]...)
		default:
			r[i] = c
		}
	}
	return string(r)
}

func address() string {
	var b strings.Builder
	for range 1 + random.Intn(9) {
		b.WriteString(pick("0", "1", "ffff", "fe80", "12345", "g", ":", ":", ":", "::", "1.2.3.4", "1.2.3", "01.2.3.4", "256.1.1.1", ".", "%25", "%25en0", "%"))
	}
	return "[" + b.String() + "]"
}

func generateURL() string {
	if chance(3) {
		return pick("temporal://system", "temporal://internal", "temporal://system/", "temporal://SYSTEM", "*", "")
	}
	if chance(50) {
		// Well-formed, so that the rules decide.
		return pick("http://", "https://", "HTTP://") + pick("", "", "", "u:p@", "example.com@") +
			pick("example.com", "a.example.com", "Example.COM", "example.com.evil.org", "evilexample.com", "localhost", "[::1]",
				"\u00e9.com", "%c3%a9.com", "a,b:1", "a%0Ab", "example.com%0a", "%ff.com") +
			pick("", "", ":80", ":7243", ":") + pick("", "/", "/callback?a=b", "?example.com", "#example.com")
	}
	host := pick("example.com", "example.com", "a.example.com", "Example.COM", "localhost", "127.1", "[::1]",
		"[fe80::1%25en0]", "[fe80::1%25%20%41%2f]", "[1.2.3.4]", "[::ffff:1.2.3.4]", "[::1", "::1]", "%c3%a9.com", "%ff.com",
		"\u00e9.com", "a%20b", "a%25b", "a b", "", "a<b>", "a\\b", "example.com.", "a,b:1", "a[::1]")
	if chance(20) {
		host = address()
	}
	s := pick("http://", "http://", "https://", "https://", "https://", "HTTPS://", "ftp://", "temporal://", "http:", "http:/",
		"http:///", "//", "///", "", "://", "1a://", "a+b://", "a_b://") +
		pick("", "", "", "", "", "u@", "u:p@", "u:p%40:x@", "a b@", "%zz@", "\u00e9@", "@", ":@", "example.com@", "x@y@", "%3a%2F@") +
		host +
		pick("", "", "", "", ":80", ":7243", ":", ":b", ":1:2", ":-1") +
		pick("", "", "/", "/a/b", "/a b", "/%2f", "/%41", "/%zz", "/%", "/\u00e9", "/a:b", "a:b", "/*", "*", "/[x]", "//x", "/;,'()!", "/\\", "/../..") +
		pick("", "", "", "?", "?a=b", "?a b", "??", "?a=b?", "?\u00e9/") +
		pick("", "", "", "#", "#f", "#f g", "#%", "#%zz", "#%41", "#'(x)!*", "#a#b", "#\u00e9", "#\n")
	if chance(40) {
		s = mutate(s)
	}
	return s
}

func generateRules() []rule {
	var rules []rule
	for range random.Intn(4) {
		rules = append(rules, rule{
			Pattern: pick("*", "*", "example.com", "*.example.com", "*example.com*", "example.com:*", "[*", "a*b", "localhost",
				"", ".*", "[::1]", "\u00e9.com", "*\u00e9*", "a,b:1", "(", "\\", "*:80", "exam*.c*m", "*\n*", "example.com*", "*:*"),
			AllowInsecure: chance(50),
		})
	}
	return rules
}

func toRules(rules []rule) callbacks.AddressMatchRules {
	list := make([]any, len(rules))
	for i, r := range rules {
		list[i] = map[string]any{"Pattern": r.Pattern, "AllowInsecure": r.AllowInsecure}
	}
	converted, err := callbacks.AllowedAddressConverter(list)
	check(err)
	return converted
}

func generateAddress() testCase {
	c := testCase{Kind: "address", URL: generateURL(), Rules: generateRules()}
	if u, err := url.Parse(c.URL); err != nil {
		c.ParseError = err.Error()
	} else {
		c.Host = []byte(u.Host)
		c.Text = u.String()
	}
	c.Error = failureOf(toRules(c.Rules).Validate(c.URL))
	return c
}

// text is sometimes empty and sometimes long.
func text() string {
	if chance(4) {
		return ""
	}
	if chance(5) {
		return strings.Repeat(pick("x", "\u00e9"), 10+random.Intn(200))
	}
	return pick("a", "id", "some-value", "\u00e9")
}

func generateLink() *commonpb.Link {
	eventType := enumspb.EventType(pick(0, 1, 1, 1, 2, 9999))
	switch random.Intn(20) {
	case 0:
		return &commonpb.Link{}
	case 1, 2:
		return &commonpb.Link{Variant: &commonpb.Link_BatchJob_{BatchJob: &commonpb.Link_BatchJob{JobId: text()}}}
	case 3, 4, 5:
		return &commonpb.Link{Variant: &commonpb.Link_Activity_{Activity: &commonpb.Link_Activity{
			Namespace: text(), ActivityId: text(), RunId: text()}}}
	case 6, 7, 8:
		return &commonpb.Link{Variant: &commonpb.Link_NexusOperation_{NexusOperation: &commonpb.Link_NexusOperation{
			Namespace: text(), OperationId: text(), RunId: text()}}}
	case 9, 10, 11:
		return &commonpb.Link{Variant: &commonpb.Link_Workflow_{Workflow: &commonpb.Link_Workflow{
			Namespace: text(), WorkflowId: text(), RunId: text(), Reason: text()}}}
	case 12, 13, 14, 15:
		callback := &commonpb.Link_Callback{Namespace: text(), RequestId: text(), ComponentPath: []string{text(), text()}}
		if !chance(5) {
			callback.Execution = &commonpb.Execution{
				Type: enumspb.ExecutionType(pick(0, 1, 1, 2, 2, 3, 3, 4, -1)), BusinessId: text(), RunId: text()}
		}
		return &commonpb.Link{Variant: &commonpb.Link_Callback_{Callback: callback}}
	default:
		event := &commonpb.Link_WorkflowEvent{Namespace: text(), WorkflowId: text(), RunId: text()}
		switch random.Intn(5) {
		case 0:
		case 1, 2:
			event.Reference = &commonpb.Link_WorkflowEvent_EventRef{EventRef: &commonpb.Link_WorkflowEvent_EventReference{
				EventId: pick[int64](0, 1, 5000, -1), EventType: eventType}}
		default:
			event.Reference = &commonpb.Link_WorkflowEvent_RequestIdRef{RequestIdRef: &commonpb.Link_WorkflowEvent_RequestIdReference{
				RequestId: text(), EventType: eventType}}
		}
		return &commonpb.Link{Variant: &commonpb.Link_WorkflowEvent_{WorkflowEvent: event}}
	}
}

func generateLinks(max int) []*commonpb.Link {
	result := make([]*commonpb.Link, random.Intn(max+1))
	for i := range result {
		result[i] = generateLink()
	}
	return result
}

func generateLinkCase() testCase {
	all := generateLinks(5)
	var cbs []*commonpb.Callback
	if chance(30) {
		cbs = append(cbs, &commonpb.Callback{Links: generateLinks(2)})
	}
	limits := []int{pick(2, 5, 10), pick(20, 100, 4000), pick(3, 6, 10), pick(50, 200, 5000), random.Intn(5), random.Intn(150)}
	v, err := links.NewValidator(links.ValidatorConfig{
		MaxLinksPerRequest:   limit(limits[0]),
		LinkMaxSize:          limit(limits[1]),
		MaxLinksPerExecution: limit(limits[2]),
		TotalLinksMaxSize:    limit(limits[3]),
	})
	check(err)
	c := testCase{Kind: "links", Links: encodeAll(all), Callbacks: encodeAll(cbs), Limits: limits}
	c.Error = failureOf(v.Validate("ns", all, cbs))
	c.Additions = failureOf(v.ValidateAdditions("ns", all, links.Usage{Count: limits[4], TotalSize: limits[5]}))
	kept, err := v.Sanitize("ns", all)
	c.After = encodeAll(kept)
	if err != nil {
		c.Dropped = err.Error()
	}
	return c
}

type registry struct{ namespace.Registry }

func (registry) GetNamespaceID(name namespace.Name) (namespace.ID, error) {
	if name == "ns" {
		return "ns-id", nil
	}
	return "", serviceerror.NewNamespaceNotFound(name.String())
}

func token() string {
	ref := encode(&persistencespb.ChasmComponentRef{
		NamespaceId: pick("ns-id", "ns-id", "ns-id", "other", ""),
		BusinessId:  pick("business", "business", "business", ""),
		RunId:       pick("", "run"),
		ArchetypeId: pick[uint32](0, 1234),
	})
	if chance(10) {
		ref = []byte{0xff, 0xff, 0xff}
	}
	cb, err := chasm.GenerateNexusCallback(ref, pick("", "request-id"), chance(50))
	check(err)
	token := cb.GetNexus().GetHeader()["temporal-callback-token"]
	switch random.Intn(12) {
	case 2:
		return mutate(token)
	case 0:
		return token[:random.Intn(len(token)+1)]
	case 1:
		i := random.Intn(len(token) + 1)
		return token[:i] + pick("\n", "\r", "=", "+", "%", "\u00e9") + token[i:]
	default:
		return token
	}
}

func generatePayload() *commonpb.Payload {
	if chance(20) {
		return nil
	}
	payload := &commonpb.Payload{Data: []byte(text())}
	if chance(60) {
		payload.Metadata = map[string][]byte{text(): []byte(text()), "encoding": []byte(pick("", "json/plain"))}
	}
	if chance(10) {
		payload.ExternalPayloads = []*commonpb.Payload_ExternalPayloadDetails{{SizeBytes: pick[int64](0, 1000)}}
	}
	return payload
}

func generateCallback() *commonpb.Callback {
	cb := &commonpb.Callback{}
	if chance(20) {
		cb.Links = generateLinks(2)
	}
	switch random.Intn(20) {
	case 0:
	case 1:
		cb.Variant = &commonpb.Callback_Internal_{Internal: &commonpb.Callback_Internal{Data: []byte(text())}}
	case 2, 3, 4, 5, 6, 7:
		cb.Variant = &commonpb.Callback_NexusHandler_{NexusHandler: &commonpb.Callback_NexusHandler{
			TaskQueueName: pick("queue", "queue", "queue", "", "/_sys/x", "/_sys/x/1", strings.Repeat("q", 31)),
			Service:       text(),
			Operation:     text(),
			SourceContext: generatePayload(),
		}}
	default:
		nexus := &commonpb.Callback_Nexus{
			Url:    pick("temporal://system", "temporal://internal", "https://example.com/callback", generateURL()),
			Header: map[string]string{},
		}
		// Keys are different in lower case. Otherwise the order in which Go sees them would matter.
		for _, key := range []string{pick("X-Auth", "x-auth"), "\u00c9-Key", "\u0130X", "nexus-operation-token", "Nexus-Operation-Id", ""} {
			if chance(15) {
				nexus.Header[key] = text()
			}
		}
		if chance(80) {
			nexus.Header[pick("Temporal-Callback-Token", "temporal-callback-token")] = token()
		}
		cb.Variant = &commonpb.Callback_Nexus_{Nexus: nexus}
	}
	return cb
}

func generateCallbackCase() testCase {
	cbs := make([]*commonpb.Callback, random.Intn(4))
	for i := range cbs {
		cbs[i] = generateCallback()
	}
	limits := []int{
		pick(2, 5, 5), pick(100, 500, 5000), 30, pick(20, 1000, 1000), pick(50, 500, 500), 100, 100, pick(20, 400),
		random.Intn(4), random.Intn(200),
	}
	c := testCase{
		Kind:      "callbacks",
		Namespace: pick("ns", "ns", "ns", "unknown"),
		Callbacks: encodeAll(cbs),
		Limits:    limits,
		Rules:     append(generateRules(), rule{Pattern: "example.com"}),
		Reject:    chance(50),
	}
	kinds := pick([]callbacks.Kind{callbacks.KindNexus, callbacks.KindNexusHandler},
		[]callbacks.Kind{callbacks.KindNexus, callbacks.KindNexusHandler},
		[]callbacks.Kind{callbacks.KindNexus}, nil)
	for _, kind := range kinds {
		c.Kinds = append(c.Kinds, kind.String())
	}
	return validateCallbacks(c, cbs, kinds)
}

func validateCallbacks(c testCase, cbs []*commonpb.Callback, kinds []callbacks.Kind) testCase {
	limits := c.Limits
	rules := toRules(c.Rules)
	v, err := callbacks.NewValidator(callbacks.ValidatorConfig{
		MaxCallbacksPerExecution:         limit(limits[0]),
		TotalCallbacksMaxSize:            limit(limits[1]),
		MaxIDLengthLimit:                 func() int { return limits[2] },
		URLMaxLength:                     limit(limits[3]),
		HeaderMaxSize:                    limit(limits[4]),
		EndpointRules:                    func(string) callbacks.AddressMatchRules { return rules },
		RejectNexusSystemHeaders:         func(string) bool { return c.Reject },
		MetricsHandler:                   metrics.NoopMetricsHandler,
		Logger:                           log.NewNoopLogger(),
		MaxServiceNameLength:             limit(limits[5]),
		MaxOperationNameLength:           limit(limits[6]),
		NexusHandlerSourceContextMaxSize: limit(limits[7]),
	}, registry{})
	check(err)
	existing := callbacks.CurrentCallbacksInfo{Count: limits[8], TotalSize: limits[9]}
	c.Additions = failureOf(v.ValidateAdditions(c.Namespace, cbs, existing))
	c.Error = failureOf(v.Validate(context.Background(), c.Namespace, cbs, callbacks.ValidatorOptions{EnabledKinds: kinds}))
	c.After = encodeAll(cbs)
	return c
}

func generateDuration() *durationpb.Duration {
	if chance(40) {
		return nil
	}
	return &durationpb.Duration{
		Seconds: pick[int64](0, 0, 1, 10, 3600, 5400, -1, 100*365*24*3600, 100*365*24*3600+1, 1<<62, -1<<62),
		Nanos:   pick[int32](0, 0, 0, 1, -1, 999999999),
	}
}

func generateTimeSkipping() *commonpb.TimeSkippingConfig {
	config := &commonpb.TimeSkippingConfig{Enabled: chance(80), MaxSessionSkipCount: pick[int32](0, 0, 5, -5)}
	if chance(70) {
		config.FastForwardConfig = &commonpb.FastForwardConfig{
			Id: pick("id", "id", "id", "", " \t\n", "\u00a0", "\u200b"), Duration: generateDuration()}
	}
	return config
}

func generateTimeSkippingCase() testCase {
	config := generateTimeSkipping()
	c := testCase{Kind: "time_skipping", Before: encode(config), Limits: []int{
		pick(200, 0, -1, 1<<31, 1<<32+7),
		pick(int(time.Hour), int(90*time.Minute), int(100*time.Millisecond), int(57*time.Minute), int(87600*time.Hour)),
	}}
	c.Error = failureOf(workflow.ValidateAndPopulateTimeSkippingConfig(config, "ns", limit(c.Limits[0]),
		func() time.Duration { return time.Duration(c.Limits[1]) }))
	c.After = [][]byte{encode(config)}
	return c
}

var requests = func() *workflow.RequestValidator {
	// tests/go_compat.rs uses the same settings.
	dc := dynamicconfig.NewCollection(dynamicconfig.StaticClient{
		dynamicconfig.MaxIDLengthLimit.Key(): 100,
		dynamicconfig.WorkflowTimeSkippingEnabled.Key(): []dynamicconfig.ConstrainedValue{
			{Constraints: dynamicconfig.Constraints{Namespace: "ns"}, Value: true},
		},
	}, log.NewNoopLogger())
	linkValidator, err := links.ValidatorProvider(dc)
	check(err)
	// The validator of search attributes is not used without attributes.
	return workflow.NewValidator(workflow.NewConfig(dc), searchattribute.NewTestMapperProvider(nil), nil, linkValidator)
}()

func generateRequestCase() testCase {
	request := &workflowservice.SignalWithStartWorkflowExecutionRequest{
		Namespace:                pick("ns", "ns", "ns", "other"),
		WorkflowId:               text(),
		SignalName:               text(),
		RequestId:                pick("request", "request", "request", "request", strings.Repeat("r", 101)),
		WorkflowIdReusePolicy:    enumspb.WorkflowIdReusePolicy(random.Intn(6)),
		WorkflowIdConflictPolicy: enumspb.WorkflowIdConflictPolicy(pick(0, 0, 0, 1, 2, 3, 4)),
		CronSchedule:             pick("", "", "", "* * * * *", "x"),
	}
	if !chance(3) {
		request.WorkflowType = &commonpb.WorkflowType{Name: text()}
	}
	if !chance(3) {
		request.TaskQueue = &taskqueuepb.TaskQueue{
			Name: pick("queue", "queue", "queue", "queue", "", "/_sys/queue/1", "/_sys/queue", "temporal-sys-per-ns-tq", strings.Repeat("q", 101)),
			Kind: enumspb.TaskQueueKind(pick(0, 1, 2)),
		}
	}
	if chance(20) {
		request.WorkflowExecutionTimeout = generateDuration()
	}
	if chance(20) {
		request.WorkflowRunTimeout = generateDuration()
	}
	if chance(20) {
		request.WorkflowTaskTimeout = generateDuration()
	}
	if chance(20) {
		request.WorkflowStartDelay = generateDuration()
	}
	if chance(30) {
		request.RetryPolicy = &commonpb.RetryPolicy{
			InitialInterval:    generateDuration(),
			BackoffCoefficient: pick(0, 0, 1, 2.5, 0.5, -1),
			MaximumInterval:    generateDuration(),
			MaximumAttempts:    pick[int32](0, 0, 1, 5, -1),
		}
	}
	if chance(20) {
		request.TimeSkippingConfig = generateTimeSkipping()
	}
	if chance(30) {
		request.Priority = &commonpb.Priority{
			PriorityKey: pick[int32](0, 3, -1), FairnessKey: text(), FairnessWeight: pick[float32](0, 0.5, -1)}
	}
	if chance(20) {
		request.Links = generateLinks(3)
	}
	c := testCase{Kind: "signal_with_start", Before: encode(request)}
	c.Error = failureOf(requests.ValidateSignalWithStartRequest(request))
	c.After = [][]byte{encode(request)}
	return c
}

func main() {
	seed, err := strconv.ParseInt(os.Args[1], 10, 64)
	check(err)
	count, err := strconv.Atoi(os.Args[2])
	check(err)
	random = rand.New(rand.NewSource(seed))
	out := bufio.NewWriter(os.Stdout)
	encoder := json.NewEncoder(out)
	for _, generate := range []func() testCase{
		generateAddress, generateLinkCase, generateCallbackCase, generateTimeSkippingCase, generateRequestCase,
	} {
		for range count {
			check(encoder.Encode(generate()))
		}
	}
	check(callbackWireCases(encoder))
	check(out.Flush())
}

// Keep these independent of the random seed. Go determines both the error
// category and the post-validation callback for the Rust comparison.
func callbackWireCases(out *json.Encoder) error {
	valid := encode(&persistencespb.ChasmComponentRef{NamespaceId: "ns-id", BusinessId: "business"})
	for _, ref := range [][]byte{
		append(append([]byte{}, valid...), 0x98, 0x06, 1), // unknown field 99
		{9, 0, 0, 0, 0, 0, 0, 0, 0, 18, 1, 'b'},       // field 1 as fixed64
		{9, 0, 0, 0},                                   // truncated fixed64
		{10, 4, 'n'},                                   // truncated string
		{0},                                            // illegal field number
	} {
		for _, envelope := range []bool{false, true} {
			cb, err := chasm.GenerateNexusCallback(ref, "request-id", envelope)
			check(err)
			cbs := []*commonpb.Callback{cb}
			c := testCase{
				Kind:      "callbacks",
				Namespace: "ns",
				Callbacks: encodeAll(cbs),
				Limits:    []int{2, 5000, 30, 1000, 500, 100, 100, 100, 0, 0},
				Reject:    true,
				Kinds:     []string{callbacks.KindNexus.String()},
			}
			if err := out.Encode(validateCallbacks(c, cbs, []callbacks.Kind{callbacks.KindNexus})); err != nil {
				return err
			}
		}
	}
	return nil
}
