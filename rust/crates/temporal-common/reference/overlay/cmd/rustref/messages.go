package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	errordetailspb "go.temporal.io/api/errordetails/v1"
	failurepb "go.temporal.io/api/failure/v1"
	"go.temporal.io/api/serviceerror"
	clockspb "go.temporal.io/server/api/clock/v1"
	errordetailsspb "go.temporal.io/server/api/errordetails/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/common"
	"go.temporal.io/server/common/definition"
	"go.temporal.io/server/common/failure"
	"go.temporal.io/server/common/headers"
	"go.temporal.io/server/common/payload"
	"go.temporal.io/server/common/payloads"
	serviceerrors "go.temporal.io/server/common/serviceerror"
	"go.temporal.io/server/common/tasktoken"
	"golang.org/x/time/rate"
	spb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func init() { commands["messages"] = generateMessages }

// generateMessages covers what services tell each other besides requests: errors, headers and
// payloads. Bytes are written in base64.
func generateMessages(args []string) {
	c := newCases(args)
	for range 20000 {
		c.status()
	}
	for range 5000 {
		c.errorText()
		c.clientVersion()
		c.experiment()
		c.propagate()
		c.principal()
		c.payload()
		c.payloadMerge()
		c.jsonValue()
		c.truncate()
		c.taskToken()
		c.tokenBucket()
	}
	c.authorization()
}

func (c *cases) bytes(n int) []byte {
	out := make([]byte, c.IntN(n+1))
	for i := range out {
		out[i] = byte(c.Uint32())
	}
	return out
}

// fill sets random fields. Maps are left out, because their order in the encoding is random.
func (c *cases) fill(m protoreflect.Message, depth int) {
	fields := m.Descriptor().Fields()
	for i := range fields.Len() {
		field := fields.Get(i)
		if field.IsMap() || c.chance(4) || field.Message() != nil && depth == 0 {
			continue
		}
		if field.ContainingOneof() != nil && !c.chance(3) {
			continue
		}
		if field.IsList() {
			list := m.Mutable(field).List()
			for range c.IntN(4) {
				if field.Message() != nil {
					element := list.NewElement()
					c.fill(element.Message(), depth-1)
					list.Append(element)
				} else {
					list.Append(c.scalar(field))
				}
			}
		} else if field.Message() != nil {
			c.fill(m.Mutable(field).Message(), depth-1)
		} else {
			m.Set(field, c.scalar(field))
		}
	}
}

func (c *cases) scalar(field protoreflect.FieldDescriptor) protoreflect.Value {
	switch field.Kind() {
	case protoreflect.BoolKind:
		return protoreflect.ValueOfBool(c.chance(2))
	case protoreflect.StringKind:
		return protoreflect.ValueOfString(c.id())
	case protoreflect.BytesKind:
		return protoreflect.ValueOfBytes(c.bytes(20))
	case protoreflect.EnumKind:
		return protoreflect.ValueOfEnum(protoreflect.EnumNumber(c.IntN(8)))
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		return protoreflect.ValueOfInt32(int32(c.Uint32()))
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		return protoreflect.ValueOfUint32(c.Uint32())
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		return protoreflect.ValueOfInt64(c.integer())
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		return protoreflect.ValueOfUint64(c.Uint64())
	default:
		panic(field.FullName())
	}
}

type detail struct {
	code    codes.Code
	message proto.Message
}

var details = []detail{
	{codes.AlreadyExists, &errordetailspb.CancellationAlreadyRequestedFailure{}},
	{codes.AlreadyExists, &errordetailspb.NamespaceAlreadyExistsFailure{}},
	{codes.AlreadyExists, &errordetailspb.WorkflowExecutionAlreadyStartedFailure{}},
	{codes.AlreadyExists, &errordetailspb.ActivityExecutionAlreadyStartedFailure{}},
	{codes.AlreadyExists, &errordetailspb.NexusOperationExecutionAlreadyStartedFailure{}},
	{codes.AlreadyExists, &errordetailsspb.TaskAlreadyStartedFailure{}},
	{codes.FailedPrecondition, &errordetailspb.WorkflowNotReadyFailure{}},
	{codes.FailedPrecondition, &errordetailspb.ClientVersionNotSupportedFailure{}},
	{codes.FailedPrecondition, &errordetailspb.ServerVersionNotSupportedFailure{}},
	{codes.FailedPrecondition, &errordetailspb.NamespaceInvalidStateFailure{}},
	{codes.FailedPrecondition, &errordetailspb.NamespaceNotActiveFailure{}},
	{codes.FailedPrecondition, &errordetailsspb.ObsoleteDispatchBuildIdFailure{}},
	{codes.FailedPrecondition, &errordetailsspb.ObsoleteMatchingTaskFailure{}},
	{codes.FailedPrecondition, &errordetailsspb.ActivityStartDuringTransitionFailure{}},
	{codes.FailedPrecondition, &errordetailsspb.FlowControlBlockedFailure{}},
	{codes.Aborted, &errordetailspb.WorkflowTaskCompletionBufferLostFailure{}},
	{codes.Aborted, &failurepb.MultiOperationExecutionAborted{}},
	{codes.Aborted, &errordetailsspb.ShardOwnershipLostFailure{}},
	{codes.Aborted, &errordetailsspb.RetryReplicationFailure{}},
	{codes.Aborted, &errordetailsspb.SyncStateFailure{}},
	{codes.Aborted, &errordetailsspb.StalePartitionCountsFailure{}},
	{codes.Unavailable, &errordetailsspb.StickyWorkerUnavailableFailure{}},
	{codes.Unavailable, &errordetailspb.NamespaceUnavailableFailure{}},
	{codes.NotFound, &errordetailspb.NotFoundFailure{}},
	{codes.NotFound, &errordetailspb.NamespaceNotFoundFailure{}},
	{codes.OutOfRange, &errordetailspb.NewerBuildExistsFailure{}},
	{codes.PermissionDenied, &errordetailspb.PermissionDeniedFailure{}},
	{codes.InvalidArgument, &errordetailspb.QueryFailedFailure{}},
	{codes.InvalidArgument, &errordetailsspb.CurrentBranchChangedFailure{}},
	{codes.ResourceExhausted, &errordetailspb.ResourceExhaustedFailure{}},
	{codes.Internal, &errordetailspb.SystemWorkflowFailure{}},
	// Not a detail.
	{codes.Internal, &commonpb.WorkflowExecution{}},
}

func (c *cases) randomStatus(depth int) *spb.Status {
	st := &spb.Status{Message: pick(c, "", c.text(), common.ErrNamespaceHandover.Error())}
	d := pick(c, details...)
	st.Code = int32(d.code)
	if c.chance(4) {
		st.Code = int32(c.IntN(17))
	}
	if c.chance(8) {
		return st
	}
	var message proto.Message
	if depth > 0 && c.chance(8) {
		multi := &errordetailspb.MultiOperationExecutionFailure{}
		for range c.IntN(4) {
			op := c.randomStatus(depth - 1)
			if c.chance(3) {
				op = &spb.Status{}
			}
			multi.Statuses = append(multi.Statuses, &errordetailspb.MultiOperationExecutionFailure_OperationStatus{
				Code: op.Code, Message: op.Message, Details: op.Details,
			})
		}
		message = multi
	} else {
		message = d.message.ProtoReflect().New().Interface()
		c.fill(message.ProtoReflect(), 2)
	}
	packed, err := anypb.New(message)
	check(err)
	if c.chance(20) {
		packed.TypeUrl = pick(c, "", "/", "type.googleapis.com/temporal.api.errordetails.v1.None",
			string(message.ProtoReflect().Descriptor().FullName()), "x/y/"+string(message.ProtoReflect().Descriptor().FullName()))
	}
	if len(packed.Value) > 0 && c.chance(20) {
		packed.Value = packed.Value[:c.IntN(len(packed.Value))]
	}
	st.Details = []*anypb.Any{packed}
	if c.chance(20) {
		st.Details = append(st.Details, packed)
	}
	return st
}

func marshal(m proto.Message) []byte {
	out, err := proto.Marshal(m)
	check(err)
	return out
}

func typeName(err error) string {
	name := fmt.Sprintf("%T", err)
	return name[strings.LastIndex(name, ".")+1:]
}

// sent returns an error with the same exported fields that was not received.
func sent(err error) error {
	var multi *serviceerror.MultiOperationExecution
	if _, ok := err.(serviceerror.ServiceError); !ok || errors.As(err, &multi) {
		return nil
	}
	from := reflect.ValueOf(err).Elem()
	to := reflect.New(from.Type())
	for i := range from.NumField() {
		if from.Type().Field(i).IsExported() {
			to.Elem().Field(i).Set(from.Field(i))
		}
	}
	return to.Interface().(error)
}

func (c *cases) status() {
	in := c.randomStatus(1)
	var out object
	func() {
		// Go fails if a system workflow error has no execution.
		defer func() {
			if recover() != nil {
				out = nil
			}
		}()
		err := serviceerrors.FromStatus(status.FromProto(in))
		if err == nil {
			out = object{}
			return
		}
		out = object{
			"type":   typeName(err),
			"text":   err.Error(),
			"status": marshal(serviceerror.ToStatus(err).Proto()),
			"hash":   common.ErrorHash(err),
			"is": []bool{
				common.IsPersistenceTransientError(err),
				common.IsServiceTransientError(err),
				common.IsServiceHandlerRetryableError(err),
				common.IsServiceClientTransientError(err),
				common.IsResourceExhausted(err),
				common.IsNamespaceHandoverError(err),
			},
		}
		if again := sent(err); again != nil {
			out["sent"] = marshal(serviceerror.ToStatus(again).Proto())
		}
	}()
	if out != nil {
		c.emit("status", marshal(in), out)
	}
}

func (c *cases) errorText() {
	a, b, d := c.id(), c.id(), c.id()
	n := c.IntN(12)
	state := func() enumspb.NamespaceState { return enumspb.NamespaceState(c.IntN(4)) }
	states := []enumspb.NamespaceState{state(), state(), state()}
	var err error
	switch n {
	case 0:
		err = serviceerror.NewNamespaceNotFound(a)
	case 1:
		err = serviceerror.NewNamespaceUnavailable(a)
	case 2:
		err = serviceerror.NewNamespaceNotActive(a, b, d)
	case 3:
		err = serviceerror.NewNamespaceInvalidState(a, states[0], states[1:])
	case 4:
		err = serviceerror.NewClientVersionNotSupported(a, b, d)
	case 5:
		err = serviceerror.NewServerVersionNotSupported(a, b)
	case 6:
		err = serviceerror.NewNewerBuildExists(a)
	case 7:
		err = serviceerror.NewSystemWorkflow(&commonpb.WorkflowExecution{WorkflowId: a, RunId: b}, errors.New(d))
	case 8:
		err = serviceerrors.NewShardOwnershipLost(a, b)
	case 9:
		err = serviceerrors.NewTaskAlreadyStarted(a)
	case 10:
		err = pick(c, serviceerrors.NewStickyWorkerUnavailable())
	case 11:
		err = serviceerrors.NewCurrentBranchChanged([]byte(a), []byte(b), nil, &persistencespb.VersionedTransition{TransitionCount: 3})
	}
	c.emit("error_text", []any{n, a, b, d, states}, []any{err.Error(), marshal(serviceerror.ToStatus(err).Proto())})
}

func incoming(md metadata.MD) context.Context {
	return metadata.NewIncomingContext(context.Background(), md)
}

// headerText has no control characters, which gRPC does not send.
func (c *cases) headerText() string { return pick(c, "", c.id(), c.id(), " a b ") }

func (c *cases) semver() string {
	part := func() string { return pick(c, "0", "1", "2", "3", "10", fmt.Sprint(c.IntN(40))) }
	version := part() + "." + part() + "." + part()
	switch c.IntN(8) {
	case 0:
		version += pick(c, "-rc.1", "-0", "-01", "+b.7", "-a+b", "-", "+")
	case 1:
		version = pick(c, "", "1", "1.2", "v1.2.3", "01.2.3", "1.2.3.4", "a.b.c", " 1.2.3", "99999999999999999999.0.0")
	}
	return version
}

func (c *cases) clientVersion() {
	name := pick(c, headers.ClientNameServer, headers.ClientNameGoSDK, headers.ClientNameUI, headers.ClientNamePythonSDK,
		headers.ClientNameNexusGoSDK, headers.ClientNameCLI, "", "Temporal-Go", c.headerText())
	version := c.semver()
	supported := ""
	if c.chance(2) {
		compare := func() string { return pick(c, "", "=", ">", ">=", "<", "<=", "!=", "!", "==", "~") + c.semver() }
		supported = pick(c, headers.SupportedServerVersions, compare(), compare()+" "+compare(),
			compare()+" || "+compare(), compare()+"||"+compare(), "1.x", ">=1.x.x", "<1.34.x", "*", " ")
	}
	features := pick(c, "", headers.AllFeatures, "a,b", "a,"+headers.FeatureFollowsNextRunID, " "+headers.FeatureFollowsNextRunID)
	ctx := headers.SetVersionsForTests(context.Background(), version, name, supported, features)
	checker := headers.NewDefaultVersionChecker()
	var out any
	if err := checker.ClientSupported(ctx); err != nil {
		out = marshal(serviceerror.ToStatus(err).Proto())
	}
	c.emit("client_version", []any{name, version, supported, features},
		[]any{out, checker.ClientSupportsFeature(ctx, headers.FeatureFollowsNextRunID)})
}

func (c *cases) experiment() {
	var values []string
	for range c.IntN(4) {
		values = append(values, pick(c, "*", "x", " x ", "a, x", "a,x ,b", "xy", "a,*", "", ",", "X", "\u00a0x",
			strings.Repeat("a", 97)+",x", strings.Repeat("a", 99)+",x"))
	}
	ctx := incoming(metadata.MD{headers.ExperimentHeaderName: values})
	c.emit("experiment", values, headers.IsExperimentRequested(ctx, "x"))
}

var headerNames = []string{
	headers.ClientNameHeaderName, headers.ClientVersionHeaderName, headers.SupportedServerVersionsHeaderName,
	headers.SupportedFeaturesHeaderName, headers.CallerNameHeaderName, headers.CallerTypeHeaderName,
	headers.CallOriginHeaderName, headers.ExperimentHeaderName, headers.PrincipalTypeHeaderName,
	headers.PrincipalNameHeaderName, headers.PrincipalAuthContextHeaderName, "other", "authorization",
}

func (c *cases) metadata(chance int) metadata.MD {
	md := metadata.MD{}
	for _, name := range headerNames {
		for c.chance(chance) && len(md[name]) < 3 {
			value := c.headerText()
			if strings.HasSuffix(name, "-bin") && c.chance(2) {
				value = string(c.bytes(10))
			}
			md.Append(name, value)
		}
	}
	return md
}

// encoded has the values as bytes, because those of binary headers may not be UTF-8.
func encoded(md metadata.MD) map[string][][]byte {
	out := map[string][][]byte{}
	for name, values := range md {
		for _, value := range values {
			out[name] = append(out[name], []byte(value))
		}
	}
	return out
}

func (c *cases) propagate() {
	in, out := c.metadata(2), c.metadata(5)
	ctx := metadata.NewOutgoingContext(incoming(in), out)
	result, _ := metadata.FromOutgoingContext(headers.Propagate(ctx))
	info := headers.GetCallerInfo(ctx)
	c.emit("propagate", []any{encoded(in), encoded(out)},
		[]any{encoded(result), []string{info.CallerName, info.CallerType, info.CallOrigin}})
}

func (c *cases) principal() {
	md := c.metadata(2)
	get := func(ctx context.Context) any {
		principal := headers.GetPrincipal(ctx)
		if principal == nil {
			return nil
		}
		return []any{principal.Type, principal.Name, append([]byte{}, principal.AuthContext...)}
	}
	set := &commonpb.Principal{Type: c.headerText(), Name: c.headerText(), AuthContext: c.bytes(5)}
	in := []any{encoded(md), set.Type, set.Name, set.AuthContext}
	before := get(incoming(md))
	stripped := get(headers.StripIncomingPrincipal(incoming(md)))
	ctx := headers.SetPrincipal(incoming(md), set)
	after, _ := metadata.FromIncomingContext(ctx)
	c.emit("principal", in, []any{before, stripped, get(ctx), encoded(after)})
}

func (c *cases) randomPayload() *commonpb.Payload {
	p := &commonpb.Payload{Data: []byte(pick(c, "", "null", "[]", "{}", "[ ]", `"a"`, c.text()))}
	switch c.IntN(10) {
	case 0:
	case 1:
		p.Metadata = map[string][]byte{"other": []byte("x")}
	default:
		p.Metadata = map[string][]byte{"encoding": []byte(pick(c, "binary/null", "binary/plain", "json/plain",
			"json/protobuf", "binary/protobuf", "", "mine", "JSON/plain"))}
	}
	return p
}

func payloadCase(p *commonpb.Payload) any { return []any{p.Metadata, append([]byte{}, p.Data...)} }

func (c *cases) payload() {
	var in []any
	all := &commonpb.Payloads{}
	for range c.IntN(4) {
		p := c.randomPayload()
		in = append(in, payloadCase(p))
		all.Payloads = append(all.Payloads, p)
	}
	c.emit("payload", in, payloads.ToString(all))
}

func (c *cases) payloadMerge() {
	random := func() map[string]*commonpb.Payload {
		fields := map[string]*commonpb.Payload{}
		for _, name := range []string{"a", "b", "c", "d"} {
			if c.chance(2) {
				fields[name] = c.randomPayload()
			}
		}
		return fields
	}
	encode := func(fields map[string]*commonpb.Payload) object {
		out := object{}
		for name, p := range fields {
			out[name] = payloadCase(p)
		}
		return out
	}
	dst, src := random(), random()
	memo := payload.FilterNilMemo(&commonpb.Memo{Fields: dst})
	attributes := payload.FilterNilSearchAttributes(&commonpb.SearchAttributes{IndexedFields: dst})
	c.emit("payload_merge", []any{encode(dst), encode(src)}, []any{
		encode(payload.MergeMapOfPayload(dst, src)), memo != nil, encode(memo.GetFields()),
		attributes != nil, encode(attributes.GetIndexedFields()),
	})
}

// jsonValue covers how numbers and strings are written, which decides what search attributes and
// memos contain. Numbers are given as their bits.
func (c *cases) jsonValue() {
	f := pick(c, math.Float64frombits(c.Uint64()), float64(c.integer()), c.NormFloat64(), float64(c.IntN(100))/10,
		math.Pow10(c.IntN(40)-20), 0, math.Copysign(0, -1),
		// Often exactly between two numbers with fewer digits.
		float64(1<<52+c.Int64N(1<<52))/4)
	if math.IsNaN(f) || math.IsInf(f, 0) {
		f = 1
	}
	s := pick(c, c.text(), c.text(), "<a href=\"x\">&'\\/", "\u2028\u2029\x00\x01\b\f\n\r\t\x1f\x7f\u0080\ufeff")
	i := c.integer()
	encoded, err := payload.Encode([]any{f, s, i, object{s: f}})
	check(err)
	c.emit("json_value", []any{math.Float64bits(f), s, i}, string(encoded.Data))
}

func (c *cases) randomFailure(depth int) *failurepb.Failure {
	f := &failurepb.Failure{Message: c.text(), Source: pick(c, "", "Server", c.text()), StackTrace: pick(c, "", c.text())}
	switch c.IntN(4) {
	case 0:
		f.FailureInfo = &failurepb.Failure_ApplicationFailureInfo{ApplicationFailureInfo: &failurepb.ApplicationFailureInfo{
			Type: pick(c, "", c.text()), NonRetryable: c.chance(2), Details: payloads.EncodeString("x")}}
	case 1:
		f.FailureInfo = &failurepb.Failure_ServerFailureInfo{ServerFailureInfo: &failurepb.ServerFailureInfo{NonRetryable: c.chance(2)}}
	case 2:
		f.FailureInfo = &failurepb.Failure_TimeoutFailureInfo{TimeoutFailureInfo: &failurepb.TimeoutFailureInfo{TimeoutType: 1}}
	}
	if depth > 0 && !c.chance(5) {
		f.Cause = c.randomFailure(depth - 1)
	}
	return f
}

func (c *cases) truncate() {
	f := c.randomFailure(c.IntN(5))
	size := pick(c, 0, c.IntN(20), c.IntN(200), c.IntN(4000))
	depth := pick(c, 0, 1, 20)
	c.emit("truncate", []any{marshal(f), size, depth}, marshal(failure.TruncateWithDepth(f, size, depth)))
}

func (c *cases) taskToken() {
	time := func() *timestamppb.Timestamp {
		if c.chance(8) {
			return nil
		}
		return &timestamppb.Timestamp{Seconds: c.Int64N(1 << 32), Nanos: c.Int32N(1e9)}
	}
	event := func() int64 { return pick(c, 0, c.Int64N(100)+1, c.Int64N(100)+1, c.integer()) }
	info := &persistencespb.WorkflowExecutionInfo{
		WorkflowTaskStartedEventId:   event(),
		WorkflowTaskScheduledEventId: event(),
		WorkflowTaskStartedTime:      time(),
		WorkflowTaskAttempt:          pick[int32](c, 0, 1, 2, -1, 7),
		WorkflowTaskVersion:          c.integer(),
	}
	if !c.chance(8) {
		info.WorkflowTaskStartedClock = &clockspb.VectorClock{ShardId: c.Int32N(100), Clock: c.Int64N(1000), ClusterId: c.Int64N(3)}
	}
	id := func() string {
		if c.chance(10) {
			return ""
		}
		return c.id()
	}
	ns, workflow, run := id(), id(), id()
	token, err := tasktoken.RebuildCurrentWorkflowTaskToken(definition.NewWorkflowKey(ns, workflow, run), info)
	result := []any{errorText(err), nil}
	if err == nil {
		result[1] = marshal(token)
	}
	scheduled := info.WorkflowTaskScheduledEventId
	c.emit("task_token", []any{ns, workflow, run, marshal(info)}, append(result,
		tasktoken.WorkflowWorkerTaskID(ns, run, scheduled), tasktoken.ActivityWorkerTaskID(ns, run, scheduled),
		tasktoken.QueryWorkerTaskID(ns, run), tasktoken.NexusWorkerTaskID(ns, run)))
}

// tokenBucket runs a sequence of operations. Times are nanoseconds since 1970.
func (c *cases) tokenBucket() {
	limit := func() float64 {
		return pick(c, float64(rate.Inf), 0, 1, 1000, c.Float64(), c.Float64()*1e4, 1e-9, -1)
	}
	first, burst := limit(), c.IntN(20)
	limiter := rate.NewLimiter(rate.Limit(first), burst)
	bits := func(f float64) string { return fmt.Sprint(math.Float64bits(f)) }
	now := int64(1.7e18)
	var reservations []*rate.Reservation
	var ops, out []any
	for range 1 + c.IntN(15) {
		now += pick(c, 0, c.Int64N(1e9), c.Int64N(1e11), -c.Int64N(1e9))
		t := time.Unix(0, now)
		n := pick(c, 0, 1, 1, 1, c.IntN(25))
		op := c.IntN(6)
		argument := bits(limit())
		var result any
		switch op {
		case 0, 1:
			result = limiter.AllowN(t, n)
		case 2, 3:
			r := limiter.ReserveN(t, n)
			reservations = append(reservations, r)
			result = r.OK()
			if r.OK() {
				result = int64(r.DelayFrom(t))
			}
		case 4:
			if c.chance(2) {
				limiter.SetBurstAt(t, n)
				argument = ""
			} else {
				var f uint64
				fmt.Sscan(argument, &f)
				limiter.SetLimitAt(t, rate.Limit(math.Float64frombits(f)))
			}
		case 5:
			if len(reservations) > 0 {
				n = c.IntN(len(reservations))
				reservations[n].CancelAt(t)
			}
		}
		ops = append(ops, []any{op, now, n, argument})
		out = append(out, []any{result, bits(limiter.TokensAt(t))})
	}
	c.emit("token_bucket", []any{bits(first), burst, ops}, out)
}

