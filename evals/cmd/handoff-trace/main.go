// Command handoff-trace explains a planned handoff from a passive capture of the
// loopback traffic between the services. It works the same for Go and Rust, and
// neither server is changed for it.
//
// Usage: handoff-trace <capture.pcap> <eval log>
package main

import (
	"bufio"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"

	common "go.temporal.io/api/common/v1"
	enums "go.temporal.io/api/enums/v1"
	tq "go.temporal.io/api/taskqueue/v1"
	wf "go.temporal.io/api/workflowservice/v1"
	hs "go.temporal.io/server/api/historyservice/v1"
	ms "go.temporal.io/server/api/matchingservice/v1"
	token "go.temporal.io/server/api/token/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

var services = map[uint16]string{7233: "frontend", 9233: "frontend2", 7234: "history", 7235: "matching"}

type rpc struct {
	*call
	method, run, queue string
	sticky             bool
	event              int64
	got                string // the run that a poll received
}

type owner struct {
	service, impl, pid string
	from               time.Time
}

func main() {
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "usage: handoff-trace <capture.pcap> <eval log>")
		os.Exit(2)
	}
	if err := run(os.Args[1], os.Args[2]); err != nil {
		fmt.Fprintln(os.Stderr, "handoff-trace:", err)
		os.Exit(1)
	}
}

var methods = []string{
	"AddActivityTask", "AddWorkflowTask", "PollActivityTaskQueue", "PollWorkflowTaskQueue", "RecordActivityTaskStarted", "RecordWorkflowTaskStarted",
	"RespondWorkflowTaskCompleted", "RespondActivityTaskCompleted", "RespondActivityTaskFailed",
}

func methodOf(path string) string { return path[strings.LastIndex(path, "/")+1:] }

func run(pcap, log string) error {
	c := &capture{ports: map[uint16]bool{}, conns: map[[2]uint16]*conn{}, wants: func(path string) bool { return slices.Contains(methods, methodOf(path)) }}
	for port := range services {
		c.ports[port] = true
	}
	if err := c.read(pcap); err != nil {
		return err
	}
	gaps, plain := 0, 0
	for _, n := range c.all {
		if len(n.sides[0].pending)+len(n.sides[1].pending) > 0 {
			gaps++
		}
		if n.other {
			plain++
		}
	}
	owners, flagged, err := readLog(log)
	if err != nil {
		return err
	}
	var list []*rpc
	bad := 0
	for _, k := range c.calls {
		if !c.wants(k.path) {
			continue
		}
		r, err := decode(k)
		if err != nil {
			bad++
		}
		list = append(list, r)
	}
	fmt.Printf("Trace connections=%d calls=%d followed=%d gaps=%d not_http2=%d undecoded=%d\n", len(c.all), len(c.calls), len(list), gaps, plain, bad)
	if err := checkOwners(c, owners); err != nil {
		return err
	}
	latencies(list, owners)
	lost := starts(list, owners)
	rebinds(list, owners)
	reopened(list, owners)
	stickyWaits(list, owners)
	for _, id := range lost {
		if !slices.Contains(flagged, id) {
			flagged = append(flagged, id)
		}
	}
	for i, id := range flagged {
		if i == 8 {
			fmt.Printf("Trace timelines_left_out=%d\n", len(flagged)-i)
			break
		}
		timeline(list, owners, id)
	}
	if gaps > 0 {
		return fmt.Errorf("%d connections have missing data", gaps)
	}
	return nil
}

var (
	ownerLine = regexp.MustCompile(`^Handoff owner service=(\S+) impl=(\S+) pid=(\d+) exe=\S+ at=(\S+)$`)
	runLine   = regexp.MustCompile(`(?:sticky timeout|undelivered|lost start) .*run=([0-9a-f-]{36})`)
)

func readLog(name string) (owners []owner, runs []string, err error) {
	f, err := os.Open(name)
	if err != nil {
		return nil, nil, err
	}
	defer f.Close()
	s := bufio.NewScanner(f)
	s.Buffer(nil, 1<<22)
	for s.Scan() {
		if m := ownerLine.FindStringSubmatch(s.Text()); m != nil {
			at, err := time.Parse(time.RFC3339Nano, m[4])
			if err != nil {
				return nil, nil, err
			}
			owners = append(owners, owner{m[1], m[2], m[3], at})
		}
		if m := runLine.FindStringSubmatch(s.Text()); m != nil && !slices.Contains(runs, m[1]) {
			runs = append(runs, m[1])
		}
	}
	return owners, runs, s.Err()
}

func ownerAt(owners []owner, service string, at time.Time) string {
	impl := "unknown"
	if service == "frontend2" {
		return "rust" // the fixture always starts the Rust binary there
	}
	for _, o := range owners {
		if o.service == service && (impl == "unknown" || !o.from.After(at)) {
			impl = o.impl
		}
	}
	return impl
}

// No process may answer on a service's port between its two owners.
func checkOwners(c *capture, owners []owner) error {
	if len(owners) == 0 {
		return fmt.Errorf("the log names no owners")
	}
	for i, o := range owners {
		fmt.Printf("Trace owner service=%s impl=%s pid=%s from=%s\n", o.service, o.impl, o.pid, stamp(o.from))
		if o.impl != "none" {
			continue
		}
		until := c.last
		for _, next := range owners[i+1:] {
			if next.service == o.service {
				until = next.from
				break
			}
		}
		for _, k := range c.calls {
			if services[k.server] == o.service && k.status != "" && k.end.After(o.from) && k.end.Before(until) {
				return fmt.Errorf("%s answered %s at %s although it was offline", o.service, k.path, stamp(k.end))
			}
		}
	}
	return nil
}

func stamp(t time.Time) string { return t.UTC().Format("15:04:05.000000") }

func decode(k *call) (*rpc, error) {
	r := &rpc{call: k, method: methodOf(k.path)}
	d, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(strings.Split(strings.TrimPrefix(k.path, "/"), "/")[0]))
	if err != nil {
		return r, err
	}
	service, ok := d.(protoreflect.ServiceDescriptor)
	if !ok || service.Methods().ByName(protoreflect.Name(r.method)) == nil {
		return r, fmt.Errorf("unknown method %s", k.path)
	}
	method := service.Methods().ByName(protoreflect.Name(r.method))
	parse := func(data []byte, name protoreflect.FullName) (proto.Message, error) {
		raw, err := message(data)
		if err != nil {
			return nil, err
		}
		kind, err := protoregistry.GlobalTypes.FindMessageByName(name)
		if err != nil {
			return nil, err
		}
		m := kind.New().Interface()
		return m, proto.Unmarshal(raw, m)
	}
	in, err := parse(k.in, method.Input().FullName())
	if err != nil {
		return r, err
	}
	on := func(q *tq.TaskQueue) { r.queue, r.sticky = q.GetName(), q.GetKind() == enums.TASK_QUEUE_KIND_STICKY }
	of := func(ex *common.WorkflowExecution, event int64) { r.run, r.event = ex.GetRunId(), event }
	by := func(raw []byte) error {
		var t token.Task
		err := proto.Unmarshal(raw, &t)
		r.run, r.event = t.RunId, t.ScheduledEventId
		return err
	}
	switch m := in.(type) {
	case *ms.AddActivityTaskRequest:
		on(m.TaskQueue)
		of(m.Execution, m.ScheduledEventId)
	case *ms.AddWorkflowTaskRequest:
		on(m.TaskQueue)
		of(m.Execution, m.ScheduledEventId)
	case *ms.PollActivityTaskQueueRequest:
		on(m.PollRequest.GetTaskQueue())
	case *ms.PollWorkflowTaskQueueRequest:
		on(m.PollRequest.GetTaskQueue())
	case *wf.PollActivityTaskQueueRequest:
		on(m.TaskQueue)
	case *wf.PollWorkflowTaskQueueRequest:
		on(m.TaskQueue)
	case *hs.RecordActivityTaskStartedRequest:
		on(m.PollRequest.GetTaskQueue())
		of(m.WorkflowExecution, m.ScheduledEventId)
	case *hs.RecordWorkflowTaskStartedRequest:
		on(m.PollRequest.GetTaskQueue())
		of(m.WorkflowExecution, m.ScheduledEventId)
	case *hs.RespondWorkflowTaskCompletedRequest:
		err = by(m.CompleteRequest.GetTaskToken())
	case *hs.RespondActivityTaskCompletedRequest:
		err = by(m.CompleteRequest.GetTaskToken())
	case *hs.RespondActivityTaskFailedRequest:
		err = by(m.FailedRequest.GetTaskToken())
	case *wf.RespondWorkflowTaskCompletedRequest:
		err = by(m.TaskToken)
	case *wf.RespondActivityTaskCompletedRequest:
		err = by(m.TaskToken)
	case *wf.RespondActivityTaskFailedRequest:
		err = by(m.TaskToken)
	}
	if err != nil || k.status != "0" || !strings.HasPrefix(r.method, "Poll") {
		return r, err
	}
	out, err := parse(k.out, method.Output().FullName())
	if err != nil {
		return r, err
	}
	if m, ok := out.(interface {
		GetWorkflowExecution() *common.WorkflowExecution
	}); ok {
		r.got = m.GetWorkflowExecution().GetRunId()
	}
	return r, nil
}

func (r *rpc) ended() bool { return !r.end.IsZero() }

func (r *rpc) took() time.Duration {
	if !r.ended() {
		return 0
	}
	return r.end.Sub(r.start)
}

func (r *rpc) outcome() string {
	switch {
	case !r.ended():
		return "still open"
	case r.status == "":
		return r.how
	case r.status == "0":
		return "OK"
	}
	var n int
	_, _ = fmt.Sscan(r.status, &n)
	return fmt.Sprintf("%s: %s", codes.Code(n), r.message)
}

func ms3(d time.Duration) string { return fmt.Sprintf("%.1f", float64(d.Microseconds())/1000) }

func latencies(list []*rpc, owners []owner) {
	group := map[string][]time.Duration{}
	failed := map[string]map[string]int{}
	for _, r := range list {
		if strings.HasPrefix(r.method, "Poll") || !r.ended() {
			continue
		}
		name := services[r.server]
		key := fmt.Sprintf("service=%s impl=%s method=%s", name, ownerAt(owners, name, r.start), r.method)
		group[key] = append(group[key], r.took())
		if o := r.outcome(); o != "OK" {
			if failed[key] == nil {
				failed[key] = map[string]int{}
			}
			failed[key][o]++
		}
	}
	var keys []string
	for key := range group {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	for _, key := range keys {
		d := group[key]
		slices.Sort(d)
		slow := 0
		for _, v := range d {
			if v >= time.Second {
				slow++
			}
		}
		fmt.Printf("Trace latency %s calls=%d p50_ms=%s p99_ms=%s max_ms=%s over_1s=%d failed=%v\n", key, len(d), ms3(d[len(d)/2]), ms3(d[len(d)*99/100]), ms3(d[len(d)-1]), slow, failed[key])
	}
}

// A start is lost if its caller stopped waiting and History then either says that
// the attempt has started or pushes nothing until much later. History pushes a
// task that did not start again within moments.
const lostAfter = 3 * time.Second

func starts(list []*rpc, owners []owner) (runs []string) {
	slow := 0
	for i, r := range list {
		if !strings.HasPrefix(r.method, "Record") || r.status == "0" || !r.ended() {
			continue
		}
		if r.status != "" && r.status != "4" && r.status != "1" {
			continue
		}
		slow++
		verdict := "not seen again"
		for _, next := range list[i+1:] {
			if next.method != r.method || next.run != r.run || next.event != r.event || next.start.Before(r.end) {
				continue
			}
			verdict = "repeated: " + next.outcome()
			if strings.Contains(strings.ToLower(next.message), "already started") || next.start.Sub(r.end) > lostAfter {
				verdict = "lost"
				runs = append(runs, r.run)
			}
			break
		}
		fmt.Printf("Trace unanswered start method=%s run=%s event=%d matching=%s history=%s at=%s waited_ms=%s budget=%s outcome=%q then=%q\n",
			r.method, r.run, r.event, ownerAt(owners, "matching", r.start), ownerAt(owners, "history", r.start), stamp(r.start), ms3(r.took()), r.budget, r.outcome(), verdict)
	}
	fmt.Printf("Trace starts unanswered=%d lost=%d\n", slow, len(runs))
	return runs
}

// Matching refuses a bound worker's task until it has seen that worker poll the
// same queue. Each refusal releases the run, and the worker binds it again.
func rebinds(list []*rpc, owners []owner) {
	type spell struct {
		kind        string
		runs        map[string][]time.Time
		first, last time.Time
	}
	spells := map[string]*spell{}
	var order []string
	for _, r := range list {
		if !strings.HasPrefix(r.method, "Add") || !r.sticky || !strings.Contains(strings.ToLower(r.message), "sticky worker unavailable") {
			continue
		}
		impl := ownerAt(owners, "matching", r.start)
		key := r.method + " " + r.queue + " " + impl
		s := spells[key]
		if s == nil {
			s = &spell{kind: strings.TrimSuffix(strings.TrimPrefix(r.method, "Add"), "Task"), runs: map[string][]time.Time{}, first: r.start}
			spells[key] = s
			order = append(order, key)
		}
		s.runs[r.run], s.last = append(s.runs[r.run], r.start), r.start
	}
	for _, key := range order {
		s, part := spells[key], strings.Fields(key)
		total, most := 0, 0
		var cycles []time.Duration
		for _, at := range s.runs {
			total += len(at)
			most = max(most, len(at))
			for i := 1; i < len(at); i++ {
				cycles = append(cycles, at[i].Sub(at[i-1]))
			}
		}
		slices.Sort(cycles)
		cycle := "none"
		if len(cycles) > 0 {
			cycle = ms3(cycles[len(cycles)/2])
		}
		var began time.Time
		for _, o := range owners {
			if o.service == "matching" && o.impl == part[2] && !o.from.After(s.first) {
				began = o.from
			}
		}
		poll := "never"
		for _, r := range list {
			if r.method == "Poll"+s.kind+"TaskQueue" && services[r.server] == "matching" && r.queue == part[1] && r.start.After(began) {
				poll = ms3(r.start.Sub(began))
				break
			}
		}
		fmt.Printf("Trace refused kind=%s queue=%s matching=%s history=%s runs=%d refusals=%d max_per_run=%d cycle_p50_ms=%s first_after_restart_ms=%s last_after_restart_ms=%s first_poll_after_restart_ms=%s\n",
			s.kind, part[1], part[2], ownerAt(owners, "history", s.first), len(s.runs), total, most, cycle, ms3(s.first.Sub(began)), ms3(s.last.Sub(began)), poll)
	}
}

// How long each queue had no poll after Matching restarted. The Frontend holds
// its worker's poll open and repeats it with a growing delay.
func reopened(list []*rpc, owners []owner) {
	for i, o := range owners {
		if o.service != "matching" || i == 0 || o.impl == "none" || !slices.ContainsFunc(owners[:i], func(p owner) bool { return p.service == "matching" }) {
			continue
		}
		type key struct {
			method string
			sticky bool
		}
		first := map[string]*rpc{}
		var order []string
		for _, r := range list {
			if services[r.server] != "matching" || !strings.HasPrefix(r.method, "Poll") || r.start.Before(o.from) {
				continue
			}
			if name := r.method + r.queue; first[name] == nil {
				first[name] = r
				order = append(order, name)
			}
		}
		waits := map[key][]string{}
		for _, name := range order {
			r := first[name]
			k := key{r.method, r.sticky}
			waits[k] = append(waits[k], ms3(r.start.Sub(o.from)))
		}
		for k, v := range waits {
			fmt.Printf("Trace reopened matching=%s method=%s sticky=%t first_polls_after_restart_ms=%v\n", o.impl, k.method, k.sticky, v)
		}
	}
}

// A sticky workflow task waits in Matching until a workflow poll is open, and it
// expires after its schedule-to-start timeout.
func stickyWaits(list []*rpc, owners []owner) {
	group := map[string][]time.Duration{}
	for i, r := range list {
		if r.method != "AddWorkflowTask" || !r.sticky || r.status != "0" {
			continue
		}
		open := slices.ContainsFunc(list[:i], func(p *rpc) bool {
			return p.method == "PollWorkflowTaskQueue" && services[p.server] == "matching" && p.queue == r.queue && (!p.ended() || p.end.After(r.start))
		})
		key := fmt.Sprintf("matching=%s history=%s poll_open=%t", ownerAt(owners, "matching", r.start), ownerAt(owners, "history", r.start), open)
		var start *rpc
		for _, next := range list[i+1:] {
			if next.method == "RecordWorkflowTaskStarted" && next.run == r.run && next.event == r.event {
				start = next
				break
			}
		}
		if start != nil {
			group[key] = append(group[key], start.start.Sub(r.start))
		}
		if start == nil || start.start.Sub(r.start) >= 500*time.Millisecond {
			wait := "never"
			if start != nil {
				wait = ms3(start.start.Sub(r.start))
			}
			fmt.Printf("Trace sticky task late %s run=%s event=%d added=%s start_after_ms=%s\n", key, r.run, r.event, stamp(r.start), wait)
		}
	}
	for key, d := range group {
		slices.Sort(d)
		fmt.Printf("Trace sticky tasks %s started=%d p50_ms=%s max_ms=%s\n", key, len(d), ms3(d[len(d)/2]), ms3(d[len(d)-1]))
	}
}

// Everything about one run, with the polls of the sticky queues that it used.
func timeline(list []*rpc, owners []owner, id string) {
	queues := map[string]bool{}
	for _, r := range list {
		if r.run == id && r.sticky {
			queues[r.queue] = true
		}
	}
	var rows []*rpc
	for _, r := range list {
		if r.run == id || r.got == id || strings.HasPrefix(r.method, "Poll") && queues[r.queue] && services[r.server] == "matching" {
			rows = append(rows, r)
		}
	}
	fmt.Printf("Trace timeline run=%s rows=%d\n", id, len(rows))
	for i, r := range rows {
		if i >= 150 && i < len(rows)-150 {
			continue
		}
		name := services[r.server]
		got := ""
		if r.got != "" {
			got = " received=" + r.got
		}
		fmt.Printf("Trace row %s -> %s %s/%s %s queue=%s sticky=%t event=%d budget=%s took_ms=%s %s%s\n",
			stamp(r.start), stamp(r.end), name, ownerAt(owners, name, r.start), r.method, r.queue, r.sticky, r.event, r.budget, ms3(r.took()), r.outcome(), got)
	}
}
