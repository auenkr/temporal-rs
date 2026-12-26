"""Separate SDK poll starts from Frontend attempts on each Matching host."""
from collections import Counter


def instrument(text):
    text = text.replace('import (', '''import (
    "fmt"
    "strings"
    "time"
    "google.golang.org/grpc/peer"''', 1)
    marker = '\terr = c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)'
    assert text.count(marker) == 1
    return text.replace(marker, r'''
    var identity, kind, id string
    switch request := args.(type) {
    case *PollActivityTaskQueueRequest:
        identity, kind, id = request.GetPollRequest().GetIdentity(), "activity", request.GetPollerId()
    case *PollWorkflowTaskQueueRequest:
        identity, kind, id = request.GetPollRequest().GetIdentity(), "workflow", request.GetPollerId()
        if request.GetPollRequest().GetTaskQueue().GetKind().String() == "Sticky" { kind = "sticky" }
    }
    var remote peer.Peer
    record := c.caller == "frontend" && strings.HasPrefix(identity, "repoll-")
    finished := make(chan string, 1)
    if record {
        opts = append(opts, grpc.Peer(&remote), grpc.OnFinish(func(e error) { finished <- status.Code(e).String() }))
    }
    start := time.Now().UnixNano()
    err = c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
    if record {
        end := time.Now().UnixNano()
        wire := "NoFinish"
        select { case wire = <-finished: default: }
        file, openErr := os.OpenFile(c.dir+"/attempts.tsv", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
        if openErr != nil { panic(openErr) }
        if _, writeErr := fmt.Fprintf(file, "%s\t%s\t%d\t%d\t%s\t%v\t%s\n", identity, kind, start, end, wire, remote.Addr, id); writeErr != nil { panic(writeErr) }
        if closeErr := file.Close(); closeErr != nil { panic(closeErr) }
    }''')


def report(directory):
    window, *times = (directory / 'shutdown.tsv').read_text().strip().split('\t')
    signal, draining, last, closed, exit_at = map(int, times)
    assert window == 'matching_eviction' and last < closed and signal < exit_at

    def ms(value):
        return round((value - signal) / 1e6, 3)

    print(directory.name, 'ms NOT_SERVING/last health start/Unavailable/exit',
          [ms(value) if value else None for value in (draining, last, closed, exit_at)])
    attempts = [row.split('\t') for row in (directory / 'attempts.tsv').read_text().splitlines()]
    with (directory / 'repoll.tsv').open('w') as output:
        print('worker\tkind\tpending\topen\tboundary\tclosed\tsurvivor_ms\tintervals_ms\tattempts', file=output)
        for index in range(1, 5):
            worker = f'repoll-{index:02}'
            rows = [row.split('\t') for row in (directory / f'{worker}.tsv').read_text().splitlines()]
            assert rows and all(row[0] == worker for row in rows), rows
            for kind in ('activity', 'workflow', 'sticky'):
                polls = sorted((int(start), int(end), code, task) for _, name, start, end, code, task in rows if name == kind)
                pending = sum(start < signal <= end for start, end, _, _ in polls)
                recovered = [end for start, end, code, task in polls if end >= exit_at and code == 'OK' and task == 'true']
                starts = [start for start, _, _, _ in polls if signal <= start < exit_at]
                intervals = [round((right - left) / 1e6, 3) for left, right in zip(starts, starts[1:])]
                phases = Counter('open' if start < last else 'boundary' if start < closed else 'closed' for start in starts)
                wire = [(int(start), int(end), code, addr, poller) for identity, name, start, end, code, addr, poller in attempts if identity == worker and name == kind]
                counts = Counter((addr, code) for start, end, code, addr, _ in wire if signal <= start < exit_at)
                result = (worker, kind, pending, phases['open'], phases['boundary'], phases['closed'],
                          ms(min(recovered)) if recovered else '-', intervals, dict(counts))
                print(directory.name, *result)
                print(*result, sep='\t', file=output)
                if kind == 'activity':
                    assert pending == 1 and recovered, polls
                    if directory.name in ('rust_matching', 'go_rust'):
                        stale = {poller for start, end, code, addr, poller in wire
                                 if signal <= start < last and addr.endswith(':7335') and code == 'OK'}
                        assert len(stale) <= 1, (worker, stale, intervals)
                    assert any(start < signal <= end and addr.endswith(':7335') for start, end, _, addr, _ in wire), wire
                    assert any(start < min(recovered) and end >= exit_at and addr.endswith(':7235') and code == 'OK' for start, end, code, addr, _ in wire), wire
