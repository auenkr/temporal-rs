"""Broad Matching shutdown diagnostics; no change to the selected workload."""
from collections import Counter
import os


def instrument(text):
    text = text.replace('import (', '''import (
    "fmt"
    "strings"
    "time"''', 1)
    marker = '\terr = c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)'
    assert text.count(marker) == 1
    text = text.replace('status.Code(err).String()', 'result.code')
    return text.replace(marker, r'''
	type completion struct { at int64; code, reason string }
	finished := make(chan completion, 1)
	opts = append(opts, grpc.OnFinish(func(e error) {
		result := completion{time.Now().UnixNano(), status.Code(e).String(), "-"}
		if status.Code(e) == codes.Unavailable {
			result.reason = "other"
			for _, reason := range []string{"task queue closed", "connection refused", "GOAWAY", "goaway", "connection reset", "connection closed", "transport is closing", "EOF"} {
				if strings.Contains(e.Error(), reason) { result.reason = reason; break }
			}
		}
		finished <- result
	}))
	start := time.Now().UnixNano()
	err = c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
	var result completion
	select {
	case result = <-finished:
	default:
		result = completion{time.Now().UnixNano(), "NoFinish"+status.Code(err).String(), "-"}
	}
	if strings.Contains(method, "/Poll") && strings.HasSuffix(method, "TaskQueue") {
		file, openErr := os.OpenFile(c.dir+"/polls.tsv", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
		if openErr != nil { panic(openErr) }
		if _, writeErr := fmt.Fprintf(file, "%s\t%s\t%s\t%d\t%d\t%s\t%s\n", window, c.caller, method, start, result.at, result.code, result.reason); writeErr != nil { panic(writeErr) }
		if closeErr := file.Close(); closeErr != nil { panic(closeErr) }
	}''')


def report(directory):
    stops = {}
    for line in (directory / 'shutdown.tsv').read_text().splitlines():
        window, *times = line.split('\t')
        assert window not in stops
        stops[window] = tuple(map(int, times))
    assert set(stops) == {'restart_matching', 'restart_matching_with_backlog'}
    polls = (directory / 'polls.tsv').read_text().splitlines()
    with (directory / 'admission.tsv').open('w') as output:
        print('stop\tcaller\tmethod\tstart_phase\tfinish_phase\tstatus\treason\tcount', file=output)
        for window, (signal, draining, last, closed, exit_at) in stops.items():
            assert last < closed and signal < exit_at
            offsets = [round((timestamp - signal) / 1e6, 3) if timestamp else None
                       for timestamp in (draining, last, closed, exit_at)]
            print(directory.name, window, 'ms NOT_SERVING/last health start/Unavailable/exit', offsets)

            def phase(timestamp):
                if timestamp < signal:
                    return 'before'
                if timestamp >= exit_at:
                    return 'exited'
                if timestamp >= closed:
                    return 'closed'
                return 'open' if timestamp < last else 'boundary'

            counts, summary = Counter(), Counter()
            for line in polls:
                _, caller, path, start, end, code, reason = line.split('\t')
                start, end = int(start), int(end)
                if end < signal or start >= exit_at:
                    continue
                method = path.rsplit('/', 1)[1]
                counts[caller, method, phase(start), phase(end), code, reason] += 1
                summary[phase(start), code] += 1
            for key, count in sorted(counts.items()):
                print(window, *key, count, sep='\t', file=output)
            print(directory.name, window, 'poll start/status', dict(summary))
            if os.environ.get('MATCHING_SHUTDOWN_CONTROL') == 'true':
                for kind in ('Workflow', 'Activity', 'Nexus'):
                    direct = Counter()
                    for key, count in counts.items():
                        if key[:3] == ('evals', f'Poll{kind}TaskQueue', 'open'):
                            direct[key[4]] += count
                    assert sum(direct.values()) == 3 and direct['OK'] >= 1, counts
            assert all(any(key[1] == f'Poll{kind}TaskQueue' and key[2] == 'before' for key in counts)
                       for kind in ('Workflow', 'Activity', 'Nexus')), counts
