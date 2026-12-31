"""Actions-only History overlay and same-host signal timing analysis."""
import collections
import json
import pathlib
import sys


def overlay(tmp):
    source = pathlib.Path("go/service/history/handler.go").resolve()
    code = source.read_text()
    marker = "func (h *Handler) SignalWorkflowExecution("
    assert code.count(marker) == 1 and code.count("import (") == 1
    pos = code.index("\n", code.index(marker))
    probe = r'''
	started := time.Now()
	defer func() {
		finished := time.Now()
		if p, ok := timingpeer.FromContext(ctx); ok {
			fmt.Printf("SIGNAL_TIMING %s %d %d %s %s\n", request.GetSignalRequest().GetRequestId(), started.UnixMicro(), finished.UnixMicro(), p.Addr, p.LocalAddr)
		}
	}()
'''
    patched = tmp / "handler.go"
    patched.write_text((code[:pos] + probe + code[pos:]).replace(
        "import (", 'import (\n\ttimingpeer "google.golang.org/grpc/peer"'))
    (tmp / "overlay.json").write_text(json.dumps({"Replace": {str(source): str(patched)}}))


def analyze(root):
    calls = collections.defaultdict(list)
    log, = root.glob("*-history-go.log")
    for line in log.read_text(errors="replace").splitlines():
        if line.startswith("SIGNAL_TIMING "):
            _, key, start, end, source, target = line.split()
            calls[key].append((int(start), int(end), source, target))
    samples = json.loads((root / "ledger.json").read_text())
    assert len(samples) == len(calls) == 480
    assert set(calls) == {s["RequestID"] for s in samples}
    for i in (1, 2):
        sockets = [set(), set()]
        metrics = collections.defaultdict(list)
        for slot, s in enumerate(samples):
            events = sorted(calls[s["RequestID"]])
            assert len(events) == 2, events
            start, end, source, target = events[i - 1]
            assert target == "127.0.0.1:7234" and source.startswith("127.0.0.1:"), events
            phase = s["Phase"][i]
            assert s["Remote"][i] == ("127.0.0.1:9233" if phase == 1 else "127.0.0.1:7233"), s
            assert s["Local"][i].startswith("127.0.0.1:"), s
            if not 72 <= slot < 280 + (16 if i == 1 else 0):
                continue
            assert phase == 1
            sockets[0].add(s["Local"][i])
            sockets[1].add(source)
            sent, total = s["SentUS"][i], s["LatencyUS"][i]
            assert sent <= start <= end <= sent + total + 2, (s, events)
            for name, value in dict(total=total, before=start-sent, handler=end-start,
                                    after=sent+total-end, outside=total-(end-start)).items():
                metrics[name].append(value)
        n = len(metrics["total"])
        print(root, i, n, "socket counts", *map(len, sockets), "p50/p95 us",
              {k: [sorted(v)[(n*q-1)//100] for q in (50, 95)] for k, v in metrics.items()})


if sys.argv[1] == "overlay":
    overlay(pathlib.Path(sys.argv[2]))
else:
    analyze(pathlib.Path(sys.argv[1]))
