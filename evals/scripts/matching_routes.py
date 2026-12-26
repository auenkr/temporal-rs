"""Actions-only instrumentation for the matching_hosts fixture."""
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def instrument(text):
    text = text.replace('import (', '''import (
    "fmt"
    "hash/fnv"
    "strings"
    "time"
    "sync/atomic"
    "google.golang.org/grpc/metadata"
    "google.golang.org/grpc/peer"''', 1)
    marker = 'func _MatchingService_AddWorkflowTask_Handler('
    i = text.index('if interceptor == nil {', text.index(marker))
    text = text[:i] + r'''
    if dir := os.Getenv("MATCHING_RECEIPTS"); dir != "" {
        if ids := metadata.ValueFromIncomingContext(ctx, "x-eval-add"); len(ids) == 1 {
            writeRoute(dir+"/receipts.tsv", fmt.Sprintf("%s\t%s\t%d\tgo\n", ids[0], time.Now().UTC().Format(time.RFC3339Nano), os.Getpid()))
            if os.Getenv("MATCHING_GRPC_PORT") == "7335" && strings.HasPrefix(in.GetTaskQueue().GetName(), "/_sys/hosts-") {
                if _, err := os.Stat(dir+"/release"); os.IsNotExist(err) {
                    writeRoute(dir+"/held.tsv", ids[0]+"\n")
                    for os.IsNotExist(err) {
                        select {
                        case <-ctx.Done(): return nil, ctx.Err()
                        case <-time.After(5*time.Millisecond):
                        }
                        _, err = os.Stat(dir+"/release")
                    }
                    if err != nil { panic(err) }
                }
            }
        }
    }
    ''' + text[i:]
    marker = '\terr = c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)'
    assert text.count(marker) == 1
    text = text.replace(marker, r'''
    add, record := args.(*AddWorkflowTaskRequest)
    record = record && c.caller == "history" && string(window) == "matching_hosts"
    var remote peer.Peer
    finished := make(chan string, 1)
    var id, target string
    if record {
        id = fmt.Sprintf("%d-%d", os.Getpid(), evalAddSeq.Add(1))
        ctx = metadata.AppendToOutgoingContext(ctx, "x-eval-add", id)
        opts = append(opts, grpc.Peer(&remote), grpc.OnFinish(func(e error) { finished <- status.Code(e).String() }))
        if cc, ok := c.ClientConnInterface.(interface{ Target() string }); ok { target = cc.Target() }
    }
    err = c.ClientConnInterface.Invoke(ctx, method, args, reply, opts...)
    if record {
        wire := "NoFinish"
        select {
        case wire = <-finished:
        default:
        }
        opaque := func(value string) uint64 { h := fnv.New64a(); h.Write([]byte(value)); return h.Sum64() }
        writeRoute(c.dir+"/routes.tsv", fmt.Sprintf("%s\t%s\t%x\t%x\t%d\t%s\t%s\t%v\t%s\t%T\t%s\n", id, time.Now().UTC().Format(time.RFC3339Nano), opaque(add.GetExecution().GetWorkflowId()), opaque(add.GetExecution().GetRunId()), add.GetScheduledEventId(), add.GetTaskQueue().GetName(), target, remote.Addr, status.Code(err), err, wire))
    }''')
    handler = ROOT / 'rust/crates/temporal-matching/src/handler.rs'
    rust = handler.read_text()
    i = rust.index('let r = request.get_ref();', rust.index('async fn add_workflow_task('))
    handler.write_text(rust[:i] + r'''
        if let (Ok(dir), Some(id)) = (std::env::var("MATCHING_RECEIPTS"), request.metadata().get("x-eval-add")) {
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new().create(true).append(true).open(format!("{dir}/receipts.tsv")).unwrap();
            let ns = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos();
            f.write_all(format!("{}\t{ns}\t{}\trust\n", id.to_str().unwrap(), std::process::id()).as_bytes()).unwrap();
        }
        ''' + rust[i:])
    return text + r'''
var evalAddSeq atomic.Uint64
func writeRoute(path, line string) {
    f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
    if err != nil { panic(err) }
    if _, err := f.WriteString(line); err != nil { panic(err) }
    if err := f.Close(); err != nil { panic(err) }
}
'''


def report(directory):
    from collections import Counter
    receipts = Counter(row.split('\t')[0] for row in (directory / 'receipts.tsv').read_text().splitlines())
    held = set()
    if directory.name in ('baseline', 'rust_go'):
        held = set((directory / 'held.tsv').read_text().splitlines())
        assert held
        print(directory.name, 'held after receipt', sorted(held))
    control = set()
    ready = set()
    attempts, replies, statuses, peers = Counter(), Counter(), Counter(), Counter()
    with (directory / 'attempts.tsv').open('w') as out:
        for line in (directory / 'routes.tsv').read_text().splitlines():
            seq, _, wid, run, event, queue, target, peer, code, error, wire = line.split('\t')
            if seq in held:
                assert code == wire == 'OK' and receipts[seq] == 1 and peer == '127.0.0.1:7335'
                held.remove(seq)
            if 'peer-ready-' in queue and code == 'OK':
                assert peer == '127.0.0.1:7335' and receipts[seq] == 1
                ready.add(run)
            if 'hosts-' not in queue:
                continue
            key = wid, run, event
            if 'hosts-timeout-' in queue:
                control.add(key)
            attempts[key] += 1
            statuses[code, error, wire, receipts[seq]] += 1
            print(attempts[key], receipts[seq], line, sep='\t', file=out)
            if code == 'OK':
                assert receipts[seq] == 1, line
                replies[key] += 1
                peers[peer] += 1
    print(directory.name, 'status/receipt', statuses, 'successful destinations', peers,
          'retries', sum(attempts.values()) - len(attempts), 'distinct schedules', len(attempts),
          'duplicate OK for same schedule', sum(replies.values()) - len(replies))
    assert not held
    assert len(ready) == 2
    assert set(peers) == {'127.0.0.1:7235', '127.0.0.1:7335'}
    assert len({(wid, run) for wid, run, _ in replies}) == 145
    assert len(control) == 2 and len({k[:2] for k in control}) == 1
    assert all(replies[k] == 1 for k in control)
    print(directory.name, 'timeout control scheduled IDs', sorted(k[2] for k in control))
