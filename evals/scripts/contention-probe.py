"""Actions-only overlay and diagnostic report. Both processes share the runner clock."""
from collections import defaultdict
from pathlib import Path
from statistics import median, quantiles
import os
import sys

if sys.argv[1] == "overlay":
    source = Path("go/common/persistence/sql/execution.go").read_text()
    start = source.index("for _, req := range request.NewWorkflowNewEvents")
    source = source[:start] + """store := time.Now().UnixNano()
    var lock, locked int64
    """ + source[start:]
    source = source.replace('err = m.txExecuteShardLocked(ctx,\n\t\t"CreateWorkflowExecution",',
                            'appended := time.Now().UnixNano()\n err = m.txExecuteShardLocked(ctx,\n\t\t"CreateWorkflowExecution",', 1)
    source = source.replace('m.createWorkflowExecutionTx(ctx, tx, request)', 'm.createWorkflowExecutionTx(ctx, tx, request, &lock, &locked)', 1)
    source = source.replace('})\n\treturn\n}', r'''} )
    fmt.Printf("TRACE %s sql %d %d %d %d %d\n", request.NewWorkflowSnapshot.RunID, store, appended, lock, locked, time.Now().UnixNano())
    return
}''', 1)
    source = source.replace('tx sqlplugin.Tx,\n\trequest *p.InternalCreateWorkflowExecutionRequest,', 'tx sqlplugin.Tx,\n\trequest *p.InternalCreateWorkflowExecutionRequest,\n lock, locked *int64,', 1)
    source = source.replace('if currentRow, err = lockCurrentExecutionIfExists', '*lock = time.Now().UnixNano()\n if currentRow, err = lockCurrentExecutionIfExists', 1)
    source = source.replace('// current run ID, last write version, current workflow state check', '*locked = time.Now().UnixNano()', 1)
    Path(os.environ["RUNNER_TEMP"], "probe-execution.go").write_text(source)
    sys.exit()

traces = defaultdict(dict)
rounds = defaultdict(list)
repetition = 0
for line in Path("test.log").read_text().splitlines():
    if line.startswith("=== RUN   TestRustContention/CreateWorkflow"):
        repetition += 1
    if "TRACE " not in line:
        continue
    run, phase, *values = line.split("TRACE ", 1)[1].split()
    traces[run][phase] = values
    if phase == "client":
        rounds[repetition, int(values[2])].append(run)

assert len(rounds) == 3 * 52, len(rounds)
for rep in range(1, 4):
    for group, ids in [("simultaneous", range(0,50,2)), ("staggered", range(1,50,2)), ("controls", [50,51])]:
        durations = defaultdict(list)
        wins = []
        earliest = []
        for i in ids:
            arrivals = {}
            winners = []
            assert len(rounds[rep,i]) == 8
            for run in rounds[rep,i]:
                data = traces[run]
                start, end, _, writer, won = data["client"]
                side = "rust" if int(writer) % 2 else "go"
                if won == "true":
                    winners.append(side)
                store, append, lock, locked, done = map(int,data["sql"])
                assert 0 < int(start) <= store <= append <= lock <= locked <= done <= int(end)
                arrivals[side] = min(arrivals.get(side,lock),lock)
                def add(label, ns):
                    durations[side+"."+label].append(ns/1e6)
                add("start_to_store",store-int(start))
                add("append",append-store)
                add("begin_shard",lock-append)
                add("lock",locked-lock)
                add("after_lock",done-locked)
                add("return",int(end)-done)
                if side == "rust":
                    bridge, encoded, connected, sent = map(int,data["bridge"])
                    received, parsed = map(int,data["server"])
                    add("marshal",encoded-bridge)
                    add("conn",connected-encoded)
                    add("write_read",received-connected)
                    add("parse",parsed-received)
                    add("dispatch",store-parsed)
            assert len(winners)==1
            wins.append(winners[0])
            earliest.append(min(arrivals,key=arrivals.get))
            durations["rust_minus_go_lock_arrival"].append((arrivals["rust"]-arrivals["go"])/1e6)
        if group == "controls":
            assert wins == ["go","rust"]
        print(f"PROBE {rep} {group} races={len(wins)} rust_wins={wins.count('rust')} rust_first_lock={earliest.count('rust')} winner_arrived_first={sum(a==b for a,b in zip(wins,earliest))}")
        for label, times in durations.items():
            print(f"TIMES {rep} {group} {label} median_ms={median(times):.3f} p95_ms={quantiles(times,n=20,method='inclusive')[18]:.3f}")
