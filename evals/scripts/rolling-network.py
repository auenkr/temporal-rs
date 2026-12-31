"""Relay the rolling SDK connections over an isolated Actions veth pair."""
import asyncio
import gzip
import json
import os
import pathlib
import re
import socket
import struct
import sys
import time

HOST = "192.0.2.1"
RELAY = "192.0.2.2"
reset_ids = set()


async def frames(reader, writer, requests, downstream):
    """Observe the fixture's small unary gRPC messages without changing them."""
    sending = writer is not downstream
    port = downstream.get_extra_info("sockname")[1]
    peer = downstream.get_extra_info("peername")[1]
    if sending:
        writer.write(await reader.readexactly(24))  # HTTP/2 connection preface
    while True:
        header = await reader.readexactly(9)
        size = int.from_bytes(header[:3], "big")
        kind = header[3]
        stream = int.from_bytes(header[5:], "big")
        data = await reader.readexactly(size)
        if sending and kind == 0 and size >= 5 and int.from_bytes(data[1:5], "big") == size - 5:
            body = gzip.decompress(data[5:]) if data[0] == 1 else data[5:]
            match = re.search(rb"(?:reset|track|commit)-[0-9a-f-]{36}", body)
            if match:
                key = match[0].decode()
                workflow = re.search(rb"rolling-[0-9a-f-]{36}-[0-9]{3}", body)
                run = re.search(rb"[0-9a-f-]{36}", body[workflow.end():])
                print("send", key, port, peer, time.time_ns() // 1000,
                      workflow[0].decode(), run[0].decode(), flush=True)
                if key.startswith(("reset-", "commit-")) and key not in reset_ids:
                    requests[stream] = key
        if not sending and kind == 1 and stream in requests:
            key = requests.pop(stream)
            if key not in reset_ids:
                if key.startswith("commit-"):
                    print("hold", key, port, peer, time.time_ns() // 1000, flush=True)
                    marker = pathlib.Path(sys.argv[4]) / key
                    marker.with_suffix(".held").touch()
                    for _ in range(800):
                        if marker.exists():
                            break
                        await asyncio.sleep(0.005)
                    else:
                        raise TimeoutError(key)
                reset_ids.add(key)
                sock = downstream.get_extra_info("socket")
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
                downstream.transport.abort()
                print("reset", key, port, peer, time.time_ns() // 1000, flush=True)
                return
        writer.write(header + data)
        await writer.drain()


async def pump(reader, writer, delay):
    while data := await reader.read(65536):
        if delay:
            await asyncio.sleep(0.005)
        writer.write(data)
        await writer.drain()


async def forward(reader, writer, through_namespace, delay):
    port = writer.get_extra_info("sockname")[1]
    target = (HOST, port + 10000) if through_namespace else ("127.0.0.1", port - 10000)
    tasks = []
    upstream = None
    try:
        other, upstream = await asyncio.open_connection(*target)
        if through_namespace and sys.argv[3] == "1":
            requests = {}
            tasks = [asyncio.create_task(frames(reader, upstream, requests, writer)),
                     asyncio.create_task(frames(other, writer, requests, writer))]
        else:
            tasks = [asyncio.create_task(pump(reader, upstream, delay)),
                     asyncio.create_task(pump(other, writer, delay))]
        await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
    except OSError:
        # The primary Frontend intentionally disappears during the rollout.
        pass
    finally:
        for task in tasks:
            task.cancel()
        writer.close()
        if upstream:
            upstream.close()
        await asyncio.gather(*tasks, return_exceptions=True)


async def serve(namespace, delay):
    address = RELAY if namespace else HOST
    servers = []
    for port in (7233, 9233):
        async def accept(reader, writer):
            await forward(reader, writer, namespace, delay)
        servers.append(await asyncio.start_server(
            accept, address, port if namespace else port + 10000))
    print("ready", address, flush=True)
    await asyncio.gather(*(server.serve_forever() for server in servers))


def restart_report(root):
    proof = json.loads((root / "restart.json").read_text())
    row = proof["sample"]
    events = []
    for line in (root.parents[1] / "relay.log").read_text().splitlines():
        if line.startswith(("send ", "reset ", "hold ")):
            action, key, port, peer, stamp, *identity = line.split()
            if key != row["RequestID"]:
                continue
            if action == "send":
                assert identity == [row["ID"], row["Run"]], line
            events.append((action, int(port), int(stamp)))
    old, new = (7233, 9233) if root.parent.name in ("a", "c") else (9233, 7233)
    assert [e[0] for e in events] == ["send", "hold", "reset", "send"], events
    assert [e[1] for e in events] == [old, old, old, new], events
    sent, held, reset, retry = [e[2] for e in events]
    assert sent <= held < row["ObservedUS"] < reset < proof["stopping"]
    assert proof["stopping"] < proof["reloaded"] < retry < proof["ack"]
    if os.getenv("ROLLING_OVERLAP") == "1":
        killed, recovered = proof["historyKilled"], proof["storeRecovered"]
        assert proof["stopping"] < killed < recovered < proof["reloaded"]
        hold = 35 if os.getenv("ROLLING_TIMEOUT") == "1" else 17
        assert recovered - killed >= hold * 1_000_000
        print(root, "history-to-sql-us", recovered-killed,
              "sql-to-reread-us", proof["reloaded"]-recovered)
    assert row["CommittedEvent"] > 0 and row["Signals"] == 1
    print(root, "durable", old, new, "restart-read-us", proof["reloaded"]-proof["stopping"],
          "retry-ack-us", proof["ack"]-retry)


def report(root):
    rows = json.loads((root / "ledger.json").read_text())
    assert len(rows) == 480
    for row in rows:
        for i in (1, 2):
            port = 9233 if row["Phase"][i] == 1 else 7233
            if i == 1 and row["CommittedEvent"]:
                port = 7233 if port == 9233 else 9233
            assert row["Remote"][i] == f"{RELAY}:{port}", row
            assert row["Local"][i].startswith(HOST + ":"), row
            assert row["LatencyUS"][i] >= 9000, row
    # Match launch slots away from both phase boundaries for all three RPCs.
    for phase, slots in enumerate((rows[:48], rows[104:288], rows[344:])):
        assert all(row["Phase"] == [phase] * 3 for row in slots)
        summarize(root, phase, slots)
    summarize(root, "all", rows)
    summarize(root, "matched-first", rows[72:296], (1,))
    if os.getenv("ROLLING_INTERRUPT") == "1":
        recovery(root, rows)
    if os.getenv("ROLLING_RESET") == "1" or os.getenv("ROLLING_COMMIT") == "1":
        resets(root, rows)


def resets(root, rows):
    events = {r["RequestID"]: [] for r in rows}
    identities = {r["RequestID"]: [r["ID"], r["Run"]] for r in rows}
    assert len(events) == 480
    for line in (root.parents[1] / "relay.log").read_text().splitlines():
        if line.startswith(("send ", "reset ", "hold ")):
            action, key, port, peer, stamp, *identity = line.split()
            if key in events:
                if action == "send":
                    assert identity == identities[key], (key, identity)
                events[key].append((action, int(port), int(peer), int(stamp)))
    explicit = extra = 0
    for slot, row in enumerate(rows):
        key = row["RequestID"]
        history = events[key]
        assert len(history) >= 2, (slot, history)
        if os.getenv("ROLLING_COMMIT") == "1" and slot in (56, 296):
            old, new = (7233, 9233) if slot == 56 else (9233, 7233)
            assert [e[0] for e in history] == ["send", "hold", "reset", "send", "send"], history
            assert [e[1] for e in history] == [old, old, old, new, new], history
            assert row["CommittedEvent"] > 0 and row["Retried"][1]
            sent, held, reset, retried, replay = [e[3] for e in history]
            end = row["SentUS"][1] + row["LatencyUS"][1]
            assert sent <= held < row["ObservedUS"] < reset < retried < end < replay, history
            print(root, "confirmed", slot, "event", row["CommittedEvent"],
                  "held-us", reset-held, "recovery-us", end-reset)
            continue
        for i in (1, 2):
            sent = row["SentUS"][i]
            end = sent + row["LatencyUS"][i]
            group = [e for e in history if sent <= e[3] <= end + 2]
            sends = [e for e in group if e[0] == "send"]
            assert sends and all(e[1] == (9233 if row["Phase"][i] == 1 else 7233)
                                 for e in group), (slot, i, history)
            explicit += int(row["Retried"][i])
            extra += len(sends) - 1
            if os.getenv("ROLLING_RESET") == "1" and slot in (68, 308) and i == 1:
                assert row["Phase"][i] == (1 if slot == 68 else 2)
                assert [e[0] for e in group[:3]] == ["send", "reset", "send"], group
                assert group[0][2] == group[1][2] != group[2][2], group
                print(root, "reset-slot", slot, "sends", len(sends), "explicit",
                      row["Retried"][i], "retry-us", group[2][3]-group[1][3],
                      "ack-us", end-group[1][3])
            else:
                assert len(group) == len(sends), group
    print(root, "additional sends", extra, "fixture retries", explicit)


def recovery(root, rows):
    windows = re.findall(r"interruption phase=(\d+) begin=(\d+) restored=(\d+)",
                         (root / "test.log").read_text())
    assert len(windows) == 2
    total = sum(sum(row["Retried"]) for row in rows)
    inside = 0
    for expected, window in enumerate(windows, 1):
        phase, begin, restored = map(int, window)
        assert phase == expected and 600 <= restored - begin <= 1000
        for i, name in enumerate(("start", "signal", "replay")):
            group = [r for r in rows if begin <= r["SentMS"][i] < restored
                     and r["Phase"][i] == phase]
            retries = sum(r["Retried"][i] for r in group)
            inside += retries
            assert len(group) >= 3 and (i == 0 or retries > 0), (phase, name, group)
            acks = sorted(r["AckMS"][i] - restored for r in group)
            assert acks[0] >= -10, acks
            print(root, "recovery", phase, restored - begin, name, len(group),
                  "retries", retries, "first/last-ms", acks[0], acks[-1])
    print(root, "total retries", total, "outside", total - inside)


def summarize(root, phase, slots, indices=(0, 1, 2)):
    values = {}
    for i in indices:
        times = sorted(row["LatencyUS"][i] for row in slots)
        values[("start", "signal", "replay")[i]] = [
            times[(len(times)*q-1)//100] for q in (95, 99)]
    print(root, phase, len(slots), "p95/p99 us", values)


if sys.argv[1] == "restart":
    restart_report(pathlib.Path(sys.argv[2]))
elif sys.argv[1] == "report":
    report(pathlib.Path(sys.argv[2]))
else:
    asyncio.run(serve(sys.argv[1] == "namespace", sys.argv[2] == "sleep"))
