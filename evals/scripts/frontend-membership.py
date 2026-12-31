"""Timestamp local registration and Go History's separate view on disposable runners."""
import os
from pathlib import Path
import re
import sys


def insert(path, anchor, line):
    source = Path(path)
    text = source.read_text()
    if text.count(anchor) != 1:
        raise RuntimeError(f"expected one {anchor} in {source}")
    replacement = anchor + "\n" + line
    source.write_text(text.replace(anchor, replacement))


def instrument():
    # Only emit timestamps and counts. Leave join, health and retry policies intact.
    insert("go/common/membership/ringpop/monitor.go", "rpo.joined = true",
           'println("membership", time.Now().UnixNano(), "registered", string(rpo.serviceName))')
    insert("go/service/frontend/workflow_handler.go", "wh.healthInterceptor.SetHealthy(true)",
           'println("membership", time.Now().UnixNano(), "serving")')
    insert("go/common/membership/ringpop/service_resolver.go",
           'r.logger.Info("Current reachable members", tag.Addresses(addrs))',
           'if string(r.service) == "frontend" { println("membership", time.Now().UnixNano(), "resolver total available", len(hosts), len(r.AvailableMembers())) }')
    insert("go/common/rpc/rpc.go", "members := rt.resolver.AvailableMembers()",
           'println("membership", time.Now().UnixNano(), "route available", len(members))')
    now = "std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()"
    insert("rust/crates/temporal-membership/src/monitor.rs", "self.advertise(&node)?;",
           'eprintln!("membership {} registered {}", ' + now + ', self.config.service.as_str());')
    insert("rust/crates/temporal-server/src/services/frontend.rs",
           "Self::set_status(&health, ServingStatus::Serving).await;",
           'eprintln!("membership {} serving", ' + now + ');')


def report():
    logs = Path(os.environ["RESULTS"]) / "namespace-logs"
    paths = list(logs.glob("*-frontend-*.log")) + list(logs.glob("*-history-go.log"))
    paths.append(Path(os.environ["RUNNER_TEMP"]) / "business-ids.log")
    events = []
    for path in paths:
        if not path.exists():
            continue
        for line in path.read_text(errors="replace").splitlines():
            match = re.search(r"membership (\d+) (.*)", line)
            if match:
                events.append((int(match[1]), path.name, match[2]))
    registered = {}
    serving = set()
    origin = min(events)[0]
    counts = {"replacement-ready": 0, "cancel-request": 0, "route": 0, "resolver": 0}
    for stamp, name, event in sorted(events):
        if "-frontend-" in name:
            if event.startswith("registered frontend"):
                registered[name] = stamp
            elif event == "serving":
                serving.add(name)
                if name not in registered or stamp < registered[name]:
                    raise RuntimeError(f"{name} serving before registration")
            else:
                continue
        key = event.split()[0]
        if key in counts:
            counts[key] += 1
        print(f"{(stamp - origin) / 1e6:10.3f} ms {name} {event}")
    if len(serving) < 5 or serving != set(registered):
        raise RuntimeError(f"incomplete local readiness evidence {registered} {serving}")
    if counts["replacement-ready"] != 4 or counts["cancel-request"] != 4 or min(counts.values()) == 0:
        raise RuntimeError(f"incomplete membership evidence {counts}")


if os.environ.get("GITHUB_ACTIONS") != "true":
    raise SystemExit("requires disposable Actions checkout")
{"instrument": instrument, "report": report}[sys.argv[1]]()
