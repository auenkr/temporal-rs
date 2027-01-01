"""Static core-service audit. Run from the repository root on GitHub Actions."""
import csv
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from collections import Counter

if os.environ.get("GITHUB_ACTIONS") != "true":
    sys.exit("Use the core parity Actions workflow")
out = Path(sys.argv[1])
out.mkdir(parents=True, exist_ok=True)
go = Path("go")
api = Path("rust/third_party/temporal-api")
crates = Path("rust/crates")
server = crates / "temporal-server/src"
worker = crates / "temporal-worker/src"
memory = Path("doc/memory")


def git(root):
    return subprocess.check_output(["git", "-C", str(root), "rev-parse", "HEAD"], text=True).strip()


def write(name, header, rows):
    with (out / (name+".tsv")).open("w") as f:
        w = csv.writer(f, delimiter="\t", lineterminator="\n")
        w.writerow(header.split())
        w.writerows(rows)


def locate(path, pattern):
    for i, line in enumerate(path.read_text().splitlines(), 1):
        if re.search(pattern, line):
            return f"{path}:{i}"
    return "-"


def norm(s):
    return s.lower().replace("_", "")


def code(root, ext):
    for p in sorted(root.rglob("*."+ext)):
        if not re.search(r"(/tests?/|/mock/|/replay(?:tester)?/|_test\.|_tests\.|_mock\.|/tests\.rs|/mock[^/]*\.)", str(p)):
            yield p


def hits(paths, pattern):
    for p in paths:
        for i, line in enumerate(p.read_text().splitlines(), 1):
            if re.search(pattern, line, re.I):
                yield str(p), i, line.strip()


# Compare the Go module's generated service interface with the Rust public IDL.
version = re.search(r"(?m)^\s*go.temporal.io/api (v\S+)", (go/"go.mod").read_text())[1]
module = json.loads(subprocess.check_output(
    ["go", "-C", "go", "mod", "download", "-json", "go.temporal.io/api@"+version], text=True))
assert f"go.temporal.io/api {version} {module['Sum']}" in (go/"go.sum").read_text().splitlines()
pins = {"repo": git("."), "go": git(go), "publicGo": version, "publicRust": git(api)}
print(pins)
(out/"pins.json").write_text(json.dumps(pins, indent=2)+"\n")
source = (go/"temporal/server.go").read_text()
roles = {}
for label in ("Services", "DefaultServices"):
    block = re.search(r"(?m)^\s*"+label+r" = \[\]string\{([^}]+)", source)[1]
    roles[label] = re.findall(r"primitives\.(\w+)Service", block)
default = (server/"cli.rs").read_text()
role_rows = []
for role in roles["Services"]:
    slug = "internal-frontend" if role == "InternalFrontend" else role.lower()
    family = "frontend" if role == "InternalFrontend" else slug
    rust = server/f"services/{family}.rs"
    entry = locate(server/"services/mod.rs", "ServiceName::"+role+r"\b")
    role_rows.append((slug, role in roles["DefaultServices"], bool(re.search(
        r'default: &\["frontend"[^\n]*"'+slug+r'"', default)) if slug != 'frontend' else 'default: &["frontend"' in default,
        go/f"service/{family}/service.go", entry, rust if rust.exists() else "-",
        "feature + selector" if role == "Worker" else "entry" if entry != "-" else "review"))
write("roles", "role go_default rust_cli_default go_service rust_selector rust_service admission", role_rows)
assert len(role_rows) == 5 and all(Path(r[3]).exists() for r in role_rows)

chasm = {"ActivityService":"standalone", "ConcurrencyService":"concurrency",
         "WorkerService":"worker_group", "NamespaceReplicationService":"namespace_mutation",
         "SchedulerService":"scheduler", "NexusOperationService":"nexus"}
front = {"WorkflowService":"workflow_handler", "OperatorService":"operator", "AdminService":"admin_handler"}
protos = sorted((go/"proto/internal").rglob("*.proto")) + sorted((go/"chasm/lib").rglob("*.proto")) + sorted((api/"temporal/api").rglob("*.proto"))
evidence = {}
ledger = memory/"history-rpc-inventory.md"
for line in ledger.read_text().splitlines():
    m = re.fullmatch(r"(\w+) (.+?) (\d{11}|—) (\d{11}|—)",line)
    if m:
        evidence["HistoryService",m[1]] = f"{ledger} {m[2]} {m[3]} {m[4]}"
# Explicitly reviewed historical reports. No green run is inferred from source.
limited = set("""DescribeDeployment GetCurrentDeployment GetDeploymentReachability
SetCurrentDeployment ListDeployments FetchWorkerConfig UpdateWorkerConfig
TriggerWorkflowRule ResendReplicationTasks""".split())
evidence["HistoryService","IsActivityTaskValid"] = "history-activity-validity.md direct OK and errors 52120001500"
for service, method, run in [
    ("ActivityService","TerminateActivityExecution","52278145600"),
    ("NexusOperationService","TerminateNexusOperation","52278145600"),
    ("NexusOperationService","DeleteNexusOperation","52278145600"),
    ("SchedulerService","UpdateSchedule","52278187811/52278192097"),
    ("SchedulerService","ListScheduleMatchingTimes","52278187811/52278192097"),
    ("WorkerService","RecordHeartbeat","52278145539"),
    ("NamespaceReplicationService","TriggerNamespaceMutation","52278145379"),
]:
    evidence[service,method] = "history-seven-routes-212820d07.md paired fixture "+run
rpc_rows, regs, exclusions = [], [], []
for proto in protos:
    text = proto.read_text()
    for decl in re.finditer(r"(?m)^\s*service\s+(\w+)\s*\{", text):
        svc = decl[1]
        if svc == "TestService":
            exclusions.append((proto,svc,"test only"))
            continue
        block = text[decl.end():].split("\n}",1)[0]
        methods = re.findall(r"(?m)^\s*rpc\s+(\w+)\b", block)
        assert methods and len(set(methods)) == len(methods), proto
        declared = set(methods)
        if api in proto.parents:
            pb = Path(module["Dir"])/svc.lower()/"v1/service_grpc.pb.go"
            iface = pb.read_text().split("type "+svc+"Server interface {",1)[1].split("\n}",1)[0]
            declared = set(re.findall(r"(?m)^\s*([A-Z]\w*)\(",iface))
            assert declared, svc
        role = "frontend" if svc in front else "matching" if svc=="MatchingService" else "history"
        root = crates/f"temporal-{role}/src"
        handler = root/(front[svc]+".rs" if svc in front else "handler/"+chasm[svc]+".rs" if svc in chasm else "handler.rs")
        reg = proto.parents[2]/"library.go" if svc in chasm else go/f"service/{role}/service.go"
        go_reg = locate(reg, rf"Register{svc}Server\(|RegisterService\(.*{svc}_ServiceDesc")
        rust_reg = locate(server/f"services/{role}.rs", (svc+"Server" if svc!="HistoryService" else "Rpc")+r"::(?:new|from_arc)\(")
        go_dir = reg.parent
        if svc == "ConcurrencyService":
            go_dir /= "concurrency"
        prefix = svc.removesuffix("Service").lower()+"_" if svc in front else ""
        go_handlers = {}
        handlers = sorted(go_dir.glob(prefix+"*handler*.go"))
        if svc == "WorkflowService":
            handlers.extend(go/f"chasm/lib/{family}/frontend.go" for family in ("activity","nexusoperation"))
        if svc == "AdminService":
            handlers.append(go_dir/"admin_remote_cluster_namespace.go")
        for file in handlers:
            if "_test" in file.name or "mock" in file.name:
                continue
            for i, line in enumerate(file.read_text().splitlines(), 1):
                fn = re.match(r"func \(\w+ \*?\w+\) (\w+)\(",line)
                if fn:
                    go_handlers.setdefault(fn[1],f"{file}:{i}")
        code_text = handler.read_text()
        offsets = {}
        # Restrict matches to the service implementation or its invocation.
        start = re.search(r"impl\s+(?:\w+::)*"+svc+r"\s+for\s+",code_text)
        assert start, (svc,handler)
        for m in re.finditer(r"(?m)^\s*(?:async fn (\w+)\s*\(|(\w+):\s*\w+Request\s*=>|(\w+)\s+\w+Request\s+\w+Response\b)",code_text[start.start():]):
            name = next(g for g in m.groups() if g)
            key = norm(name)
            offsets.setdefault(key, (code_text.count("\n",0,start.start()+m.start()+len(m[0])-1)+1,
                                     "fn" if m[1] else "macro"))
        regs.append((role,svc,proto,go_reg,rust_reg,len(declared),len(methods)))
        for method in sorted(declared | set(methods)):
            line,kind = offsets.get(norm(method), (0,"unresolved"))
            ev = evidence.get((svc,method),"-")
            if svc in front:
                ev = ("frontend-go-limited.md paired rejection 52006668307" if method in limited
                      else "frontend-trace.md paired OK status 52010946047")
            if svc == "MatchingService":
                ev = "matching-trace.md paired status 51958033352"
            rpc_rows.append((svc,method,method in declared,method in methods,go_handlers.get(method,"-"),kind,
                             f"{handler}:{line}" if line else str(handler),ev))
        print(svc, len(declared), Counter(r[5] for r in rpc_rows if r[0]==svc),go_reg,rust_reg)
write("services","role service proto go_registration rust_registration go_rpcs rust_idl_rpcs",regs)
write("rpc","service rpc go rust_idl go_handler dispatch rust_source historical_evidence",rpc_rows)
write("excluded","proto service reason",exclusions)
assert {r[1] for r in regs} == set(front)|set(chasm)|{"HistoryService","MatchingService"}
assert all(r[3] != "-" and r[4] != "-" for r in regs)
assert len(set(r[:2] for r in rpc_rows)) == len(rpc_rows)

worker_dirs = {p.name for p in (go/"service/worker").iterdir() if p.is_dir()}
families = {"batcher":"batcher","common":"components","deletenamespace":"delete_namespace",
            "dlq":"dlq","dummy":"dummy","migration":"migration","parentclosepolicy":"parent_close",
            "replicator":"replicator","restorenamespace":"restore_namespace","scanner":"scanner",
            "scheduler":"scheduler","workerdeployment":"deployment"}
assert worker_dirs == set(families), worker_dirs ^ set(families)
slots = []
for path,i,line in hits(code(go/"service/worker","go"),r"\.Register(?:Workflow|Activity)(?:WithOptions)?\("):
    family = Path(path).parts[3]
    if family in families:
        rust = worker/(families[family]+".rs")
        assert rust.exists()
        binding = {
            "batcher":"components.rs", "dummy":"components.rs", "scheduler":"components.rs",
            "workerdeployment":"components.rs", "parentclosepolicy":"global/parent_registration.rs",
            "deletenamespace":"delete_namespace/guarded.rs", "migration":"global/migration.rs",
            "restorenamespace":"global.rs", "dlq":"global.rs", "scanner":"global.rs",
        }[family]
        if family == "scanner" and re.search("BuildId|scheduleinvariants|Executions",line):
            binding = "global/scanners.rs"
        assert (worker/binding).exists()
        slots.append((family,"workflow" if ".RegisterWorkflow" in line else "activity",path,i,line,rust,worker/binding))
write("worker-go","family kind path line call rust_family rust_registration_review",slots)
print("Worker calls",Counter(r[1] for r in slots))
assert sum(r[1]=="workflow" for r in slots)==28
paths = list(code(worker,"rs"))+list(code(server/"services/worker","rs"))+[server/"services/worker.rs"]
write("worker-rust","path line candidate",hits(paths,r"\b(?:register\w*|bind\w*|with_workflow\w*)\s*\(|TEMPORAL_WORKER_|feature = "))
write("worker-modules","path line module",hits([go/"service/worker/fx.go"],r"\.Module,"))
roots = [server]+[crates/f"temporal-{c}/src" for c in ("frontend","history","matching","worker","matching-cassandra","persistence","persistence-visibility","persistence-visibility-manager","chasm")]
files = [p for root in roots for p in code(root,"rs")]
markers = list(hits(files,r"\b(unimplemented!|todo!|NotPorted|unimplemented\b|unsupported\w*|not (?:yet )?(?:implemented|ported|supported|registered)|stub\b|placeholder\b)"))
write("review","path line candidate",markers)
print("review candidates",len(markers))
write("storage","path line candidate",hits([server/"startup/persistence.rs",crates/"temporal-matching-cassandra/src/factory.rs",crates/"temporal-persistence-visibility/src/factory.rs",crates/"temporal-persistence/src/sql/config.rs"],r"store|plugin|factory|dialect|support|postgres|mysql|sqlite|cassandra|elastic"))
write("go-review","path line candidate",hits(
    list(code(go/"service","go"))+list(code(go/"chasm/lib","go")),
    r"NewUnimplemented\(|codes\.Unimplemented|not (?:yet )?implemented|not supported"))
write("go-storage","path line candidate",hits(
    [go/"common/persistence/persistence_interface.go",go/"common/persistence/sql/sqlplugin/plugin_names.go",
     go/"common/persistence/visibility/store/visibility_store.go",go/"common/persistence/client/factory.go"],
    r"Store|Factory|Manager|Plugin|sql|cassandra|elastic"))
write("defaults","path line candidate",hits([server/"cli.rs",server/"services/mod.rs",server.parent/"Cargo.toml",go/"temporal/server.go"]+list(code(server/"services","rs")),r"ServiceName::|default:|DefaultServices|feature = |TEMPORAL_[A-Z_]+|worker-batch"))
# References are search leads only, even if the containing test passed.
refs = {}
for p in sorted(Path("evals").rglob("*.go*")):
    if not p.name.endswith((".go", ".go.inc")):
        continue
    for i,line in enumerate(p.read_text().splitlines(),1):
        if line.strip().startswith("//"):
            continue
        for m in re.findall(r"\.(\w+)\s*\(",line):
            refs.setdefault(m,[]).append(f"{p}:{i}")
write("test-leads","service rpc name_hits first_three_unverified",[(r[0],r[1],len(refs.get(r[1],[])),", ".join(refs.get(r[1],[])[:3])) for r in rpc_rows])
print("RPCs",len(rpc_rows),"historical references",sum(r[-1]!="-" for r in rpc_rows))

# Stable, diffable review sets. Do not turn evidence labels into pass counts.
for svc in sorted({r[0] for r in rpc_rows}):
    rows = [r for r in rpc_rows if r[0]==svc]
    print(svc,"missing Go locations",[r[1] for r in rows if r[4]=="-"],
          "IDL differences",[r[1] for r in rows if r[2]!=r[3]],
          "historical rows",sum(r[-1]!="-" for r in rows))
assert all(r[4]!="-" for r in rpc_rows), "Missing Go handler location"
assert sum("paired rejection" in r[-1] for r in rpc_rows)==9
assert len(rpc_rows)==342, "Review RPC inventory change"
assert all(r[5]!="unresolved" and r[2]==r[3] for r in rpc_rows), "Review dispatch or IDL drift"
