"""Refine the Actions core inventory without writing any shared ledger."""
import csv
import json
import os
from pathlib import Path
import re
import sys

if os.getenv("GITHUB_ACTIONS") != "true" or not __debug__:
    sys.exit("Use the Worker registration and normal build audit workflow")

source, out = map(Path, sys.argv[1:])
out.mkdir(exist_ok=True)
worker = Path("rust/crates/temporal-worker/src")
server = Path("rust/crates/temporal-server/src")
pins = json.loads((source / "pins.json").read_text())
assert pins["go"] == "6f1263af4e13f70502187053004d4680d582e043"
(out / "pins.json").write_text(json.dumps(pins, indent=2, sort_keys=True) + "\n")


def rows(name):
    with (source / (name + ".tsv")).open() as f:
        return list(csv.DictReader(f, delimiter="\t"))


def write(name, header, data):
    with (out / (name + ".tsv")).open("w") as f:
        writer = csv.writer(f, delimiter="\t", lineterminator="\n")
        writer.writerow(header.split())
        writer.writerows(sorted(data))


def ref(path, token):
    for i, line in enumerate(path.read_text().splitlines(), 1):
        if token in line and not line.strip().startswith("//"):
            return f"{path}:{i}"
    raise ValueError((path, token))


def evidence(name):
    path = Path("doc/memory") / (name + ".md")
    assert path.is_file(), path
    return path


# Exact pin and byte comparison of worker-go.tsv in CI make line keys stable.
# Each rule supplies both the Rust declaration and a reviewed binding anchor.
rules = {}


def bind(family, lines, declaration, binding, anchor):
    for line in lines:
        key = family, line
        assert key not in rules
        rules[key] = declaration, ref(worker / (binding + ".rs"), anchor)


bind("batcher", [107, 109, 110], "batcher", "components", "batcher::register(")
bind("dummy", [27], "dummy", "components", "dummy::register(")
bind("scheduler", [135], "scheduler/workflow", "components", "scheduler::register_workflow(")
bind("scheduler", [138], "", "components", "scheduler::register_activities(")
bind("workerdeployment", [139, 147], "deployment", "components", "workflow::register_scoped(")
bind("workerdeployment", [153, 159], "", "components", "workflow::register_routing(")
bind("dlq", [452], "dlq", "global", "dlq::register_workflow(")
bind("dlq", [463, 466, 469], "", "global", "dlq::register_activities(")
bind("parentclosepolicy", [76], "parent_close", "global/parent_registration", "parent_close::register_workflow(")
bind("parentclosepolicy", [77], "", "global/parent_registration", "parent_close::register_activity_with_forwarding(")
bind("restorenamespace", [55, 63, 64], "restore_namespace", "global", "restore_namespace::register(")
for line, declaration, anchor in [
    (89, "guarded", "registry.workflow(PARENT,"),
    (92, "contract", "registry.workflow(RECLAIM_WORKFLOW,"),
    (95, "reclaim", "registry.workflow(reclaim::DELETE_EXECUTIONS,"),
]:
    bind("deletenamespace", [line], "delete_namespace/" + declaration, "delete_namespace/guarded", anchor)
bind("deletenamespace", [90, 93, 96, 105, 106], "", "delete_namespace/guarded", "pub fn register(")
for lines, declaration, anchor in [
    ([92], "migration", "register_catchup(default)"),
    ([93], "migration/classic", "classic::register(default)"),
    ([94], "migration/classic", "classic::register_v2(default)"),
    ([95, 96], "migration/handover", "handover::register(default)"),
    ([97], "migration/user_data", "user_data::register_classic(default)"),
    ([119], "migration/sharded/parent", "sharded::parent::register("),
    ([122], "migration/sharded", "sharded::register("),
    ([125], "migration/user_data", "user_data::register_sharded("),
    ([106], "", "self.activity(registry, name,"),
    ([128, 157], "", 'self.activity(registry, &format!("Sharded'),
]:
    bind("migration", lines, declaration, "global/migration", anchor)
bind("scanner", [275], "scanner", "global", "scanner::register_workflow(")
bind("scanner", [278], "", "global", "scanner::register_activities(")
bind("scanner", [276, 279], "scanner/history", "global", "scanner::history::register_configured(")
bind("scanner", [277], "scanner/executions", "global/scanners", "executions::register_workflow(")
bind("scanner", [210], "scanner/family", "global/scanners", "family::register_build_id(")
bind("scanner", [236, 249, 262], "scanner/family", "global/scanners", "family::register_invariant(")
bind("scanner", [211, 237, 250, 263, 280], "", "global/scanners", "registry.activity(spec.activity,")

# Admission describes the widest reviewed registration set, never provider fidelity.
profiles = {
    "batcher": (1, "scoped", "worker-batch-public-cancel", "namespace batch flag"),
    "scheduler": (1, "scoped", "worker-schedule-live", "namespace scheduler flag"),
    "dummy": (3, "scoped", "core-parity", "untested standalone mixed sentinel"),
    "workerdeployment": (1, "eval-only", "worker-deployment-live-queues", "partial routing and deletion providers"),
    "dlq": (1, "eval-only", "worker-global-live", "global default and DLQ queues"),
    "parentclosepolicy": (1, "eval-only", "worker-parent-hosts", "enabled parent queue and forwarding"),
    "migration": (2, "eval-only", "worker-global-registration", "injected full providers, read modes omit workflows"),
    "restorenamespace": (2, "eval-only", "worker-restore-startup", "explicit target or discovery"),
    "deletenamespace": (2, "eval-only", "worker-delete-family-go-history", "mock family, metadata alone insufficient"),
    "scanner": (2, "eval-only", "worker-scanner-registration", "per-scan providers, repair untested as a group"),
}


def workflow_name(path, line):
    # Resolve the Name option in the actual Go call, including multiline options.
    block = "\n".join(path.read_text().splitlines()[line-1:line+2]).split("})", 1)[0]
    symbol = re.search(r"\bName:\s*([\w.]+)", block)[1].split(".")
    package = path.parent.joinpath(*symbol[:-1])
    pattern = re.compile(r'^\s*' + symbol[-1] + r'\s*=\s*"([^"]+)"', re.M)
    matches = [(p, m[1]) for p in sorted(package.glob("*.go"))
               if not p.name.endswith("_test.go") for m in pattern.finditer(p.read_text())]
    assert len(matches) == 1, (symbol, matches)
    p, name = matches[0]
    return name, ref(p, '"' + name + '"')


slots, names = [], set()
for row in rows("worker-go"):
    family, line = row["family"], int(row["line"])
    priority, admission, note, limit = profiles[family]
    declaration, binding = rules.pop((family, line))
    path = Path(row["path"])
    assert path.read_text().splitlines()[line-1].strip() == row["call"]
    name = go_name = rust_name = "-"
    if row["kind"] == "workflow":
        name, go_name = workflow_name(path, line)
        assert name not in names
        names.add(name)
        rust_name = ref(worker / (declaration + ".rs"), '"' + name + '"')
    slots.append((priority, family, row["kind"], admission, name, f"{path}:{line}",
                  go_name, rust_name, binding, evidence(note), limit, row["call"]))
assert not rules and len(names) == 28 and len(slots) == 53
write("worker", "priority family kind admission wire_name go_call go_name rust_name rust_binding historical_note limit expression", slots)

# A single RegisterActivity(struct) conceals the legacy ramp handler. Expand
# both deployment receivers and keep incompatible fixture registries distinct.
deployment = worker / "deployment/workflow"
routes = {
    "activities": ("routing / deletion", "RegisterWorkerInVersion SyncWorkerDeploymentVersion DeleteWorkerDeploymentVersion DeleteWorkerControllerInstance"),
    "propagation": ("routing", "SyncDeploymentVersionUserData SyncDeploymentVersionUserDataFromWorkerDeployment CheckWorkerDeploymentUserDataPropagation CheckUnversionedRampUserDataPropagation"),
    "reads": ("discovery", "DescribeVersionFromWorkerDeployment IsVersionMissingTaskQueues"),
    "pollers": ("deletion", "CheckIfTaskQueuesHavePollers"),
    "creation": ("version start", "StartWorkerDeploymentVersionWorkflow"),
    "version/compute": ("controller query", "DescribeWorkerControllerInstanceStatus"),
    "provision": ("provision / SDK scaling", "UpdateWorkerControllerInstance UpdateWorkerControllerInstanceFromDeployment DeleteWorkerControllerInstanceFromDeployment"),
    "legacy_ramp": ("legacy-ramp-eval", "SyncUnversionedRamp"),
}
sites = {name: (scope, deployment / (file + ".rs"))
         for file, (scope, methods) in routes.items() for name in methods.split()}
sites["GetVersionDrainageStatus"] = ("deletion", worker / "components/deployment.rs")
sites["StartWorkerDeploymentWorkflow"] = ("mock start", worker / "components/deployment.rs")
methods = []
for path in sorted(Path("go/service/worker/workerdeployment").glob("*.go")):
    if path.name.endswith("_test.go"):
        continue
    for i, line in enumerate(path.read_text().splitlines(), 1):
        match = re.match(r"func \(\w+ \*(VersionActivities|Activities)\) ([A-Z]\w*)\(", line)
        if match:
            receiver, name = match.groups()
            scope, rust = sites.pop(name)
            methods.append((receiver, name, f"{path}:{i}", "eval-only", scope, ref(rust, '"' + name + '"')))
assert not sites and len(methods) == 19
write("deployment", "receiver activity go_method admission provider rust_name", methods)

services = server / "services"
implemented = (services / "mod.rs").read_text().split("pub const IMPLEMENTED:", 1)[1].split("];", 1)[0]
enabled = set(re.findall(r"ServiceName::(\w+)", implemented))
assert enabled == {"Frontend", "InternalFrontend", "History", "Matching"}
ref(server / "cli.rs", "crate::services::worker::is_enabled(env)")
ref(services / "worker.rs", 'pub use isolated::{build, is_enabled}')
ref(services / "worker/isolated.rs", "scanner_target::isolated_endpoint")
assert not re.search(r"(?m)^default\s*=", (server.parent / "Cargo.toml").read_text())
notes = {"frontend": "frontend-trace", "internal-frontend": "m3-internal-frontend",
         "history": "history-rpc-inventory", "matching": "matching-trace", "worker": "worker-isolated-startup"}
roles = []
for role in rows("roles"):
    slug = role["role"]
    ordinary = slug.title().replace("-", "") in enabled
    assert ordinary == (slug != "worker")
    roles.append((slug, role["go_default"], role["rust_cli_default"],
                  "production-enabled" if ordinary else "scoped", role["go_service"],
                  role["rust_selector"], role["rust_service"], evidence(notes.pop(slug))))
assert not notes
write("roles", "role go_default rust_default normal_build go_service rust_selector rust_service historical_note", roles)
history = Path("rust/crates/temporal-history/src/handler.rs")
frontend = services / "frontend/production.rs"
gaps = [
    (0, "worker", "scoped", "no stock admission", server / "cli.rs", "crate::services::worker::is_enabled(env)", "worker-isolated-startup"),
    (0, "worker", "untested", "complete shared default queue", worker / "global.rs", "fn queues(", "worker-global-provider-gaps"),
    (1, "frontend", "stubbed", "namespace replication delegate", frontend, "impl NamespaceReplicationService for Unsupported", "core-parity"),
    (1, "internal-frontend", "stubbed", "same empty CHASM mapper", frontend, "impl ChasmRegistry for Unsupported", "core-parity"),
    (1, "history", "stubbed", "remote executor lookup", history, "executor for remote method", "history-rpc-inventory"),
    (1, "history", "stubbed", "CancelNexusOperation after validation", history, "NOT_IMPLEMENTED", "history-rpc-inventory"),
    (1, "matching", "untested", "unrestricted mixed partition ownership", services / "matching.rs", "pub async fn build(", "matching-parity"),
    (2, "worker", "eval-only", "controller validation on private queue", worker / "components/controller.rs", "workflow::validation::register(", "worker-controller-validation"),
    (2, "worker", "untested", "live provider lifecycle", worker / "deployment/workflow/controller.rs", "pub fn register_test_controller(", "worker-controller-aws-lifecycle"),
]
write("boundaries", "priority role status scope rust_source historical_note",
      [(p, role, status, scope, ref(path, anchor), evidence(note))
       for p, role, status, scope, path, anchor, note in gaps])

# The external component is outside the go/service/worker denominator.
module = Path(os.environ["WCI"])
assert module.name.endswith("@v0.0.0-20261113173819-782664acf475")
external = []
for path in sorted((module / "wci/workercomponent").rglob("*.go")):
    if not path.name.endswith("_test.go"):
        for i, line in enumerate(path.read_text().splitlines(), 1):
            if re.search(r"\bRegister(Workflow|Activit)", line) and not line.strip().startswith("//"):
                external.append((path.relative_to(module), i, line.strip()))
assert external
write("controller", "module_path line registration", external)
print("Verified five role selectors, 28 workflow names and 25 activity call sites")
