"""Compare explicit Rust handlers with the pinned public gRPC descriptors."""
from pathlib import Path
import re
import sys

root = Path(__file__).resolve().parents[2]
frontend = root / "rust/crates/temporal-frontend/src"
server = (root / "rust/crates/temporal-server/src/services/frontend.rs").read_text()
go = (root / "go/service/frontend/service.go").read_text()
expected = {}
for line in sys.stdin:
    path, kind = line.split()
    _, service, method = path.split("/")
    expected.setdefault(service.split(".")[-1], set()).add((method.lower(), kind))

for service, file in (("WorkflowService", "workflow_handler.rs"),
                      ("AdminService", "admin_handler.rs"),
                      ("OperatorService", "operator.rs")):
    text = (frontend / file).read_text()
    if service == "OperatorService":
        block = text.split("impl OperatorService for Operator {")[1].split("\n}")[0]
        methods = re.findall(r"async fn (\w+)\(", block)
    else:
        block = text.split("handlers! {")[1].split("\n}")[0]
        methods = re.findall(r"^    (\w+):", block, re.M)
    actual = {(name.replace("_", ""), "unary") for name in methods}
    streams = re.findall(r"async fn (\w+)\(\s*&self,\s*request: Request<tonic::Streaming<", text)
    actual.update((name.replace("_", ""), "stream") for name in streams)
    if (f"Register{service}Server(" not in go or f"{service}Server::new(" not in server
            or actual != expected[service]):
        sys.exit(f"{service} registration mismatch, missing {expected[service]-actual}, extra {actual-expected[service]}")
    print(f"{service} explicit registrations {len(actual)} including {len(streams)} streams")
