"""Compare Go API declarations with production Rust frontend dispatch. Run in Actions."""
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[2]
FRONTEND = ROOT / "rust/crates/temporal-frontend/src"
SERVER = ROOT / "rust/crates/temporal-server/src/services/frontend.rs"
API = ROOT / "rust/third_party/temporal-api/temporal/api"
ADMIN = ROOT / "go/proto/internal/temporal/server/api/adminservice/v1/service.proto"


def inventory():
    startup = SERVER.read_text()
    for service, proto, source in [
        ("Workflow", API / "workflowservice/v1/service.proto", FRONTEND / "workflow_handler.rs"),
        ("Admin", ADMIN, FRONTEND / "admin_handler.rs"),
        ("Operator", API / "operatorservice/v1/service.proto", FRONTEND / "operator.rs"),
    ]:
        methods = re.findall(r"^\s*rpc\s+(\w+)", proto.read_text(), re.M)
        if not methods or len(set(methods)) != len(methods):
            raise ValueError(f"invalid RPC declarations in {proto}")
        registered = f"{service}ServiceServer::new(" in startup
        code = source.read_text() if source.exists() else ""
        if service != "Operator":
            block = code.rsplit("handlers! {", 1)[1].split("}", 1)[0]
            handlers = re.findall(r":\s*(\w+)Request\s*=>", block)
            trait = code.split(f"::{service}Service for {service}Handler {{", 1)[1].split("$(async fn", 1)[0]
            handlers.extend(re.findall(
                r"async\s+fn\s+\w+\s*\(\s*&self,\s*\w+:\s*Request<tonic::Streaming<(\w+)Request>>",
                trait,
            ))
        else:
            # Count explicit trait methods only. Generated interceptors implement
            # every method, including methods that delegate to tonic defaults.
            handlers = re.findall(r"async\s+fn\s+\w+\s*\(\s*&self,\s*\w+:\s*Request<(\w+)Request>", code)
        # Rust names have no abbreviations in capitals, such as GetDlqTasks for GetDLQTasks.
        handlers = {handler.lower() for handler in handlers}
        if registered and not handlers or handlers - {method.lower() for method in methods}:
            raise ValueError(f"unexpected {service} dispatch declarations: {handlers}")
        for method in methods:
            status = "handler" if method.lower() in handlers else "tonic-default"
            yield service + "Service", method, status if registered else "unregistered"


if __name__ == "__main__":
    rows = list(inventory())
    print("service\trpc\tdispatch")
    for row in rows:
        print(*row, sep="\t")
    for service in sorted({row[0] for row in rows}):
        statuses = [status for name, _, status in rows if name == service]
        print(f"{service}: {statuses.count('handler')}/{len(statuses)} explicit handlers", file=sys.stderr)
