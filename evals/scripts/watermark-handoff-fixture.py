"""Inject a local status client into Worker builds in a disposable Actions checkout."""
import os
from pathlib import Path

if os.environ.get("GITHUB_ACTIONS") != "true":
    raise SystemExit("Actions only")


def replace(path, needle, replacement):
    text = path.read_text()
    if text.count(needle) != 1:
        raise SystemExit(f"unexpected Worker source in {path}")
    path.write_text(text.replace(needle, replacement))


go = Path("go/service/worker/migration/activities.go")
replace(go, "import (", '''import (
    "os"
    "google.golang.org/grpc"
    "google.golang.org/grpc/credentials/insecure"''')
call = "resp, err := a.HistoryClient.GetReplicationStatus(ctx, &historyservice.GetReplicationStatusRequest{})"
replace(go, call, '''reader := historyservice.HistoryServiceClient(a.HistoryClient)
    if os.Getenv("EVALS_WATERMARK_HANDOFF") == "1" {
        conn, err := grpc.NewClient("127.0.0.1:18264", grpc.WithTransportCredentials(insecure.NewCredentials()))
        if err != nil { return nil, err }
        defer conn.Close()
        reader = historyservice.NewHistoryServiceClient(conn)
    }
    resp, err := reader.GetReplicationStatus(ctx, &historyservice.GetReplicationStatusRequest{})''')

rust = Path("rust/crates/temporal-server/src/services/worker.rs")
replace(rust, "global.with_migration_watermarks(&scope, shared.clients.history())?", '''{
    let mut reader: Arc<dyn watermark_fixture::HistoryService> = shared.clients.history();
    if std::env::var("EVALS_WATERMARK_HANDOFF").as_deref() == Ok("1") {
        let endpoint = tonic::transport::Endpoint::from_static("http://127.0.0.1:18264");
        reader = Arc::new(watermark_fixture::StatusReader(watermark_fixture::HistoryServiceClient::new(endpoint.connect_lazy())));
    }
    global.with_migration_watermarks(&scope, reader)?
}''')
source = (rust.parent / "worker/migration_fixture.rs").read_text()
adapter = source[source.index("use temporal_proto::temporal::server::api::historyservice::v1::{"):]
adapter = adapter.replace("struct StatusReader(HistoryServiceClient", "pub(super) struct StatusReader(pub(super) HistoryServiceClient")
adapter = adapter.replace("use temporal_proto::", "pub(super) use temporal_proto::")
with rust.open("a") as out:
    out.write("\nmod watermark_fixture {\n" + adapter + "\n}\n")
