"""Runner-only fault at the History client boundary, before receiver mutation."""
from pathlib import Path


def replace(path, before, after):
    text = path.read_text()
    if text.count(before) != 1:
        raise RuntimeError(f"unexpected callback implementation in {path}")
    path.write_text(text.replace(before, after))


go = Path('go/chasm/lib/callback/invocable_internal.go')
replace(go, 'import (', '''import (
    "bytes"
    "google.golang.org/grpc/codes"
    "google.golang.org/grpc/status"''')
rpc = '_, err = h.historyClient.CompleteNexusOperationChasm(ctx, request)'
replace(go, rpc, '''if c.attempt == 0 && bytes.HasPrefix(request.GetSuccess().GetData(), []byte("retry-success-")) {
        err = status.Error(codes.Unavailable, "eval scheduler first delivery")
    } else {
        ''' + rpc + '\n    }')

rust = Path('rust/crates/temporal-server/src/services/history/callback.rs')
rpc = '''self
                .history
                .complete_nexus_operation_chasm(tonic::Request::new(*request))
                .await'''
replace(rust, rpc, '''if invocation.attempt == 0 && invocation.result.as_ref()
                .is_some_and(|p| p.data.starts_with(b"retry-success-")) {
                Err(tonic::Status::unavailable("eval scheduler first delivery"))
            } else {
                ''' + rpc + '\n            }')
