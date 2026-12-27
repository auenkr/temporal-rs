import json
import os
from pathlib import Path
import sys

root = Path(__file__).resolve().parents[2]
tmp = Path(sys.argv[1])
if os.environ.get('GITHUB_ACTIONS') != 'true' or tmp != Path(os.environ['RUNNER_TEMP']):
    raise SystemExit('disposable Actions checkout required')


def replace(text, old, new):
    if text.count(old) != 1:
        raise SystemExit(f'expected one injection point: {old}')
    return text.replace(old, new)


source = root / 'go/service/worker/workerdeployment/client.go'
text = replace(source.read_text(), 'import (', '''import (
    "os"
    "google.golang.org/grpc"
    "google.golang.org/grpc/credentials/insecure"''')
text = replace(text, '_, err := d.historyClient.SignalWorkflowExecution(ctx, signalRequest)', '''
    transport := d.historyClient
    if dir := os.Getenv("HISTORY_FAULT_DIR"); dir != "" && workflowID == "temporal-sys-worker-deployment-version:fleet:member" {
        address, err := os.ReadFile(dir + "/address")
        if err != nil { panic(err) }
        conn, err := grpc.NewClient(string(address), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDisableRetry())
        if err != nil { panic(err) }
        defer conn.Close()
        transport = historyservice.NewHistoryServiceClient(conn)
        defer func() {
            result := "ok"
            if retErr != nil { result = "error" }
            file, err := os.OpenFile(dir + "/sender.txt", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
            if err != nil { panic(err) }
            defer file.Close()
            if _, err := fmt.Fprintln(file, revisionNumber, result); err != nil { panic(err) }
        }()
    }
    _, err := transport.SignalWorkflowExecution(ctx, signalRequest)''')
dest = tmp / 'reactivation-client.go'
dest.write_text(text)
overlay = tmp / 'history.json'
mapping = json.loads(overlay.read_text())
mapping['Replace'][str(source)] = str(dest)
overlay.write_text(json.dumps(mapping))

rust = root / 'rust/crates/temporal-history/src/engine/reset_versions.rs'
text = replace(rust.read_text(), '''match history
                .signal_workflow_execution(Request::new(request))
                .await
            {''', '''let fault = fault_directory(&key.1);
            let result = match &fault {
                Some(dir) => fault_signal(dir, request).await,
                None => history.signal_workflow_execution(Request::new(request)).await,
            };
            let success = result.is_ok();
            match result {''')
text = replace(text, '        });\n    }\n}', '''            if let Some(dir) = fault {
                fault_receipt(&dir, revision, success);
            }
        });
    }
}''')
rust.write_text(text + '\n' + (root / 'rust/evals/history_options_transport.rs').read_text())
