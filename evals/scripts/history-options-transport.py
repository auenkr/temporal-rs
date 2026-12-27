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
text = replace(source.read_text(), 'import (', 'import (\n    "os"')
text = replace(text, '_, err := d.historyClient.SignalWorkflowExecution(ctx, signalRequest)', '''
    if dir := os.Getenv("HISTORY_FAULT_DIR"); dir != "" && workflowID == "temporal-sys-worker-deployment-version:fleet:member" {
        if revisionNumber == 23 {
            var cancel context.CancelFunc
            ctx, cancel = context.WithTimeout(ctx, 750*time.Millisecond)
            defer cancel()
        }
        if revisionNumber == 24 {
            var cancel context.CancelFunc
            ctx, cancel = context.WithCancel(ctx)
            defer cancel()
            timer := time.AfterFunc(750*time.Millisecond, cancel)
            defer timer.Stop()
        }
        defer func() {
            result := "OK"
            if retErr != nil {
                result = serviceerror.ToStatus(retErr).Code().String()
                if errors.Is(retErr, context.DeadlineExceeded) { result = "DeadlineExceeded" }
                if errors.Is(retErr, context.Canceled) { result = "Canceled" }
                if revisionNumber == 24 && ctx.Err() == context.Canceled && result == "Canceled" {
                    result = "CallerCanceled"
                }
            }
            file, err := os.OpenFile(dir + "/sender.txt", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
            if err != nil { panic(err) }
            defer file.Close()
            if _, err := fmt.Fprintln(file, revisionNumber, result); err != nil { panic(err) }
        }()
    }
    _, err := d.historyClient.SignalWorkflowExecution(ctx, signalRequest)''')
dest = tmp / 'reactivation-client.go'
dest.write_text(text)
overlay = tmp / 'history.json'
mapping = json.loads(overlay.read_text())
mapping['Replace'][str(source)] = str(dest)
source = root / 'go/client/history/client_gen.go'
text = replace(source.read_text(), 'import (', 'import (\n    "os"')
send = 'response, err = client.SignalWorkflowExecution(ctx, request, opts...)'
text = replace(text, send, '''if dir := os.Getenv("HISTORY_FAULT_DIR"); dir != "" && request.GetSignalRequest().GetWorkflowExecution().GetWorkflowId() == "temporal-sys-worker-deployment-version:fleet:member" {
            address, err := os.ReadFile(dir + "/address")
            if err != nil { panic(err) }
            client = c.connections.getOrCreateClientConn(rpcAddress(address)).grpcClient
        }
        ''' + send)
dest = tmp / 'routed-history.go'
dest.write_text(text)
mapping['Replace'][str(source)] = str(dest)
overlay.write_text(json.dumps(mapping))

rust = root / 'rust/crates/temporal-history/src/engine/reset_versions.rs'
text = replace(rust.read_text(), '''match history
                .signal_workflow_execution(Request::new(request))
                .await
            {''', '''let fault = fault_directory(&key.1);
            let mut request = Request::new(request);
            if fault.is_some() && revision == 23 {
                request.set_timeout(std::time::Duration::from_millis(750));
            }
            let send = history.signal_workflow_execution(request);
            let result = if let Some(dir) = &fault && revision == 24 {
                match tokio::time::timeout(std::time::Duration::from_millis(750), send).await {
                    Ok(result) => result,
                    Err(_) => {
                        fault_receipt(dir, revision, "CallerCanceled");
                        return;
                    }
                }
            } else {
                send.await
            };
            let outcome = fault_outcome(&result);
            match result {''')
text = replace(text, '        });\n    }\n}', '''            if let Some(dir) = fault {
                fault_receipt(&dir, revision, outcome);
            }
        });
    }
}''')
rust.write_text(text + '\n' + (root / 'rust/evals/history_options_transport.rs').read_text())

rust = root / 'rust/crates/temporal-client/src/history.rs'
send = 'unary(&connection, method, call, timeout).await'
route = (root / 'rust/evals/history_options_route.rs').read_text()
text = replace(rust.read_text(), send, '''let connection = match fault_address(call.message.as_ref()) {
                    Some(address) => self.redirector.pool.get(&address)?,
                    None => connection,
                };
                ''' + send)
rust.write_text(text + '\n' + route)
