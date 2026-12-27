"""Install measurement hooks only for the standalone disposable propagation control."""
import os
from pathlib import Path

if os.environ.get('GITHUB_ACTIONS') != 'true':
    raise SystemExit('requires Actions')


def replace(path, anchor, replacement):
    p = Path(path)
    source = p.read_text()
    if source.count(anchor) != 1:
        raise SystemExit(f'unexpected measurement site in {path}: {anchor}')
    p.write_text(source.replace(anchor, replacement))


anchor = 'metrics.TotalNamespaces.With(r.metricsHandler).Record(float64(totalNamespaceCount))'
replace('go/common/namespace/nsregistry/registry.go', anchor, '''
    for _, entry := range stateChanged {
        if entry.FailoverVersion("") == 2 {
            println("M5_CACHE go", entry.Name().String(), r.refreshInterval().Milliseconds(), time.Now().UnixNano())
        }
    }
''' + anchor)
anchor = 'TOTAL_NAMESPACES.with(&self.metrics).record(count as f64);'
replace('rust/crates/temporal-namespace/src/registry.rs', anchor,
        Path('rust/evals/activity-cache.rs').read_text() + anchor)

harness = Path('evals/cmd/evals/activity_failover.go')
source = harness.read_text()
start = source.index('fmt.Printf("promotion requested')
end = source.index('verify := func(', start)
replace(harness, source[start:end], Path('evals/scripts/activity-propagation.go.txt').read_text())
anchor = 'if _, err := standby.workflow.RespondActivityTaskCompleted(ctx, resume); err != nil {'
replace(harness, anchor, '''mark("write_send")
    _, writeErr := standby.workflow.RespondActivityTaskCompleted(ctx, resume)
    mark("write_return_" + status.Code(writeErr).String())
    if err := writeErr; err != nil {''')

# Launch standby Go History alone just like Rust so that its registry can be
# identified independently of the Matching and Worker registries in peers.log.
replace('evals/cmd/evals/global_restore.go', 'if isolateHistory && service == "history" && mode == "go" {',
        'if (isolateHistory || offset != 0) && service == "history" && mode == "go" {')
