"""Check M5 Matching client traces for the isolated Nexus comparison."""
from collections import Counter
import json
import os
from pathlib import Path

results = Path(os.environ['RESULTS'])
prefix = '/temporal.server.api.matchingservice.v1.MatchingService/'
expected = {
    'CreateNexusEndpoint': {'OK': 2, 'AlreadyExists': 2},
    'UpdateNexusEndpoint': {'OK': 1, 'FailedPrecondition': 1},
    'DeleteNexusEndpoint': {'OK': 2, 'NotFound': 2},
    'DispatchNexusTask': {'OK': 4},
    'RespondNexusTaskCompleted': {'OK': 2, 'NotFound': 3},
    'RespondNexusTaskFailed': {'OK': 1, 'NotFound': 1},
    'ListNexusEndpoints': {'OK': 4, 'InvalidArgument': 1, 'FailedPrecondition': 1},
    'PollNexusTaskQueue': {'OK': 5},
}
iterations = int(os.environ['ITERATIONS'])
assert iterations > 0
traces = []
for label in ['baseline', 'rust_matching']:
    run = json.loads((results / (label + '.json')).read_text())
    assert run['status'] == 'passed' and run['commit'] == os.environ['GITHUB_SHA']
    counts = Counter()
    for line in (results / 'trace' / label / 'calls.tsv').read_text().splitlines():
        window, caller, path, code = line.split('\t')
        assert (window, caller) == ('matching_nexus', 'evals') and path.startswith(prefix)
        counts[path.removeprefix(prefix), code] += 1
    canceled = counts.pop(('CancelOutstandingPoll', 'OK'), 0)
    assert canceled >= iterations, (label, canceled)
    want = Counter({(rpc, code): count * iterations for rpc, statuses in expected.items()
                    for code, count in statuses.items()})
    assert counts == want, (label, counts - want, want - counts)
    counts['CancelOutstandingPoll', 'OK'] = canceled
    traces.append(counts)

with (results / 'trace' / 'comparison.tsv').open('w') as output:
    print('rpc\twindow\tcaller\tstatus\tgo\trust', file=output)
    for rpc, code in sorted(traces[0]):
        row = (rpc, 'matching_nexus', 'evals', code, *(trace[rpc, code] for trace in traces))
        print(*row, sep='\t', file=output)
        print(*row, sep='\t')
