"""Pin only private test queue writes to a child, without changing any timeout."""
import json
from pathlib import Path
import sys

out = Path(sys.argv[1])
source = Path("client/matching/loadbalancer.go").resolve()
text = source.read_text()
needle = "if n, ok := testhooks.Get(lb.testHooks, testhooks.MatchingLBForceWritePartition,"
assert text.count(needle) == 1 and '"strings"' not in text
patched = out / source.name
patched.write_text(text.replace('import (', 'import (\n\t"strings"', 1).replace(
    needle, '''if strings.HasPrefix(taskQueue.Name(), "expiryforward") {
        return taskQueue.NormalPartition(1), 0
    }
    ''' + needle))
(out / "matching-expiry-route.json").write_text(json.dumps({"Replace": {str(source): str(patched)}}))
