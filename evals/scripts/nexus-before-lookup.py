"""Actions-only barrier before the classic workflow Nexus endpoint lookup."""
import json
import os
from pathlib import Path
import sys

assert os.environ["GITHUB_ACTIONS"] == os.environ["REAPPLY_NEXUS_POLICY"] == "true"
root = Path(os.environ["RESULTS"]).resolve()
hold = json.dumps(str(root / "lookup.hold"))
seen = json.dumps(str(root / "lookup.seen"))
if sys.argv[1] == "go":
    src = Path("go/service/history/hsm/nexusoperations/executors.go").resolve()
    code = src.read_text().replace('import (', 'import (\n"os"', 1)
    anchor = "endpoint, err = e.lookupEndpoint("
    assert code.count(anchor) == 2
    dst = root / "executors.go"
    dst.write_text(code.replace(anchor, f"""
        if _, statErr := os.Stat({hold}); statErr == nil {{
            _ = os.WriteFile({seen}, nil, 0600)
            for i := 0; i < 500; i++ {{
                if _, err := os.Stat({hold}); err != nil {{ break }}
                time.Sleep(10*time.Millisecond)
            }}
        }}
        """ + anchor))
    (root / "nexus-overlay.json").write_text(json.dumps({"Replace": {str(src): str(dst)}}))
else:
    src = Path("crates/temporal-server/src/services/history/nexus_cancel.rs")
    code = src.read_text()
    anchor = "let entry = match endpoints.get_nexus_endpoint("
    assert code.count(anchor) == 1
    src.write_text(code.replace(anchor, f"""
        if workflow && std::path::Path::new({hold}).exists() {{
            let _ = std::fs::write({seen}, b"");
            for _ in 0..500 {{
                if !std::path::Path::new({hold}).exists() {{ break; }}
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }}
        }}
        """ + anchor))
