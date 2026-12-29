"""Observe only the pinned sender's direct HTTPS responses, without recording tokens."""
import json
import os
import pathlib
import sys

directory = pathlib.Path(sys.argv[1])
source = pathlib.Path("common/nexus/nexusrpc/completion.go").resolve()
code = source.read_text()
anchor = "response, err := c.httpCaller(httpReq)"
if code.count(anchor) != 1:
    raise RuntimeError("unexpected pinned completion client")
observed = directory / "completion.go"
observed.write_text(code.replace("import (", 'import (\n\t"fmt"\n\t"os"', 1).replace(anchor, anchor + r'''
    if file, openErr := os.OpenFile(os.Getenv("RESPONSE_FILE"), os.O_APPEND|os.O_WRONLY, 0600); openErr == nil {
        if err == nil && response.TLS != nil && len(response.TLS.VerifiedChains) > 0 && httpReq.URL.Host == "127.0.0.1:7243" {
            fmt.Fprintf(file, "%d retryHeaders=%d\n", response.StatusCode, len(response.Header.Values("Nexus-Request-Retryable")))
        } else {
            fmt.Fprintln(file, "transport failure")
        }
        file.Close()
    }'''))
if os.environ.get("NEXUS_LOST_ACK") == "true":
    observed.write_text(observed.read_text().replace("127.0.0.1:7243", "127.0.0.1:17443"))
(directory / "sender.json").write_text(json.dumps({"Replace": {str(source): str(observed)}}))
