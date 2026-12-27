# Isolated all-Go public oversized-payload control

The verification branch extends `beb6a9584179884dd7e34a50952701c9f10235c9`
without changing probes or Rust. `history-activity-public-go-baseline.yml`
checks the Go submodule at `6f1263af4e13f70502187053004d4680d582e043` and
the two public probe blob IDs. It does not call the paired workflow. One
iteration runs `history_activity_force_public` against disposable PostgreSQL
with all four Go services, including a Go-to-Go History replacement.

Collect `public-activity-go-baseline` (`go.json`, `baseline.log`) and check
the run SHA, executable verification and takeover. A failed baseline means
the public fixture needs investigation, not that Rust differs. Initial
failures prevent takeover. If an earlier setup or build step fails, the
artifact may not exist. This workflow is separate from the previously
reported passing by-ID comparison `52059431782`; that run did not exercise
these public oversized cases. No result is assumed for this baseline.
