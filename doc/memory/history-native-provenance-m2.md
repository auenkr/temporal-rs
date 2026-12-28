# P0 native stream provenance: isolated M2 pick

The integration audit `3f4a19b58` names `wip/m2-retry-twenty` at
`666fac346a32952c7aa26e4553443c2d8d32107a`. Its four producer paths match
`d8558c228` before capture. M2 alone should integrate. If still missing,
pick **only** `9566494f46b2e6209734501a60e7f8a52bec2ba0` on that base.
It is `04467fbd5` applied once, not an additional layer over `7dd7fc3ff`.
Do not merge the branch or transplant the older namespace workflow.

Git comparison against `04467fbd5665f69ae740c43f29a7543a1bc8bb6a`
shows identical resulting blobs for `evals/cmd/evals/native_stream.go`,
`evals/scripts/native-stream.py`, `.github/workflows/namespace-smoke.yml`
and `.github/workflows/history-native-stream-evidence.yml`. The namespace
change adds only the native capture upload and preserves M2 failback cases.
Rust tree `7f957cf02a1000b3ad21b62aa9922c07aea3dff0` is unchanged.

If the stream producer is already present or M7's receiver, post-ack or
takeover extensions have landed, do not overwrite them with this baseline.
Keep the existing receiver-specific modes and native capture upload. The
four paths are disjoint from import through `2f6648f9c`. This patch leaves
the shared isolated validator alone: preserve both the import checks from
`bc4a2085e` and M7's retained stream checks `ee011e2ea` when reconciling
that separate script. Do not replace either with a whole-file checkout.

Source-only handoff, no CI dispatch. Producer `52182898960` and retained
validation `52189971288` concern the frozen producer `04467fbd5` with Go
standby, not this branch. No new pass, Rust-receiver claim or strict credit.
