# Import continuation after changing the rejecting History implementation

Base `1c4a47d7d` already tests a cold first rejection, but restarts the same receiver before recovery. Keep that case and the valid-first race. In each mixed matrix job use another fresh target: the first language stages `[1,3]`, restarts cold and rejects `[3,4,5]`. Switch to the other language before sending `[4,5]` with the unchanged original token. Require the exact overlap error, no current or execution row and identical ordered physical prefix digest after rejection and replacement. No intervening token refresh.

The shared finish checks cold suffix replay on the first language, commit there, cold duplicate commit on the second, exact physical rows, execution/current hashes and source blobs. Scope: ordered calls on a single-version PostgreSQL import, not concurrent reverse ordering.

## Verified evidence

GitHub Actions run `52144252840` passed the four-way matrix at `c7f62fa219258922f9424b3b4b1a25c8df9b0a3c`. Both mixed jobs emitted the directional `rejection swap` marker with durable nodes `1,3,4,5`: Rust→Go job `161240046011` and Go→Rust job `161240046327`. The same-language jobs retained the original controls.

In each mixed case only the valid continuation advanced to next ID 6. Cold suffix replay reported no new application. Commit produced record version 2 and write versions 1; cold duplicate commit returned AlreadyExists without changing the ordered node digest or execution, state and current hashes. All four raw batches matched the source. Pick `c7f62fa21` after `1c4a47d7d`; no production changes required.
