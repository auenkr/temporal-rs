# Integrated History audit: reusable instructions

Use this to audit History evidence at one frozen commit without duplicate runs. It applies to the combined audit and the handler dispatch audit. Read `history-coverage-audit.md`, `handler-dispatch-audit.md` and `combined-history-87784c5c.md` first.

## 1. Freeze the revision

- Pick the History revision to audit (for example `87784c5cc8d48afbc18f0fff9c424050b287b114` on `wip/m2-history-thirteen`). Confirm the branch head with `git ls-remote origin refs/heads/<branch>`.
- Every named run must have `headSha` equal to that revision. Collector revisions are different and do not change the evidence. Record both, as in `combined-history-87784c5c.md`.
- Pin the Go submodule from the frozen commit (`git ls-tree <sha> go`). Do not use a moving branch for the Go tree.

## 2. Name the runs

- List runs for the frozen SHA with `gh run list -R auenkr/temporal-rs --commit <sha>`. Name each one by ID.
- Do not start a run to fill a gap if a completed run already covers it. Reuse artifacts that exist.
- Classify every named run before reading any artifact:
  - `pending`: status is not `completed`. Record it, do not wait forever, and do not count it.
  - `other-sha`: `headSha` is not the frozen revision. Exclude it.
  - `failed`: conclusion is not `success`. Exclude it and say so.
  - `included`: completed, successful, at the frozen SHA.
- A collector guard must fail the run if an included run breaks any of these rules.

## 3. Collect structured evidence on Actions only

- Do all parsing and comparison in a workflow step, not locally. Use `evals/history-coverage/combined_evidence.py` as the base collector.
- Structured sources: `*.jsonl` method rows (`method`, `code`, `message`, `peer`, optional `caller`), and `*-probes.log` lines with `stage=<name> code=<gRPC code>`. Map probe directories to RPCs explicitly (`PROBE_RPC`).
- Non-JSONL files are not evidence until a parser exists. Dump the first lines of each non-JSONL file per artifact (`samples.txt`) so the next parser is written against real output.
- Pair one-sided files by artifact suffix (`-go`, `-rust`) or path segment (`go/`, `rust/`). Skip artifacts with two side tokens (`history-import-go-rust`) as ambiguous.

## 4. Deduplicate per RPC

- Success: both sides OK and identical (caller, code, normalized message).
- Expected rejection: non-OK codes that both sides agree on, in the same pair.
- Disagreement: sets differ, or one side is absent. Report the one-sided keys, not just a flag.
- Missing: no structured row in any included run. Say which formats were not parsed.
- Normalize UUIDs in messages before comparing. Compare distinct labels, not counts. A count difference is a separate flag.

## 5. Report

- Put these in the note, with run IDs and head SHAs: included and excluded runs, state counts (success, success+rejection, disagreement, missing), the list of RPCs in each, and the limits.
- Name the next highest-impact uncovered behavior. Prefer deterministic unsupported paths and open disagreements on production-callable RPCs over missing rows. Say what evidence would settle it.
- Commit notes to the audit branch. Documentation paths do not trigger the workflows.

## 6. Pitfalls

- `runner.temp` is not valid in job-level `env`. Set paths inside steps.
- Producer inventories can be wrong (the `rust_handler` column read `override` for all 79). Cross-check against raw rows.
- Macros and closures hide markers from a brace-depth classifier. Confirm the important cases from a CI dump.
- A passing run is not RPC evidence unless it emits RPC codes.
- Do not push `main`. Do not open PRs or delegate unless asked.
