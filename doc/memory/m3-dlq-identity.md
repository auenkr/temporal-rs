# Exact timer identities in the DLQ History comparison

On d6c32781, Worker 51798244510 SDK job 160138033178 failed TestDLQHistory at answer 46. Event 2 had Go workflow FIRST1 and Rust workflow SECOND. Both had namespace 92cb8db8-cd58-45af-9053-a6118730f2af, run 10e60dd8-74e9-4ac6-838d-199546d61ccf and visibility time 2026-12-26T14:42:29.001Z. The run published no artifacts or raw target IDs. The exact random suffixes cannot be recovered from those logs.

The fixture searches increasing decimal suffixes for two workflow IDs on shard 1. A string replacer checking target-1 before target-11 renders the second as FIRST1. The regression reproduces this example, exercises both orders and rejects unknown IDs, including a longer prefix match and a literal role label. It verifies that run and namespace fields containing the same text remain intact and unequal event IDs or workflow roles still differ.

Normalize the decoded timer workflow field by equality before rendering. Keep the existing generated task ID check, count, sorted full payload comparison, RPC results and Go/Rust/Go handoff. The live fixture now logs the generated targets. No production changes.
