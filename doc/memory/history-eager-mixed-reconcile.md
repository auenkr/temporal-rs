# Mixed History takeover on M2 retry twenty

Base `666fac346a32952c7aa26e4553443c2d8d32107a`. The following picks applied
cleanly in order. Use just one copy of each change. Skip the runtime pick if
`3bcc86d44` is already present. The standalone lost-ack partition selector
remains in the shared harness.

| Original | Reconciled | Scope |
| --- | --- | --- |
| `3bcc86d44` | `f3cba9981` | Consolidated eager runtime and peers |
| `aeaf403f7` | `5cc72c637` | All deliveries pending |
| `5ad2528cc` | `f0f94e5ac` | Inline committed |
| `3592b41e7` | `4669760c6` | Matching committed |
| New | `b36755404` | Single dispatch for all three selectors |

[Actions 52189886642](https://github.com/auenkr/temporal-rs/actions/runs/52189886642)
passed on `b367554047c51b41039d0ff8a847acaca0ccf14e`. Dispatch
`history_eager_mixed_matrix` with Rust History and Go Frontend, Matching and
Worker. Each job ran its original selector once per disposable database pair
with Go pin `6f1263af4e13f70502187053004d4680d582e043`.

| Selector | Job | Artifact | Lanes | Public NotFound per lane |
| --- | --- | --- | ---: | ---: |
| history_eager_mixed_swap | 161386865063 | 18009436669 | 3 | 3 |
| history_eager_mixed_partial | 161386865027 | 18009295698 | 4 | 4 |
| history_eager_matching_first | 161386864780 | 18007229219 | 4 | 4 |

All 11 lanes passed. Each included a changed History listener PID and fixed
Go peers. Every selector covered Go restart and both swap directions. Both
partial cases also covered Rust restart. Events 5 and 7 returned inline and
only 6 went through Matching. Pending bytes, delivery clocks, attempts and
linked history checks passed. Each partial case rejected the committed token
before finishing the remaining two, with unchanged history. All three tokens
were rejected on final replay. Each workflow closed with one completion per
activity and no pending rows.

No additional runtime fix. This run did not exercise standalone retries,
the full eager peer suite, lost completion replies or concurrent completion
writes. The pre-completion selector retains its original three directions.
