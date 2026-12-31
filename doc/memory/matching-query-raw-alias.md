# Search attributes in raw query replay

With history.sendRawHistoryBetweenInternalServices enabled, pinned Go 6f1263af4e13f70502187053004d4680d582e043 returns unprocessed history in the outer History field of GetWorkflowExecutionHistoryResponse. Go Matching's getHistoryForQueryTask calls ProcessInternalRawHistory before returning the query poll. Frontend treats this poll's History field as already processed.

Rust Matching previously placed the outer events directly in that field. A worker replaying a query could see a SQL field name instead of the namespace alias and lose its type metadata. This affects non-sticky queries including fallback after a sticky timeout.

Dispatch Evals with matching_query, matching_query_raw=true and auto services. The optional flag enables raw internal history on the disposable runner. The probe registers EvalsQueryKeyword, starts a workflow with a unique value and reads History directly to require the physical keyword field. Both normal-queue query stages must return only the alias with type Keyword and the original value. Sticky success, worker rejection, replay shape, response and duplicate-completion guards remain enabled.

* [Before 52960936841](https://github.com/auenkr/temporal-rs/actions/runs/52960936841) at 9cf8181c5 passed with Go. Rust Matching returned Keyword04 with JSON encoding and no type on fallback.
* [After 52963203968](https://github.com/auenkr/temporal-rs/actions/runs/52963203968) at fd83584c9 passed three iterations each. Go used Keyword08 and Rust used Keyword07 in their independent databases. All twelve fallback and normal replies exposed the typed alias.
* [Preflight 52965526798](https://github.com/auenkr/temporal-rs/actions/runs/52965526798) passed locked all-target Clippy with warnings denied for temporal-matching and temporal-server. Formatting preserved tree 201d4455aa1a7408f60b4a1d47ee632dfabefb11.

Production Matching now shares its visibility type provider, namespace mapper and manager with the outgoing event translator. Only the internal raw field needs translation. Already processed page history and sticky empty histories keep their existing paths. The focused comparison used Go Frontend and History with PostgreSQL. It did not exercise Elasticsearch or namespace-specific raw blob downloads.
