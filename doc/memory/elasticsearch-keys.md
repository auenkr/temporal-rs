# Elasticsearch visibility keys

Go pin 6f1263af4e13f70502187053004d4680d582e043 uses GetDocID for index, get and delete. At 511 run bytes it drops the workflow and separator. Below that threshold it keeps the separator even when the first workflow rune cannot fit. Bulk index acknowledgements use the decimal shard and task key, while deletes correlate by document ID. Both writes use TaskID as the version.

The key comparison step compiles the two Go functions, delimiter and TruncateUTF8 directly from the checkout, removing the util package qualifier. It compares 6,204 UTF-8 document cases and 16 signed integer pairs against the standalone Rust module. No cluster is involved.


## Workflow writes at the bulk processor boundary

The Rust visibility crate now builds BulkRequest from store::Record, optional store::Closed, or DeleteWorkflowExecutionRequest. Supply the NameTypeMap for the destination index. Starts and upserts share a builder. A present document means index, an absent one means delete. The v7 client must set version_type to external for both operations. The acknowledgement key is processor metadata, separate from the document ID.

GenerateESDoc omits CreateTime, includes parent IDs independently even when present but empty, and includes both Memo and MemoEncoding only for nonempty memo bytes. The JSON memo is standard padded base64. Attribute decoding permits lists and metadata fallback. An invalid string or date drops the entire attribute, including a list containing one bad item. The inclusive limits are 32,766 UTF-8 bytes per string and Unix nanoseconds 0 through i64::MAX per date. Decode failures still fail the write. Closed fields are applied last and ExecutionDuration is signed nanoseconds.

The focused workflow copies the Go eval into the pinned Elasticsearch test suite and captures Processor.Add calls with successful mock acknowledgements. Rust uses the real visibility crate in a temporary example. Compare parsed JSON with integer precision preserved. The artifacts contain both sets of requests and the runner formatting patch.

Remaining dependencies include the index type provider lookup and error/metric handling, client transport with external versioning, bulk acknowledgement routing, retry and timeout handling, read/query support, and Store/factory integration. The factory continues to reject Elasticsearch. These comparisons do not establish live cluster compatibility.

[Actions run 53034269628](https://github.com/auenkr/temporal-rs/actions/runs/53034269628) passed on ef69c9c4b against Go 6f1263af4. All 6,220 key cases and five full requests matched (empty start, populated start, upsert, close and delete). The runner formatted the sources before comparing them. Its format.patch was applied in the documentation follow-up.
