# Elasticsearch visibility keys

Go pin 6f1263af4e13f70502187053004d4680d582e043 uses GetDocID for index, get and delete. At 511 run bytes it drops the workflow and separator. Below that threshold it keeps the separator even when the first workflow rune cannot fit. Bulk index acknowledgements use the decimal shard and task key, while deletes correlate by document ID. Both writes use TaskID as the version.

The Elasticsearch visibility keys workflow compiles the two Go functions, delimiter and TruncateUTF8 directly from the checkout, removing the util package qualifier. It compares 6,204 UTF-8 document cases and 16 signed integer pairs against the standalone Rust module. No cluster is involved.

The visibility factory still rejects Elasticsearch. Wiring requires a Store implementation, client and bulk acknowledgement processor, document mapping, and read/query support. Use these keys there. This eval does not cover transport, version conflicts or service interchange.
