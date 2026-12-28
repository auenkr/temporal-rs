# Global queue execution during Worker and History replacement

The isolated `global_history_executor` comparison starts each Worker/History pair with Go Frontend and Matching. It submits parent-close and DLQ work for the incoming owner while the outgoing Worker is alive. The outgoing owner must finish its own two jobs. The incoming histories must contain only start, optional signal and a single scheduled workflow task both before shutdown and after History replacement. The opposite Worker then handles the same queued run IDs.

The probe uses an empty parent-close request and DLQ merge category -77, expecting parent-close success and a terminal invalid-category error. It checks the workflow queue, activity queue, workflow starts and completions, first-attempt activity identity and terminal linkage. Each process is checked against its executable and service argument. Worker and History change PID, while Frontend and Matching retain theirs. Go parent-close uses the membership address 127.0.0.1:7239. The Go default workflow and dedicated DLQ activity use the hostname from go/service/worker/fx.go HostInfoProvider. The Rust identity includes its PID and namespace.

Go owns temporal-system. Rust's isolated global registry requires an evals- namespace. The queue names match across namespaces, but the owners never share a production namespace. This checks isolation and delivery of already queued tasks after a History swap. It cannot establish same-namespace production replacement or in-flight checkpoint migration. Neither namespace replication nor batch cleanup is involved.

## Actions evidence

Run `52222935126` passed all four jobs at `d1b69fb48ed8ec9b99415b34fa6a9fc1f1ded0d7` on base `b11f702fd`, Go `6f1263af4e13f70502187053004d4680d582e043`. Each of 16 workflows recorded two workflow task starts and completions and one first-attempt activity start. Eight parent-close workflows succeeded and eight DLQ workflows rejected the invalid category as expected. Each job uploaded executor.log with process, queue and run identities plus service logs and revision files.

| Initial Worker / History → replacement | Job | Artifact | Rust Worker PID |
| --- | --- | --- | --- |
| Go / Go → Rust / Rust | 161492856104 | 18020982949 | 26909 |
| Go / Rust → Rust / Go | 161492855721 | 18022180273 | 29471 |
| Rust / Go → Go / Rust | 161492856058 | 18022010665 | 27471 |
| Rust / Rust → Go / Go | 161492856022 | 18021536319 | 28628 |

Pick `7270f0198` then `d1b69fb48` together. Run `52221447148` on the first commit failed every case because the test incorrectly expected the Go parent-close identity on the default queue. The second commit checks the exact per-queue identities without relaxing process checks. No runtime changes.
