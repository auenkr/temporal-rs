# Task queue scanner SQL boundary

Follow-up from bd19278b. Its task queue scanner enumerates the whole default SQL store, regardless of the namespace used to poll. The scanner can remove expired task batches and eligible idle queues. Use only a disposable database.

The server now checks the rendered default datastore before obtaining the scanner task manager or registering pollers. Both TEMPORAL_WORKER_SCANNER_EVAL=1 and worker.taskqueuescannerenabled (default true) are needed in the existing isolated global Worker. Disabled scans skip target validation. Only postgres12 or mysql8 over tcp to literal 127.0.0.1 with an explicit nonzero port and exact temporal_scanner_eval or temporal_global_scanner_eval database are accepted. The guard rejects all connectAttributes because the PostgreSQL connector trims keys and can override host and port, including a socket directory. Do not use a tunnel or proxy to another store. The check cannot prove the contents of the local database are disposable.

The scanner workflow tests the validation function without connecting to any database. Its live server cases exercise both SQL engines. Worker compatibility uses the separate temporal_global_scanner_eval fixture. The independent History inventory scanner is outside this change.
