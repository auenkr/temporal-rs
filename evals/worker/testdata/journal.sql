CREATE TABLE selection(job_run text, page bigint, selector text NOT NULL, incoming bytea NOT NULL, members text NOT NULL, outgoing bytea NOT NULL, attempt integer NOT NULL, replayed boolean DEFAULT false, PRIMARY KEY(job_run,page));
CREATE TABLE intent(job_run text, target text, request text NOT NULL UNIQUE, attempt integer NOT NULL, confirmed boolean DEFAULT false, recovered boolean, rejected text, winner text, PRIMARY KEY(job_run,target));
CREATE TABLE barrier(job_run text PRIMARY KEY, target text NOT NULL);
CREATE TABLE denied(job_run text, target text, expected text NOT NULL, winner text NOT NULL, reason text NOT NULL, PRIMARY KEY(job_run,target));
CREATE TABLE dispatch_trace(seq bigserial PRIMARY KEY, target text NOT NULL, stage text NOT NULL, request text NOT NULL, UNIQUE(target,stage));
