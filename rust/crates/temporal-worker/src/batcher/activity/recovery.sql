-- Provision explicitly in the journal database. No Temporal tables are modified.
CREATE SCHEMA batch_journal;
CREATE TABLE batch_journal.selection (
    job_run text NOT NULL, namespace_id text NOT NULL, job_id text NOT NULL,
    page bigint NOT NULL, selector text NOT NULL, incoming bytea NOT NULL,
    members text NOT NULL, outgoing bytea NOT NULL, attempt integer NOT NULL,
    replayed boolean NOT NULL DEFAULT false, PRIMARY KEY (job_run, page)
);
CREATE TABLE batch_journal.intent (
    job_run text NOT NULL, target text NOT NULL, request text NOT NULL,
    attempt integer NOT NULL, confirmed boolean NOT NULL DEFAULT false,
    recovered boolean, winner text, PRIMARY KEY (job_run, target),
    CHECK (NOT confirmed OR (winner IS NOT NULL AND winner = request))
);
CREATE TABLE batch_journal.denied (
    job_run text NOT NULL, target text NOT NULL, expected text NOT NULL,
    winner text NOT NULL, reason text NOT NULL, PRIMARY KEY (job_run, target)
);
