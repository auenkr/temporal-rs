-- Only the disposable harness can pause dispatch. The uncommitted fourth
-- insert rolls back on SIGKILL. Sequence increments are visible immediately.
CREATE SEQUENCE public.dispatch_gate;
CREATE FUNCTION public.hold_fourth() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF NEW.attempt = 1 AND nextval('public.dispatch_gate') = 4 THEN
    PERFORM pg_sleep(60);
  END IF;
  RETURN NEW;
END $$;
CREATE TRIGGER hold_fourth BEFORE INSERT ON batch_journal.intent
FOR EACH ROW EXECUTE FUNCTION public.hold_fourth();
CREATE VIEW selection AS SELECT * FROM batch_journal.selection;
CREATE VIEW intent AS SELECT * FROM batch_journal.intent;
CREATE VIEW denied AS SELECT * FROM batch_journal.denied;
CREATE VIEW barrier AS SELECT job_run, members::json->1->>1 AS target
FROM selection WHERE page=1 AND (SELECT last_value FROM public.dispatch_gate)=4;
CREATE TABLE dispatch_trace(seq bigint);
