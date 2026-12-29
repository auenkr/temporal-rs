-- Six executions in scope, with a start-time tie, two closed rows and
-- a non-default division. The seventh row belongs to a different namespace.
INSERT INTO executions_visibility
    (namespace_id,run_id,workflow_id,workflow_type_name,start_time,execution_time,
     status,close_time,encoding,search_attributes)
SELECT CASE WHEN n=7 THEN 'other' ELSE '11111111-1111-4111-8111-111111111111' END,
       'run-'||n,'wf-'||n,'fixture',
       timestamp '2026-01-01 00:00:00' + least(n,5)*interval '1 second',
       timestamp '2026-01-01 00:00:10',
       CASE WHEN n<=2 THEN 2 ELSE 1 END,
       CASE WHEN n<=2 THEN timestamp '2026-01-02' + n*interval '1 second' END,
       'Proto3',CASE WHEN n IN (2,4) THEN '{"TemporalNamespaceDivision":"fixture"}'::jsonb ELSE '{}'::jsonb END
FROM generate_series(1,7) AS n;
