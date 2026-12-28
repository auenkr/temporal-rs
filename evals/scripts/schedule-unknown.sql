INSERT INTO executions_visibility
(namespace_id,run_id,start_time,execution_time,workflow_id,workflow_type_name,status,encoding,search_attributes)
SELECT CASE WHEN n=8 THEN 'other' ELSE '11111111-1111-4111-8111-111111111111' END,
lpad(n::text,4,'0'),now()+n*interval '1 second',now(),'schedule-'||n,'scheduler',1,'proto3',
jsonb_strip_nulls(jsonb_build_object(
'TemporalNamespaceDivision', CASE WHEN n=7 THEN 'wrong' ELSE :'division' END,
'TemporalLowCardinalityKeyword01', CASE WHEN n=6 THEN 'Completed' ELSE 'Running' END,
'TemporalSchedulePaused', CASE WHEN n=9 THEN NULL ELSE n=5 END,
'TemporalDatetime01',CASE WHEN n=3 OR n>=10 THEN '2026-01-01T00:00:00Z' END,
'TemporalDatetime02',CASE WHEN n=4 THEN '2026-01-01T00:00:00Z' END))
FROM generate_series(1,109) n;
