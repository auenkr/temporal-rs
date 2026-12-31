SELECT jsonb_agg(p ORDER BY page) FROM (SELECT job_run,page,selector,encode(incoming,'hex') incoming,members::json members,encode(outgoing,'hex') outgoing,attempt,replayed FROM selection) p;
SELECT jsonb_agg(i) FROM intent i;
SELECT jsonb_agg(b) FROM barrier b;
SELECT coalesce(jsonb_agg(d),'[]'::jsonb) FROM denied d;
SELECT coalesce(jsonb_agg(t ORDER BY seq),'[]'::jsonb) FROM dispatch_trace t;
