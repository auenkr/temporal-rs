WITH metadata AS (
    SELECT version, convert_from(data, 'UTF8')::jsonb AS payload
    FROM queue_metadata WHERE queue_type = -1
), cursor_state AS (
    SELECT version, COALESCE(
        (payload #>> '{clusterAckLevels,namespaceReplication}')::bigint,
        (payload #>> '{cluster_ack_levels,namespaceReplication}')::bigint,
        -1
    ) AS ack FROM metadata
)
SELECT version, ack, count(message_id) AS stored,
       count(message_id) FILTER (WHERE message_id <= ack) AS hidden,
       min(message_id) FILTER (WHERE message_id <= ack) AS first_hidden,
       max(message_id) FILTER (WHERE message_id <= ack) AS last_hidden
FROM cursor_state LEFT JOIN queue ON queue_type = -1
GROUP BY version, ack;
