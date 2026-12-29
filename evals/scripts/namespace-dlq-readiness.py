"""Inspect the PostgreSQL namespace DLQ. Exit 0 clear, 1 hidden, 2 inconclusive."""
import argparse
import json
from pathlib import Path
import subprocess
import sys

# One statement, one snapshot. The role needs no access to message payloads.
SQL = """
BEGIN READ ONLY;
SET LOCAL statement_timeout = '10s';
SET LOCAL lock_timeout = '2s';
WITH meta AS (
    SELECT version, convert_from(data, 'UTF8') AS raw
    FROM queue_metadata WHERE queue_type = -1 AND data_encoding = 'Json'
), cursor_state AS (
    SELECT version, raw, COALESCE(
        (raw::jsonb #>> '{clusterAckLevels,namespaceReplication}')::bigint,
        (raw::jsonb #>> '{cluster_ack_levels,namespaceReplication}')::bigint, -1
    ) AS ack FROM meta
)
SELECT json_build_object(
    'source', json_build_array(current_database(), inet_server_addr(), inet_server_port(),
                              'queue'::regclass::oid, 'queue_metadata'::regclass::oid,
                              pg_postmaster_start_time()),
    'sample_us', (extract(epoch FROM statement_timestamp()) * 1000000)::bigint,
    'replica', pg_is_in_recovery(), 'version', version, 'metadata', raw, 'ack', ack,
    'stored', count(message_id), 'hidden', count(message_id) FILTER (WHERE message_id <= ack),
    'first_hidden', min(message_id) FILTER (WHERE message_id <= ack),
    'last_hidden', max(message_id) FILTER (WHERE message_id <= ack)
)
FROM cursor_state LEFT JOIN queue ON queue_type = -1
GROUP BY version, raw, ack;
COMMIT;
"""


def unique(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate metadata or snapshot key")
        result[key] = value
    return result


def sample():
    proc = subprocess.run(["psql", "-X", "-w", "-qAt", "-v", "ON_ERROR_STOP=1"],
                          input=SQL, text=True, capture_output=True, timeout=15)
    if proc.returncode:
        raise ValueError("PostgreSQL read failed, check permissions, metadata and connectivity")
    if not proc.stdout.strip():
        raise ValueError("missing namespace DLQ metadata or unsupported encoding")
    row = json.loads(proc.stdout, object_pairs_hook=unique)
    if row.pop("replica"):
        raise ValueError("use the primary persistence database")
    meta = json.loads(row.pop("metadata"), object_pairs_hook=unique)
    if not isinstance(meta, dict) or len(meta) > 1 or set(meta) - {"clusterAckLevels", "cluster_ack_levels"}:
        raise ValueError("unsupported namespace DLQ metadata")
    levels = next(iter(meta.values()), {})
    if not isinstance(levels, dict):
        raise ValueError("invalid acknowledgment map")
    ack = levels.get("namespaceReplication", -1)
    if type(ack) not in (int, str) or int(ack) != row["ack"] or row["ack"] < -1:
        raise ValueError("invalid namespace acknowledgment")
    if row["version"] < 0 or (row["first_hidden"] is not None and row["first_hidden"] < 0):
        raise ValueError("unexpected metadata version or negative message ID")
    return row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--after-empty", type=Path, help="trusted earlier empty snapshot from this primary")
    args = parser.parse_args()
    row = sample()
    row["above_ack"] = row["stored"] - row["hidden"]
    row["refill_observed"] = False
    row["state"] = "hidden" if row["hidden"] else "no_hidden_rows"
    if args.after_empty:
        old = json.loads(args.after_empty.read_text(), object_pairs_hook=unique)
        if (type(old) is not dict or set(old) != set(row) | {"empty_with_retained_ack"}
                or type(old["sample_us"]) is not int or old["sample_us"] <= 0
                or old["above_ack"] != 0 or old["first_hidden"] is not None or old["last_hidden"] is not None
                or old["source"] != row["source"] or old["sample_us"] >= row["sample_us"]
                or old["version"] != row["version"] or old["ack"] != row["ack"]
                or old["stored"] != 0 or old["hidden"] != 0 or old["state"] != "no_hidden_rows"):
            raise ValueError("need an earlier empty sample from the same primary with unchanged version and ack")
        row["refill_observed"] = row["stored"] > 0
        if row["hidden"]:
            row["state"] = "hidden_after_empty"
    row["empty_with_retained_ack"] = row["stored"] == 0 and row["ack"] >= 0
    print(json.dumps(row, sort_keys=True))
    return int(row["hidden"] > 0)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (ValueError, TypeError, KeyError, OSError, subprocess.TimeoutExpired) as error:
        print("inconclusive:", error, file=sys.stderr)
        sys.exit(2)
