"""Only for a newly provisioned Actions PostgreSQL service. Append-only fixtures."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

if (os.environ.get("GITHUB_ACTIONS"), os.environ.get("PGHOST"), os.environ.get("PGDATABASE")) != (
        "true", "127.0.0.1", "dlq_controls"):
    sys.exit("requires disposable Actions dlq_controls database")

script = Path(__file__).resolve().parents[1] / "namespace-dlq-readiness.py"
psql = ["psql", "-X", "-w", "-qAt", "-v", "ON_ERROR_STOP=1"]


def sql(statement):
    return subprocess.check_output(psql + ["-c", statement], text=True, timeout=10)


def fixture(name, metadata, encoding="Json"):
    os.environ["PGOPTIONS"] = "-c search_path=" + name
    sql(f"""CREATE SCHEMA {name};
        CREATE TABLE queue (
          queue_type int, message_id bigint, message_payload bytea, message_encoding text,
          PRIMARY KEY(queue_type, message_id));
        CREATE TABLE queue_metadata (
          queue_type int PRIMARY KEY, data bytea, data_encoding text, version bigint);
        GRANT USAGE ON SCHEMA {name} TO observer;
        GRANT SELECT(queue_type, message_id) ON queue TO observer;
        GRANT SELECT ON queue_metadata TO observer;
        INSERT INTO queue VALUES (1, 0, 'unrelated', 'Proto3');""")
    if metadata is not None:
        sql(f"INSERT INTO queue_metadata VALUES (-1, '{metadata}', '{encoding}', 1)")


def insert(*ids):
    return "INSERT INTO queue VALUES " + ",".join(f"(-1,{i},'private','Proto3')" for i in ids)


def check(label, expected, baseline=None, **fields):
    args = [sys.executable, str(script)]
    if baseline:
        args.extend(["--after-empty", str(baseline)])
    before = sql("TABLE queue; TABLE queue_metadata")
    proc = subprocess.run(args, env=dict(os.environ, PGUSER="observer"), capture_output=True,
                          text=True, timeout=20)
    assert before == sql("TABLE queue; TABLE queue_metadata")
    assert proc.returncode == expected, (label, proc.stdout, proc.stderr)
    if expected == 2:
        assert not proc.stdout and "inconclusive" in proc.stderr
    else:
        row = json.loads(proc.stdout)
        assert "private" not in proc.stdout and "metadata" not in row
        for key, value in fields.items():
            assert row[key] == value, (label, row, key, value)
    print(label, proc.stdout.strip() or proc.stderr.strip(), flush=True)
    return proc.stdout


sql("CREATE ROLE observer LOGIN PASSWORD 'fixture'; ALTER ROLE observer SET default_transaction_read_only = on")
ack = '{"clusterAckLevels":{"namespaceReplication":"1"}}'
with tempfile.TemporaryDirectory() as temp:
    baseline = Path(temp) / "empty.json"
    fixture("drained", ack)
    baseline.write_text(check("empty with ack", 0, stored=0, ack=1, hidden=0, empty_with_retained_ack=True))
    sql(insert(0, 1))
    check("hidden without history", 1, state="hidden", hidden=2, refill_observed=False)
    check("fully hidden refill", 1, baseline, state="hidden_after_empty", hidden=2, above_ack=0,
          first_hidden=0, last_hidden=1, refill_observed=True)
    sql(insert(2))
    nonempty = Path(temp) / "nonempty.json"
    nonempty.write_text(check("mixed refill", 1, baseline, stored=3, hidden=2, above_ack=1))
    check("nonempty baseline", 2, nonempty)
    fixture("partial", '{"cluster_ack_levels":{"namespaceReplication":1}}')
    sql(insert(2, 3))
    check("partial drain", 0, hidden=0, above_ack=2, ack=1, refill_observed=False)
    check("different source", 2, baseline)
    fixture("normal", '{}')
    baseline.write_text(check("fresh queue", 0, ack=-1, empty_with_retained_ack=False))
    # Keep a writer transaction open while the independent observer samples.
    with subprocess.Popen(psql, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True) as writer:
        writer.stdin.write("BEGIN; " + insert(0, 1) + "; SELECT 'pending';\n")
        writer.stdin.flush()
        assert writer.stdout.readline().strip() == "pending"
        check("uncommitted ingress", 0, baseline, stored=0, refill_observed=False)
        writer.stdin.write("COMMIT;\n")
        writer.stdin.close()
        assert writer.wait(timeout=10) == 0
    check("normal pending work", 0, baseline, stored=2, above_ack=2, hidden=0, refill_observed=True)
    fixture("absent", None)
    check("missing metadata", 2)
    fixture("invalid", '{"clusterAckLevels":{"namespaceReplication":"bad"}}')
    check("invalid ack", 2)
    fixture("unsupported", '{}', "Proto3")
    check("wrong encoding", 2)
    fixture("ambiguous", '{"clusterAckLevels":{},"cluster_ack_levels":{}}')
    check("ambiguous keys", 2)
