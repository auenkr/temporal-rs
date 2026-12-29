import collections
import json
import os
import pathlib
import subprocess
import tempfile


revision = "7dd31d2951043e7793bda996d8aecbf97c2b25fb"
pin = "6f1263af4e13f70502187053004d4680d582e043"


def require(ok, message):
    if not ok:
        raise ValueError(message)


def report(run, artifact, filename):
    info = json.loads(subprocess.check_output(
        ["gh", "run", "view", run, "--json", "headSha,conclusion"]))
    require(info == {"headSha": revision, "conclusion": "success"}, info)
    with tempfile.TemporaryDirectory() as tmp:
        subprocess.run(["gh", "run", "download", run, "--name", artifact, "--dir", tmp], check=True)
        data = json.loads((pathlib.Path(tmp) / filename).read_text())
    require(data["revision"] == revision, artifact)
    return data


require(os.getenv("GITHUB_ACTIONS") == "true", "Actions only")
strict = report("52452432308", "history-rpc-evidence", "evidence.json")
seven = report("52448770305", "history-seven-supplemental", "seven.json")
require(strict["go"] == seven["pin"] == pin, "pinned Go")
require(seven["scope"] == "supplemental only" and seven["run"] == "52448770305", "scope")
methods = strict["methods"]
extra = set(seven["methods"])
require(len(methods) == 79 and len(extra) == 7 and extra <= methods.keys(), "method inventory")
counts = collections.Counter(row["outcome"] for row in methods.values())
require(counts == strict["counts"], counts)
success = {name for name, row in methods.items() if row["ok"]}
union = success | extra
unmatched = []
for name, row in methods.items():
    for lane in ("go_only", "rust_only"):
        for item in row[lane]:
            unmatched.append(dict(method=name, lane=lane, **item))
            print("Unmatched", name, lane, item["scenario"], item["caller"], item["code"], item["message"])
result = dict(revision=revision, pin=pin, strict=counts, supplemental=sorted(extra),
              overlap=sorted(success & extra), union=len(union),
              remaining={key: methods[key]["outcome"] for key in sorted(methods.keys() - union)},
              unmatched_counts=collections.Counter(item["lane"] for item in unmatched))
print(json.dumps(result, sort_keys=True))
pathlib.Path("union.json").write_text(json.dumps(dict(**result, unmatched=unmatched), indent=2))
