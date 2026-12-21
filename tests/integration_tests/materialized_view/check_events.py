"""Check the Canal-JSON stream up to the final marker."""

import json
import sys


with open(sys.argv[1], encoding="utf-8") as stream:
    events = [json.loads(line) for line in stream if line.strip()]

assert events[-1]["table"] == "mv_done" and events[-1]["type"] == "INSERT", events[-1]
for event in events:
    table = event.get("table") or ""
    if event["type"] == "TIDB_WATERMARK":
        continue
    assert table in ("src", "mv_parent", "mv_child", "mv_copy", "mv_done"), event
    sql = event.get("sql") or ""
    assert "MATERIALIZED VIEW" not in sql.upper(), event

copied = [e for e in events if e.get("table") == "mv_copy"]
assert [e["type"] for e in copied] == ["CREATE", "INSERT", "ERASE"], copied
assert " LIKE " not in copied[0]["sql"].upper(), copied[0]

for name in ("mv_parent", "mv_child"):
    changes = [e for e in events if e.get("table") == name]
    ddl = [e for e in changes if e["isDdl"]]
    assert [e["type"] for e in ddl] == ["CREATE", "ERASE"], ddl
    assert ddl[0]["sql"].startswith(f"CREATE TABLE `mv_it`.`{name}`"), ddl
    assert "PRIMARY KEY (`g`)" in ddl[0]["sql"], ddl
    assert ddl[1]["sql"].startswith(f"DROP TABLE `mv_it`.`{name}`"), ddl

    assert changes[0] == ddl[0] and changes[-1] == ddl[1], changes
    rows = []
    for change in changes[1:-1]:
        assert change["type"] == "INSERT", change
        rows.extend((int(row["g"]), int(row["s"])) for row in change["data"])
    expected = {(1, 10), (3, 30), (4, 40)} if name == "mv_parent" else {(1, 10)}
    assert set(rows) == expected, (name, rows)
    print(name, "FAST refresh rows", rows)
