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

expected = {
    "mv_parent": [
        ("INSERT", None, [{"g": "1", "s": "10", "n": "1"}]),
        ("INSERT", None, [{"g": "3", "s": "30", "n": "1"}]),
        ("UPDATE", [{"g": "2", "s": "20", "n": "1"}], [{"g": "2", "s": "25", "n": "1"}]),
        ("INSERT", None, [{"g": "4", "s": "40", "n": "1"}]),
    ],
    "mv_child": [
        ("INSERT", None, [{"g": "1", "s": "10", "n": "1", "nn": "1"}]),
    ],
}

for name, expected_rows in expected.items():
    changes = [e for e in events if e.get("table") == name]
    ddl = [e for e in changes if e["isDdl"]]
    assert [e["type"] for e in ddl] == ["CREATE", "ERASE"], ddl
    assert ddl[0]["sql"].startswith(f"CREATE TABLE `mv_it`.`{name}`"), ddl
    assert "PRIMARY KEY (`g`)" in ddl[0]["sql"], ddl
    assert ddl[1]["sql"].startswith(f"DROP TABLE `mv_it`.`{name}`"), ddl

    assert changes[0] == ddl[0] and changes[-1] == ddl[1], changes
    # Each FAST refresh changes one group. Allow an identical replay after restart.
    rows = {}
    for change in changes[1:-1]:
        ts = change["_tidb"]["commitTs"]
        row = (change["type"], change["old"], change["data"])
        if ts in rows:
            assert rows[ts] == row, (name, ts, rows[ts], row)
        rows[ts] = row
    assert list(rows.values()) == expected_rows, (name, rows)
    print(name, "FAST refresh rows", rows)
