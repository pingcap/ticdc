import json
import sys


# Both statements keep the table, so tableChanges must report ALTER with the
# table definition instead of DROP.
seen = []
with open(sys.argv[1]) as messages:
    for line in messages:
        payload = json.loads(line).get("payload") or {}
        ddl = payload.get("ddl") or ""
        if "DROP INDEX" not in ddl.upper():
            continue
        changes = payload["tableChanges"]
        assert len(changes) == 1, (ddl, changes)
        assert changes[0]["type"] == "ALTER", (ddl, changes)
        assert changes[0]["id"] == '"debezium_drop_index"."drop_index"', (ddl, changes)
        columns = [column["name"] for column in changes[0]["table"]["columns"]]
        assert columns == ["id", "a", "b"], (ddl, columns)
        seen.append(ddl)

assert len(seen) == 2, seen
print(f"verified {len(seen)} Debezium DROP INDEX events")
