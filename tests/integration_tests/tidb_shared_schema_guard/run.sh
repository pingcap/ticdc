#!/bin/bash

set -euo pipefail

# The guard checks the upstream binary once per kernel, independently of the sink.
if [ "$1" != "mysql" ]; then
	exit 0
fi

cd "$(dirname "${BASH_SOURCE[0]}")"
export TIDB_BINARY="$PWD/../../../bin/tidb-server"
version=$("$TIDB_BINARY" -V)
echo "$version" | grep -E '^(Release Version|Git Commit Hash|Kernel Type):'

expected_kernel="Classic"
if [ "${NEXT_GEN:-0}" = "1" ]; then
	expected_kernel="Next Generation"
fi
if ! grep -Fxq "Kernel Type: $expected_kernel" <<<"$version"; then
	echo "Expected TiDB kernel $expected_kernel in $TIDB_BINARY" >&2
	exit 1
fi

tidb_sha=$(awk '/^Git Commit Hash:/ {print $4}' <<<"$version")
if [[ ! "$tidb_sha" =~ ^[0-9a-fA-F]{40}$ ]]; then
	echo "Missing or invalid TiDB Git commit hash in $TIDB_BINARY" >&2
	exit 1
fi

# Measure lag from the first missing commit so an idle master never expires.
curl -fsSL --retry 3 --max-time 30 \
	"https://api.github.com/repos/pingcap/tidb/compare/${tidb_sha}...master?per_page=1" |
	jq -ne '
		input |
		if .status == "identical" then
			true
		elif .status == "ahead" then
			.commits[0].commit.committer.date as $first_missing |
			if now - ($first_missing | fromdateiso8601) > 86400 then
				error("TiDB binary is outdated. First missing commit at \($first_missing)")
			else
				true
			end
		else
			error("Unexpected upstream comparison status: \(.status)")
		end
	' >/dev/null

go test -tags=integration -count=1 -v .
