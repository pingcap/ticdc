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

go test -tags=integration -count=1 -timeout=60s -v .
