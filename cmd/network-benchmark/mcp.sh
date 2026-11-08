#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."
exec "${DDM_GO:-/Users/user/sdk/go1.26.2/bin/go}" run ./cmd/network-benchmark --mcp "$@"
