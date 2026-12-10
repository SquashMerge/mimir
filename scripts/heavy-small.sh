#!/bin/sh
# Run short, bounded jobs in the separate small heavy-run lane.
set -eu
export MIMIR_HEAVY_TIER=small
exec sh "$(dirname "$0")/heavy_run.sh" "$@"
