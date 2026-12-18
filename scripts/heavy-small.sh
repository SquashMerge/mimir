#!/bin/sh
# Run short, bounded jobs in the separate small heavy-run lane.
set -eu
if [ "$#" -eq 1 ] && [ "$1" = --publish-host-memory ]; then
    # Start on the macOS host. Publishing does not take a lease.
    exec "${MIMIR_HEAVY_PYTHON:-python3}" "$(dirname "$0")/heavy_run.py" "$@"
fi
export MIMIR_HEAVY_TIER=small
exec sh "$(dirname "$0")/heavy_run.sh" "$@"
