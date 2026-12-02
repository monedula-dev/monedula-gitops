#!/usr/bin/env bash
# Remove the footprint this scenario created.
set -euo pipefail
MODE="${1:?usage: cleanup.sh <cli|k8s>}"
case "$MODE" in
  cli)
    # The CLI never deletes topics; the runner tears the whole multi-rack
    # stack down (compose down -v) after the suite. No-op.
    : ;;
  k8s)
    # cli-only scenario; nothing to clean up.
    : ;;
  *) echo "unknown mode: $MODE" >&2; exit 2 ;;
esac
