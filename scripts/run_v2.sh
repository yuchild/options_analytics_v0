#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p logs
exec flock -n logs/collector.lock .venv/bin/python scripts/collect_v2.py "$@" >> "logs/collect_v2_$(date +%F).log" 2>&1
