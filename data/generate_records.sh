#!/usr/bin/env bash
# Wrapper script — delegates to the Python generator
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
python3 "$SCRIPT_DIR/generate_records.py"
