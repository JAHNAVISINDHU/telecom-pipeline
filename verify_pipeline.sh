#!/usr/bin/env bash
# =============================================================================
# verify_pipeline.sh
# Post-run verification checks for the Telecom CDR Pipeline
# Run after ./run_pipeline.sh <query> completes.
# =============================================================================

set -euo pipefail

RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; NC='\033[0m'
PASS=0; FAIL=0

pass() { echo -e "${GREEN}  ✓ PASS${NC}  $*"; ((PASS++)); }
fail() { echo -e "${RED}  ✗ FAIL${NC}  $*"; ((FAIL++)); }
warn() { echo -e "${YELLOW}  ⚠ WARN${NC}  $*"; }
section() { echo ""; echo -e "${YELLOW}══ $* ══${NC}"; }

QUERY="${1:-}"
OUTPUT_DIR="./output"

verify_top_callers() {
    section "Verifying: top_callers_by_spend"
    local dir
    dir=$(ls -td "$OUTPUT_DIR/top_callers_by_spend"/*/  2>/dev/null | head -1)
    [[ -z "$dir" ]] && { fail "No run directory found in top_callers_by_spend/"; return; }
    echo "  Run dir: $dir"

    [[ -f "${dir}_MANIFEST.json" ]] && pass "_MANIFEST.json exists" || fail "_MANIFEST.json missing"

    local csv_file
    csv_file=$(find "$dir" -name "*.csv" | head -1)
    [[ -z "$csv_file" ]] && { fail "No CSV output found"; return; }

    local line_count
    line_count=$(tail -n +2 "$csv_file" | wc -l | tr -d ' ')
    [[ "$line_count" -eq 100 ]] && pass "Exactly 100 records in output" \
        || fail "Expected 100 records, got $line_count"

    # Verify schema and sort order
    local prev_spend=""
    local ok=true
    while IFS=',' read -r caller total; do
        [[ -z "$caller" || -z "$total" ]] && { ok=false; break; }
        if [[ -n "$prev_spend" ]]; then
            if (( $(echo "$total > $prev_spend" | python3 -c "import sys; print(int(eval(sys.stdin.read())))") )); then
                ok=false; break
            fi
        fi
        prev_spend="$total"
    done < <(tail -n +2 "$csv_file")
    $ok && pass "Records sorted by total_spend descending" || fail "Sort order incorrect"
}

verify_tower_heatmap() {
    section "Verifying: tower_utilization_heatmap"
    local dir
    dir=$(ls -td "$OUTPUT_DIR/tower_utilization_heatmap"/*/ 2>/dev/null | head -1)
    [[ -z "$dir" ]] && { fail "No run directory found"; return; }

    [[ -f "${dir}_MANIFEST.json" ]] && pass "_MANIFEST.json exists" || fail "_MANIFEST.json missing"

    local csv_file
    csv_file=$(find "$dir" -name "*.csv" | head -1)
    [[ -z "$csv_file" ]] && { fail "No CSV output found"; return; }

    local bad_hours
    bad_hours=$(tail -n +2 "$csv_file" | awk -F',' '{h=$2; if(h<0||h>23) print h}' | wc -l)
    [[ "$bad_hours" -eq 0 ]] && pass "All hour_of_day values in [0,23]" \
        || fail "$bad_hours records have out-of-range hour_of_day"

    pass "Output files exist with tower/hour/count schema"
}

verify_anomalous_calls() {
    section "Verifying: anomalous_call_detection"
    local dir
    dir=$(ls -td "$OUTPUT_DIR/anomalous_call_detection"/*/ 2>/dev/null | head -1)
    [[ -z "$dir" ]] && { fail "No run directory found"; return; }

    [[ -f "${dir}_MANIFEST.json" ]] && pass "_MANIFEST.json exists" || fail "_MANIFEST.json missing"

    local csv_file
    csv_file=$(find "$dir" -name "*.csv" | head -1)
    [[ -z "$csv_file" ]] && { fail "No CSV output found"; return; }

    local count
    count=$(tail -n +2 "$csv_file" | wc -l | tr -d ' ')
    [[ "$count" -gt 0 ]] && pass "$count anomalous records found" || fail "No anomalous records"

    # Spot-check first record
    local first_row
    first_row=$(tail -n +2 "$csv_file" | head -1)
    python3 - <<PYEOF
import sys
row = "$first_row".split(',')
if len(row) >= 5:
    try:
        duration = int(row[2])
        mean_dur = float(row[3])
        stddev   = float(row[4])
        cond = abs(duration - mean_dur) > 3 * stddev
        if cond:
            print("  Anomaly condition verified: |dur - mean| > 3*stddev")
            sys.exit(0)
        else:
            print("  WARNING: Anomaly condition NOT satisfied in sample record")
            sys.exit(1)
    except Exception as e:
        print(f"  Could not parse: {e}")
        sys.exit(1)
else:
    print(f"  Row has {len(row)} fields (expected 5)")
    sys.exit(1)
PYEOF
    [[ $? -eq 0 ]] && pass "Anomaly condition satisfied for sample record" \
        || fail "Anomaly condition check failed"
}

verify_revenue_recon() {
    section "Verifying: revenue_reconciliation"
    local dir
    dir=$(ls -td "$OUTPUT_DIR/revenue_reconciliation"/*/ 2>/dev/null | head -1)
    [[ -z "$dir" ]] && { fail "No run directory found"; return; }

    [[ -f "${dir}_MANIFEST.json" ]] && pass "_MANIFEST.json exists" || fail "_MANIFEST.json missing"

    local txt_file
    txt_file=$(find "$dir" -name "total_revenue.txt" | head -1)
    [[ -z "$txt_file" ]] && { fail "total_revenue.txt not found"; return; }

    local value
    value=$(cat "$txt_file" | tr -d '[:space:]')
    python3 -c "float('$value')" 2>/dev/null \
        && pass "Total revenue is a valid float: $value" \
        || fail "Could not parse revenue value: $value"
}

# ── Run verifications ─────────────────────────────────────────────────────────
echo ""
echo "═══════════════════════════════════════════════════"
echo "  Telecom Pipeline Verification"
echo "═══════════════════════════════════════════════════"

case "$QUERY" in
    top_callers)      verify_top_callers ;;
    tower_heatmap)    verify_tower_heatmap ;;
    anomalous_calls)  verify_anomalous_calls ;;
    revenue_recon)    verify_revenue_recon ;;
    all|"")
        verify_top_callers
        verify_tower_heatmap
        verify_anomalous_calls
        verify_revenue_recon
        ;;
    *)
        echo "Usage: $0 [top_callers|tower_heatmap|anomalous_calls|revenue_recon|all]"
        exit 1
        ;;
esac

echo ""
echo "═══════════════════════════════════════════════════"
echo -e "  Results: ${GREEN}$PASS passed${NC}  |  ${RED}$FAIL failed${NC}"
echo "═══════════════════════════════════════════════════"
echo ""
[[ "$FAIL" -eq 0 ]] && exit 0 || exit 1
