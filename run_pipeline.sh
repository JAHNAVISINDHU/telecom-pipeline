#!/usr/bin/env bash
# =============================================================================
# run_pipeline.sh  —  Telecom CDR Analytics Pipeline Entry Point
#
# Works on: Linux, macOS, Windows Git Bash, Windows WSL
#
# Usage:
#   ./run_pipeline.sh <query>
#   bash run_pipeline.sh <query>          # Windows Git Bash
#
# Queries:  top_callers | tower_heatmap | anomalous_calls | revenue_recon
# =============================================================================

set -euo pipefail

# ── Colours (disabled on plain Windows CMD — use Git Bash or WSL) ─────────────
RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'
CYAN='\033[0;36m'; BLUE='\033[0;34m'; NC='\033[0m'

info()    { echo -e "${CYAN}[INFO]${NC}  $*"; }
success() { echo -e "${GREEN}[OK]${NC}    $*"; }
warn()    { echo -e "${YELLOW}[WARN]${NC}  $*"; }
error()   { echo -e "${RED}[ERROR]${NC} $*" >&2; }

# ── Argument check ─────────────────────────────────────────────────────────────
if [[ $# -lt 1 ]]; then
    error "No query specified."
    echo ""
    echo "Usage: bash run_pipeline.sh <query>"
    echo ""
    echo "  top_callers      → top 100 callers by spend"
    echo "  tower_heatmap    → calls per tower per hour"
    echo "  anomalous_calls  → duration > 3σ anomaly detection"
    echo "  revenue_recon    → total revenue sum"
    exit 1
fi

LOGICAL_QUERY="$1"

# ── Query → DAG mapping ────────────────────────────────────────────────────────
case "$LOGICAL_QUERY" in
    top_callers)
        DAG_ID="top_callers_by_spend_dag"
        OUTPUT_SUBDIR="top_callers_by_spend"
        ;;
    tower_heatmap)
        DAG_ID="tower_utilization_heatmap_dag"
        OUTPUT_SUBDIR="tower_utilization_heatmap"
        ;;
    anomalous_calls)
        DAG_ID="anomalous_call_detection_dag"
        OUTPUT_SUBDIR="anomalous_call_detection"
        ;;
    revenue_recon)
        DAG_ID="revenue_reconciliation_dag"
        OUTPUT_SUBDIR="revenue_reconciliation"
        ;;
    *)
        error "Unknown query: '$LOGICAL_QUERY'"
        echo "Valid queries: top_callers | tower_heatmap | anomalous_calls | revenue_recon"
        exit 1
        ;;
esac

# ── Generate run ID ────────────────────────────────────────────────────────────
RUN_ID="$(date -u +%Y%m%d_%H%M%S)"

echo ""
echo -e "${BLUE}══════════════════════════════════════════════════${NC}"
echo -e "${BLUE}  Telecom CDR Analytics Pipeline${NC}"
echo -e "${BLUE}══════════════════════════════════════════════════${NC}"
echo ""
info "Query           : $LOGICAL_QUERY"
info "DAG             : $DAG_ID"
info "Run ID          : $RUN_ID"
info "Expected output : output/$OUTPUT_SUBDIR/$RUN_ID/"
echo ""

# ── Check containers are running ───────────────────────────────────────────────
info "Checking containers..."

SCHEDULER="airflow-scheduler"
WEBSERVER="airflow-webserver"

if ! docker ps --format '{{.Names}}' 2>/dev/null | grep -q "^${SCHEDULER}$"; then
    error "Container '${SCHEDULER}' not found."
    error "Start the stack first:  docker-compose up -d"
    exit 1
fi

# ── Wait for webserver health ──────────────────────────────────────────────────
info "Waiting for Airflow webserver..."
MAX_WAIT=120; WAITED=0
until docker exec "$WEBSERVER" curl -sf http://localhost:8080/health >/dev/null 2>&1; do
    if [[ $WAITED -ge $MAX_WAIT ]]; then
        error "Webserver not healthy after ${MAX_WAIT}s"
        exit 1
    fi
    sleep 5; WAITED=$((WAITED+5))
    info "  Still waiting... (${WAITED}s)"
done
success "Airflow webserver is healthy."

# ── Create output dir on host ──────────────────────────────────────────────────
mkdir -p "output/${OUTPUT_SUBDIR}/${RUN_ID}"

# ── Trigger DAG ───────────────────────────────────────────────────────────────
info "Triggering DAG: $DAG_ID ..."

docker exec "$SCHEDULER" \
    airflow dags trigger \
    -r "$RUN_ID" \
    --conf "{\"run_id\":\"${RUN_ID}\"}" \
    "$DAG_ID"

success "DAG '$DAG_ID' triggered  (run_id=$RUN_ID)"
echo ""

# ── Poll for completion ────────────────────────────────────────────────────────
info "Monitoring DAG run (timeout 10 min)..."
MAX_POLL=600; ELAPSED=0; LAST_STATE=""

while [[ $ELAPSED -lt $MAX_POLL ]]; do
    sleep 10; ELAPSED=$((ELAPSED+10))

    STATE=$(docker exec "$SCHEDULER" \
        airflow dags list-runs \
        --dag-id "$DAG_ID" \
        --output plain 2>/dev/null \
        | grep "$RUN_ID" \
        | awk '{print $NF}' \
        | head -1 || echo "queued")

    [[ "$STATE" != "$LAST_STATE" ]] && { info "  State: $STATE  (${ELAPSED}s elapsed)"; LAST_STATE="$STATE"; }

    case "$STATE" in
        success)
            echo ""
            success "══════════════════════════════════════"
            success " Pipeline run SUCCEEDED!"
            success "══════════════════════════════════════"
            echo ""
            info "Output : output/$OUTPUT_SUBDIR/$RUN_ID/"
            echo ""
            MANIFEST="output/${OUTPUT_SUBDIR}/${RUN_ID}/_MANIFEST.json"
            if [[ -f "$MANIFEST" ]]; then
                success "_MANIFEST.json:"
                cat "$MANIFEST"
                echo ""
            else
                warn "_MANIFEST.json not yet synced. Check:"
                warn "  docker exec airflow-webserver cat /output/$OUTPUT_SUBDIR/$RUN_ID/_MANIFEST.json"
            fi
            exit 0
            ;;
        failed)
            echo ""
            error "Pipeline run FAILED."
            error "Airflow UI: http://localhost:8080"
            exit 1
            ;;
    esac
done

error "Timed out. Check Airflow UI: http://localhost:8080"
exit 1
