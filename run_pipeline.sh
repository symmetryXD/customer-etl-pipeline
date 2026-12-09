#!/usr/bin/env bash
# Run the whole pipeline: (generate data if needed) -> extract -> transform -> load.
#
#   ./run_pipeline.sh                # use existing data/raw (generated on first run)
#   ./run_pipeline.sh --regen        # regenerate fresh messy sample data first
#   ./run_pipeline.sh --no-mongo     # skip MongoDB (Parquet + quarantine + run log only)
#   ./run_pipeline.sh --regen --no-mongo
#
# Needs uv (https://docs.astral.sh/uv/). Dependencies are installed automatically.
# Environment: MONGO_URI, MONGO_DB, PII_SALT, ROWS, SEED
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
ROWS="${ROWS:-1000}"
SEED="${SEED:-42}"
RAW_DIR="data/raw"
OUT_DIR="data/output"

REGEN=0
PIPELINE_ARGS=()
for arg in "$@"; do
  case "$arg" in
    --regen) REGEN=1 ;;
    -h|--help) sed -n '2,9p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) PIPELINE_ARGS+=("$arg") ;;
  esac
done

log() { printf '[%s] %s\n' "$(date +%H:%M:%S)" "$*"; }

command -v uv >/dev/null 2>&1 || {
  echo "ERROR: uv not found. Install it with: curl -LsSf https://astral.sh/uv/install.sh | sh" >&2
  exit 1
}

if [[ "$REGEN" -eq 1 ]] || ! compgen -G "$RAW_DIR/customers_*" >/dev/null; then
  log "Generating $ROWS synthetic customers (seed $SEED) into $RAW_DIR"
  uv run --quiet etl-generate --rows "$ROWS" --out-dir "$RAW_DIR" --seed "$SEED" >/dev/null
fi

log "Running ETL pipeline"
uv run --quiet etl-pipeline --raw-dir "$RAW_DIR" --out-dir "$OUT_DIR" ${PIPELINE_ARGS[@]+"${PIPELINE_ARGS[@]}"}
log "Done. Outputs in $OUT_DIR/"
