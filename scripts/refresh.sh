#!/usr/bin/env bash
# Monthly full refresh: take a new snapshot of thelook_ecommerce, rebuild the landing zone and
# the raw tables from it, then build dev. Production is updated afterwards by running the Deploy
# workflow on GitHub (Actions > Deploy > Run workflow).
#
# Why a full refresh: Google regenerates thelook_ecommerce every day. Each copy reaches the current
# date, but its whole history is generated again, so a newer copy cannot be appended to the raw
# tables already loaded.
#
# Steps, in order: snapshot, reset, batch0, replay, load, dbt. Only reset deletes anything, and it
# runs after the new snapshot has been taken, so a failed snapshot leaves the current data intact.
#
# Usage (from anywhere in the repo):
#   scripts/refresh.sh                    # every step; asks before deleting anything
#   scripts/refresh.sh --yes              # no question, for a detached run:
#       nohup scripts/refresh.sh --yes > /dev/null 2>&1 &
#       tail -f data/refresh_*.log
#   scripts/refresh.sh --from load        # resume at a step after a failure
#   scripts/refresh.sh --end 2027-01-05   # replay up to another day (default: today, UTC)
#   scripts/refresh.sh --skip-dbt         # stop after loading

set -Eeuo pipefail

# Fixed replay start: every batch's window is counted from it. Change it only together with a
# full refresh, and only once the generator's memory use allows a later batch 0.
REPLAY_START="2025-01-01"
STEPS=(snapshot reset batch0 replay load dbt)

usage() { sed -n '2,/^$/p' "$0" | sed 's/^# \{0,1\}//'; }
log() { printf '[%s] %s\n' "$(date -u +'%F %T UTC')" "$*"; }
die() { log "ERROR: $*"; exit 1; }
py() { uv run --frozen python "$@"; }

# ---- options ----------------------------------------------------------------------------------
FROM="snapshot"
END_DATE="$(date -u +%F)"
ASSUME_YES=false
SKIP_DBT=false
while (($#)); do
    case "$1" in
        --from) FROM="${2:?--from needs a step name}"; shift 2 ;;
        --end) END_DATE="${2:?--end needs a date}"; shift 2 ;;
        --yes) ASSUME_YES=true; shift ;;
        --skip-dbt) SKIP_DBT=true; shift ;;
        -h | --help) usage; exit 0 ;;
        *) echo "Unknown option: $1" >&2; usage >&2; exit 2 ;;
    esac
done

from_index=-1
for i in "${!STEPS[@]}"; do [[ "${STEPS[$i]}" == "$FROM" ]] && from_index=$i; done
((from_index >= 0)) || { echo "--from must be one of: ${STEPS[*]}" >&2; exit 2; }

[[ "$(date -u -d "$END_DATE" +%F 2>/dev/null)" == "$END_DATE" ]] \
    || { echo "--end must be a date as YYYY-MM-DD" >&2; exit 2; }
[[ ! "$END_DATE" < "$REPLAY_START" ]] \
    || { echo "--end must not be before the replay start ($REPLAY_START)" >&2; exit 2; }

# True if a step is at or after --from and not skipped.
runs() {
    local i
    for i in "${!STEPS[@]}"; do [[ "${STEPS[$i]}" == "$1" ]] && break; done
    ((i >= from_index)) || return 1
    [[ "$1" == "dbt" && "$SKIP_DBT" == true ]] && return 1
    return 0
}

# ---- setup ------------------------------------------------------------------------------------
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"
mkdir -p data
LOG="data/refresh_$(date -u +%Y%m%d_%H%M%S).log"
exec > >(tee -a "$LOG") 2>&1

current_step="checks"
trap 'log "Failed during step \"$current_step\". Fix the cause, then rerun with: scripts/refresh.sh --from $current_step"' ERR

# Every name and path comes from the project's Settings (.env), so nothing is repeated here.
command -v uv >/dev/null || die "uv not found"
command -v bq >/dev/null || die "bq not found: install the Google Cloud CLI"
cfg_out="$(py -c 'from ecom_pipeline.config import Settings
s = Settings()
print(s.require_gcp_project()); print(s.raw_dataset); print(s.duckdb_path); print(s.landing_dir)')"
mapfile -t cfg <<< "$cfg_out"
PROJECT="${cfg[0]}"
RAW_DATASET="${cfg[1]}"
SNAPSHOT="${cfg[2]}"
LANDING_DIR="${cfg[3]}"
NEW_SNAPSHOT="${SNAPSHOT%.duckdb}.new.duckdb"
OLD_SNAPSHOT="${SNAPSHOT%.duckdb}.replaced_$(date -u +%Y%m%d_%H%M%S).duckdb"

bq show "$PROJECT:$RAW_DATASET" >/dev/null \
    || die "Cannot read $RAW_DATASET with bq: check 'gcloud auth login' and GCP_PROJECT"

# Table names in the raw dataset, one per line (none if it is empty).
raw_tables() {
    local json
    json="$(bq ls --max_results=10000 --format=json "$PROJECT:$RAW_DATASET")"
    [[ -n "$json" ]] || return 0
    py -c 'import json, sys
for table in json.load(sys.stdin):
    print(table["tableReference"]["tableId"])' <<< "$json"
}

to_run=()
for step in "${STEPS[@]}"; do runs "$step" && to_run+=("$step"); done
log "Refresh plan"
log "  project and raw dataset: $PROJECT:$RAW_DATASET"
log "  snapshot:                $SNAPSHOT"
log "  landing zone:            $LANDING_DIR"
log "  replay:                  $REPLAY_START up to $END_DATE"
log "  steps:                   ${to_run[*]}"
log "  log file:                $LOG"
log "  free disk space:         $(df -h --output=avail "$REPO_ROOT/data" | tail -1 | tr -d ' ')"

if runs reset; then
    log "The reset step will delete the landing zone and these tables in $RAW_DATASET (the dataset itself is kept):"
    tables_now="$(raw_tables)"
    if [[ -n "$tables_now" ]]; then
        while read -r table; do log "    $table"; done <<< "$tables_now"
    else
        log "    (none)"
    fi
    log "The current snapshot will be kept as $OLD_SNAPSHOT."
    if [[ "$ASSUME_YES" != true ]]; then
        read -r -p "Type the raw dataset name ($RAW_DATASET) to continue: " answer \
            || die "No answer. For a detached run, pass --yes."
        [[ "$answer" == "$RAW_DATASET" ]] || die "Not confirmed. Nothing was changed."
    fi
fi

# ---- steps ------------------------------------------------------------------------------------
if runs snapshot; then
    current_step="snapshot"
    log "Step snapshot: copying the source into $NEW_SNAPSHOT"
    rm -f "$NEW_SNAPSHOT" "$NEW_SNAPSHOT.wal"           # leftovers from a failed run
    DUCKDB_PATH="$NEW_SNAPSHOT" py -m ecom_pipeline.generator.snapshot
fi

if runs reset; then
    current_step="reset"
    log "Step reset"
    [[ -f "$NEW_SNAPSHOT" ]] || die "No new snapshot at $NEW_SNAPSHOT. Start again from the snapshot step."
    if [[ -f "$SNAPSHOT" ]]; then
        mv "$SNAPSHOT" "$OLD_SNAPSHOT"
        log "Kept the previous snapshot as $OLD_SNAPSHOT (delete it yourself when no longer needed)"
    fi
    mv "$NEW_SNAPSHOT" "$SNAPSHOT"
    log "The new snapshot is now $SNAPSHOT"

    case "$LANDING_DIR" in
        "" | "/" | "$HOME" | "$REPO_ROOT") die "Refusing to delete '$LANDING_DIR'. Check LANDING_DIR in .env." ;;
    esac
    rm -rf "$LANDING_DIR"
    log "Deleted the landing zone"

    # Drop the tables, never the dataset: the access grants for the CI and prod service accounts
    # are set on the dataset and would be lost with it.
    while read -r table; do
        [[ -n "$table" ]] || continue
        bq rm -f -t "$PROJECT:$RAW_DATASET.$table"
        log "Dropped $RAW_DATASET.$table"
    done <<< "$(raw_tables)"
fi

if runs batch0; then
    current_step="batch0"
    log "Step batch0: all history before $REPLAY_START as one batch"
    py -m ecom_pipeline.generator.runner --start "$REPLAY_START" --end "$REPLAY_START"
fi

if runs replay; then
    current_step="replay"
    log "Step replay: one batch per day from $REPLAY_START up to $END_DATE (batches already written are skipped)"
    py -m ecom_pipeline.generator.runner --start "$REPLAY_START" --end "$END_DATE"
fi

if runs load; then
    current_step="load"
    log "Step load: every landed batch not loaded yet"
    py -m ecom_pipeline.loader
    log "Batches still waiting to load (expect none):"
    py -m ecom_pipeline.loader --dry-run
fi

if runs dbt; then
    current_step="dbt"
    log "Step dbt: build and test dev"
    (cd dbt/ecommerce_analytics && uv run --frozen dbt build --static-analysis strict)
fi

# ---- done -------------------------------------------------------------------------------------
current_step="done"
expiry="$(bq show --format=json "$PROJECT:$RAW_DATASET.orders" 2>/dev/null | py -c 'import json, sys
from datetime import datetime, timezone
ms = json.load(sys.stdin).get("expirationTime")
print(datetime.fromtimestamp(int(ms) / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M UTC") if ms else "never")' || echo "unknown")"
log "Refresh finished in $((SECONDS / 60)) minutes. Raw tables expire: $expiry"
log "Next: on GitHub, Actions > Deploy > Run workflow (branch main), then refresh the dashboard's data."