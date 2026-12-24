#!/bin/sh
set -eu

MODE="${CM_RUN_MODE:-scheduled}"
FREEZE_UTC_HOUR="${CM_FREEZE_UTC_HOUR:-8}"
DRAIN_INTERVAL_SECONDS="${CM_DRAIN_INTERVAL_SECONDS:-300}"
STOPPED=0
ACTIVE_PID=""

handle_signal() {
    STOPPED=1
    if [ -n "$ACTIVE_PID" ]; then
        kill -TERM "$ACTIVE_PID" 2>/dev/null || true
    fi
}

trap handle_signal INT TERM

run_interruptible() {
    "$@" &
    ACTIVE_PID="$!"
    rc=0
    while true; do
        wait "$ACTIVE_PID" && rc=0 || rc=$?
        if [ "$STOPPED" -eq 1 ] && kill -0 "$ACTIVE_PID" 2>/dev/null; then
            continue
        fi
        break
    done
    ACTIVE_PID=""
    return "$rc"
}

list_active_campaigns() {
    if [ -n "${CM_DAILY_CAMPAIGN:-}" ]; then
        printf '%s\n' "$CM_DAILY_CAMPAIGN"
        return 0
    fi
    python -c 'from cm_daily.campaigns import active_campaigns, load_resource_cm_end_dates; print(" ".join(active_campaigns(resource_end_dates=load_resource_cm_end_dates())))'
}

run_freeze() {
    if [ -n "${CM_STUDY_DATE:-}" ]; then
        run_interruptible python -m cm_daily.daily_sequence --freeze-only --date "$CM_STUDY_DATE"
    else
        run_interruptible python -m cm_daily.daily_sequence --freeze-only
    fi
}

run_overwrite_freeze() {
    if [ -n "${CM_STUDY_DATE:-}" ]; then
        run_interruptible python -m cm_daily.daily_sequence --freeze-only --overwrite --date "$CM_STUDY_DATE"
    else
        run_interruptible python -m cm_daily.daily_sequence --freeze-only --overwrite
    fi
}

run_drain() {
    run_interruptible python -m cm_daily.daily_sequence --drain
}

case "$MODE" in
    fetch-resources)
        exec python -c 'import json; from cm_daily.resources import fetch_and_freeze; print(json.dumps(fetch_and_freeze()), flush=True)'
        ;;
    ingest-only)
        for campaign in $(list_active_campaigns); do
            run_interruptible python -m cm_daily.lobby_ingest --campaign "$campaign"
            if [ "$STOPPED" -eq 1 ]; then
                exit 0
            fi
        done
        ;;
    freeze)
        run_freeze
        ;;
    overwrite-freeze)
        run_overwrite_freeze
        ;;
    drain)
        run_drain
        ;;
    once)
        run_freeze
        if [ "$STOPPED" -eq 1 ]; then
            exit 0
        fi
        run_drain
        ;;
    overwrite-once)
        run_overwrite_freeze
        if [ "$STOPPED" -eq 1 ]; then
            exit 0
        fi
        run_drain
        ;;
    backfill)
        run_interruptible python -u -m cm_daily.backfill_catalogue
        ;;
    backfill-snapshot-owners)
        run_interruptible python -u -m cm_daily.backfill_snapshot_owners
        ;;
    backfill-skill-points)
        run_interruptible python -u -m cm_daily.backfill_skill_points
        ;;
    backfill-support-card-usage)
        run_interruptible python -u -m cm_daily.backfill_support_card_usage
        ;;
    backfill-team-aliases)
        run_interruptible python -u -m cm_daily.backfill_team_aliases
        ;;
    retire-catalogues)
        run_interruptible python -u -m cm_daily.catalogue_retention --apply
        ;;
    scheduled)
        last_freeze_date=""
        while [ "$STOPPED" -eq 0 ]; do
            utc_date="$(date -u +%Y-%m-%d)"
            utc_hour="$(date -u +%H)"
            utc_hour="${utc_hour#0}"
            utc_hour="${utc_hour:-0}"
            if [ "$utc_hour" -ge "$FREEZE_UTC_HOUR" ] && [ "$last_freeze_date" != "$utc_date" ]; then
                if run_freeze; then
                    last_freeze_date="$utc_date"
                elif [ "$STOPPED" -eq 0 ]; then
                    echo "{\"phase\":\"scheduled-freeze-error\",\"date\":\"$utc_date\"}" >&2
                fi
            fi
            if [ "$STOPPED" -eq 1 ]; then
                break
            fi
            if ! run_drain; then
                if [ "$STOPPED" -eq 0 ]; then
                    echo "{\"phase\":\"scheduled-drain-error\",\"date\":\"$utc_date\"}" >&2
                fi
            fi
            if [ "$STOPPED" -eq 1 ]; then
                break
            fi
            run_interruptible sleep "$DRAIN_INTERVAL_SECONDS" || true
        done
        ;;
    *)
        echo "Unsupported CM_RUN_MODE: $MODE" >&2
        exit 2
        ;;
esac
