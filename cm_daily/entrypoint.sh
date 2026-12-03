#!/bin/sh
set -eu

MODE="${CM_RUN_MODE:-scheduled}"
FREEZE_UTC_HOUR="${CM_FREEZE_UTC_HOUR:-8}"
DRAIN_INTERVAL_SECONDS="${CM_DRAIN_INTERVAL_SECONDS:-300}"
STOPPED=0
SLEEP_PID=""

handle_signal() {
    STOPPED=1
    if [ -n "$SLEEP_PID" ]; then
        kill "$SLEEP_PID" 2>/dev/null || true
    fi
}

trap handle_signal INT TERM

list_active_campaigns() {
    if [ -n "${CM_DAILY_CAMPAIGN:-}" ]; then
        printf '%s\n' "$CM_DAILY_CAMPAIGN"
        return 0
    fi
    python -c 'from cm_daily.campaigns import active_campaigns; print(" ".join(active_campaigns()))'
}

run_freeze() {
    if [ -n "${CM_STUDY_DATE:-}" ]; then
        python -m cm_daily.daily_sequence --freeze-only --date "$CM_STUDY_DATE"
    else
        python -m cm_daily.daily_sequence --freeze-only
    fi
}

run_overwrite_freeze() {
    if [ -n "${CM_STUDY_DATE:-}" ]; then
        python -m cm_daily.daily_sequence --freeze-only --overwrite --date "$CM_STUDY_DATE"
    else
        python -m cm_daily.daily_sequence --freeze-only --overwrite
    fi
}

run_drain() {
    python -m cm_daily.daily_sequence --drain
}

case "$MODE" in
    fetch-resources)
        exec python -c 'import json; from cm_daily.resources import fetch_and_freeze; print(json.dumps(fetch_and_freeze()), flush=True)'
        ;;
    ingest-only)
        for campaign in $(list_active_campaigns); do
            python -m cm_daily.lobby_ingest --campaign "$campaign"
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
        run_drain
        ;;
    overwrite-once)
        run_overwrite_freeze
        run_drain
        ;;
    scheduled)
        last_freeze_date=""
        while [ "$STOPPED" -eq 0 ]; do
            utc_date="$(date -u +%Y-%m-%d)"
            utc_hour="$(expr "$(date -u +%H)" + 0)"
            if [ "$utc_hour" -ge "$FREEZE_UTC_HOUR" ] && [ "$last_freeze_date" != "$utc_date" ]; then
                if run_freeze; then
                    last_freeze_date="$utc_date"
                else
                    echo "{\"phase\":\"scheduled-freeze-error\",\"date\":\"$utc_date\"}" >&2
                fi
            fi
            if [ "$STOPPED" -eq 1 ]; then
                break
            fi
            if ! run_drain; then
                echo "{\"phase\":\"scheduled-drain-error\",\"date\":\"$utc_date\"}" >&2
            fi
            if [ "$STOPPED" -eq 1 ]; then
                break
            fi
            sleep "$DRAIN_INTERVAL_SECONDS" &
            SLEEP_PID="$!"
            wait "$SLEEP_PID" || true
            SLEEP_PID=""
        done
        ;;
    *)
        echo "Unsupported CM_RUN_MODE: $MODE" >&2
        exit 2
        ;;
esac
