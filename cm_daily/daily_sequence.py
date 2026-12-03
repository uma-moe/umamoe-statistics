"""08:00 UTC daily freeze and drain coordinator across active config-driven campaigns."""
from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import json
import os
import pathlib
import signal
import subprocess
import sys
import time
import psycopg2

try:
    from .campaigns import active_campaigns, campaign_environment
except ImportError:
    from campaigns import active_campaigns, campaign_environment


class _GracefulExit(BaseException):
    pass


_shutdown_signal: int | None = None


def _install_signal_handlers() -> None:
    global _shutdown_signal
    _shutdown_signal = None

    def _handle(signum, _frame):
        global _shutdown_signal
        _shutdown_signal = signum
        raise _GracefulExit(signum)

    for sig_name in ("SIGTERM", "SIGINT"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            signal.signal(sig, _handle)


def acquire_advisory_lock(
    cursor,
    key1: int,
    key2: int,
    *,
    timeout_seconds: float = 15.0,
    poll_interval: float = 1.0,
    stop_requested=None,
) -> bool:
    deadline = time.monotonic() + max(0.0, timeout_seconds)
    while True:
        cursor.execute("SELECT pg_try_advisory_lock(%s, %s)", (key1, key2))
        row = cursor.fetchone()
        if row and row[0]:
            return True
        if stop_requested and stop_requested():
            return False
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        time.sleep(min(poll_interval, remaining))


def acquire_advisory_locks(
    cursor,
    key1: int,
    key2_a: int,
    key2_b: int,
    *,
    timeout_seconds: float = 15.0,
    poll_interval: float = 1.0,
    stop_requested=None,
) -> bool:
    deadline = time.monotonic() + max(0.0, timeout_seconds)
    while True:
        cursor.execute(
            "SELECT pg_try_advisory_lock(%s, %s) AND pg_try_advisory_lock(%s, %s)",
            (key1, key2_a, key1, key2_b),
        )
        row = cursor.fetchone()
        if row and row[0]:
            return True
        cursor.execute(
            "SELECT pg_advisory_unlock(%s, %s), pg_advisory_unlock(%s, %s)",
            (key1, key2_a, key1, key2_b),
        )
        if stop_requested and stop_requested():
            return False
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return False
        time.sleep(min(poll_interval, remaining))


def run_campaign(campaign: str, date: str, freeze: bool = False, overwrite: bool = False) -> None:
    args = [sys.executable, "-u", str(pathlib.Path(__file__).with_name("pipeline.py")), "--date", date]
    if freeze:
        args.append("--freeze-only")
    if overwrite:
        args.append("--overwrite")
    proc = subprocess.Popen(args, env={**os.environ, **campaign_environment(campaign)})
    try:
        rc = proc.wait()
    except BaseException:
        if proc.poll() is None:
            try:
                proc.terminate()
            except OSError:
                pass
            try:
                proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        raise
    if rc != 0:
        raise subprocess.CalledProcessError(rc, args)


def next_run(rows: list[tuple[str, str, str]], campaigns: list[str]) -> tuple[str, str] | None:
    states = {(campaign, date): phase for campaign, date, phase in rows}
    pending = sorted(
        (date, campaigns.index(campaign), campaign)
        for campaign, date, phase in rows
        if campaign in campaigns and phase not in ("complete", "failed", "preview-ready")
    )
    for date, priority, campaign in pending:
        if any(states.get((previous, date)) != "complete" for previous in campaigns[:priority]):
            return None
        return campaign, date
    return None


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--freeze-only", action="store_true")
    mode.add_argument("--drain", action="store_true")
    parser.add_argument("--overwrite", action="store_true")
    parser.add_argument("--date")
    parser.add_argument(
        "--campaigns",
        help="Comma-separated campaign IDs (default: CM_DAILY_CAMPAIGN or enabled in campaigns.json)",
    )
    args = parser.parse_args(argv)
    if args.overwrite and not args.freeze_only:
        parser.error("--overwrite requires --freeze-only")
    return args


def main() -> None:
    args = parse_args()
    _install_signal_handlers()

    selected_campaigns = args.campaigns or os.environ.get("CM_DAILY_CAMPAIGN")
    campaigns = active_campaigns(selected_campaigns)
    if not campaigns:
        print(json.dumps({"sequenceIdle": True, "reason": "no active campaigns"}), flush=True)
        return

    now = dt.datetime.now(dt.UTC)
    date = args.date or (now.date() if now.hour >= 8 else now.date() - dt.timedelta(days=1)).isoformat()
    if dt.datetime.fromisoformat(date + "T08:00:00+00:00") > now:
        raise AssertionError("Future cutoff")

    dsn = os.environ.get("CM_DATABASE_URL") or os.environ.get("DATABASE_URL")
    if not dsn:
        raise RuntimeError("Set CM_DATABASE_URL or DATABASE_URL")

    with contextlib.closing(
        psycopg2.connect(
            dsn,
            application_name="cm-daily-sequence",
            options="-c search_path=cm_analytics,public",
            keepalives=1,
            keepalives_idle=30,
            keepalives_interval=10,
            keepalives_count=3,
        )
    ) as db:
        db.autocommit = True
        with db.cursor() as c:
            if args.overwrite:
                if not acquire_advisory_locks(
                    c,
                    800023,
                    802,
                    803,
                    stop_requested=lambda: _shutdown_signal is not None,
                ):
                    if _shutdown_signal is not None:
                        sys.exit(128 + _shutdown_signal)
                    raise RuntimeError("CM daily sequence is currently running; refusing to overwrite")
            else:
                if not acquire_advisory_lock(
                    c,
                    800023,
                    802 if args.freeze_only else 803,
                    stop_requested=lambda: _shutdown_signal is not None,
                ):
                    if _shutdown_signal is not None:
                        sys.exit(128 + _shutdown_signal)
                    return

        if args.freeze_only:
            for campaign in campaigns:
                run_campaign(campaign, date, freeze=True, overwrite=args.overwrite)
            return

        while True:
            with db.cursor() as c:
                c.execute(
                    """
                    SELECT campaign_id, study_date::text, state->>'phase'
                    FROM cm_analytics.cm_daily_runs
                    WHERE COALESCE(state->>'publicationMode', 'live') != 'preview'
                      AND campaign_id = ANY(%s)
                    """,
                    (campaigns,),
                )
                rows = c.fetchall()
            next_job = next_run(rows, campaigns)
            if not next_job:
                blocked = [
                    (campaign, d, phase)
                    for campaign, d, phase in rows
                    if campaign in campaigns and phase not in ("complete", "failed", "preview-ready")
                ]
                print(json.dumps({"sequenceIdle": True, "blockedRuns": blocked}), flush=True)
                return
            campaign, run_date = next_job
            print(json.dumps({"sequenceNext": campaign, "date": run_date}), flush=True)
            run_campaign(campaign, run_date)


if __name__ == "__main__":
    try:
        main()
    except (_GracefulExit, KeyboardInterrupt):
        sys.exit(128 + (_shutdown_signal or getattr(signal, "SIGINT", 2)))
    except subprocess.CalledProcessError as error:
        if _shutdown_signal is not None:
            sys.exit(128 + _shutdown_signal)
        sys.exit(error.returncode)
