import json
import os
import pathlib
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))

import daily_sequence
import pipeline


class _FakeCursor:
    def __init__(self, state_row=None, lock_sequence=(True,)):
        self.state_row = state_row
        self.lock_sequence = list(lock_sequence)
        self.lock_calls = 0
        self.executed = []
        self._last = None

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def execute(self, sql, params=None):
        self.executed.append((sql, params))
        if "pg_try_advisory_lock" in sql:
            self.lock_calls += 1
            granted = self.lock_sequence.pop(0) if self.lock_sequence else True
            self._last = (granted,)
        elif "SELECT state FROM cm_daily_runs" in sql:
            self._last = (dict(self.state_row),) if self.state_row else None
        else:
            self._last = None

    def fetchone(self):
        return self._last


class _FakeConnection:
    def __init__(self, cursor):
        self._cursor = cursor
        self.autocommit = False
        self.rollback_calls = 0
        self.closed = False

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def cursor(self):
        return self._cursor

    def rollback(self):
        self.rollback_calls += 1

    def close(self):
        self.closed = True


class RecoveryTests(unittest.TestCase):
    def test_is_signal_exit_classification(self):
        for code in (-15, -2, -9, 130, 137, 143):
            self.assertTrue(pipeline.is_signal_exit(code), f"Expected signal exit for {code}")
        for code in (0, 1, 2, 65):
            self.assertFalse(pipeline.is_signal_exit(code), f"Unexpected signal exit for {code}")

    def test_main_does_not_mark_run_failed_on_signal_or_graceful_shutdown(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_root = pathlib.Path(tmp) / "cm22"
            for exc_factory, expected_code in (
                (lambda: pipeline.GracefulShutdown(15), 143),
                (lambda: subprocess.CalledProcessError(-15, ["node"]), 143),
            ):
                state_row = {"phase": "full-submitted", "date": "2026-12-03"}
                cursor = _FakeCursor(state_row=state_row)
                conn = _FakeConnection(cursor)
                with (
                    patch.object(pipeline, "STATE_ROOT", state_root),
                    patch.object(pipeline, "connect", return_value=conn),
                    patch.object(pipeline, "process", side_effect=exc_factory()),
                    patch.object(pipeline, "save") as save_mock,
                    patch.object(sys, "argv", ["pipeline.py", "--date", "2026-12-03"]),
                ):
                    with self.assertRaises(SystemExit) as ctx:
                        pipeline.main()
                    self.assertEqual(ctx.exception.code, expected_code)
                    save_mock.assert_not_called()
                    self.assertGreaterEqual(conn.rollback_calls, 1)
                    self.assertTrue(conn.closed)

            # Genuine non-signal failure still marks the run as failed and exits 65.
            state_row = {"phase": "full-submitted", "date": "2026-12-03"}
            cursor = _FakeCursor(state_row=state_row)
            conn = _FakeConnection(cursor)
            with (
                patch.object(pipeline, "STATE_ROOT", state_root),
                patch.object(pipeline, "connect", return_value=conn),
                patch.object(pipeline, "process", side_effect=subprocess.CalledProcessError(1, ["node"])),
                patch.object(pipeline, "save") as save_mock,
                patch.object(sys, "argv", ["pipeline.py", "--date", "2026-12-03"]),
            ):
                with self.assertRaises(SystemExit) as ctx:
                    pipeline.main()
                self.assertEqual(ctx.exception.code, 65)
                save_mock.assert_called_once()
                saved_state = save_mock.call_args[0][1]
                self.assertEqual(saved_state["phase"], "failed")

    def test_clean_stale_partials_removes_only_partial_and_tmp_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp) / "snapshot"
            sid_dir = root / "data" / "cm23-2026-12-03"
            details_dir = sid_dir / "skills" / "details"
            skills_private = root / "skills.private" / "details"
            details_dir.mkdir(parents=True)
            skills_private.mkdir(parents=True)

            keep_files = [
                sid_dir / "snapshot.json",
                sid_dir / "performers.json.gz",
                details_dir / "20013.json.gz",
                root / "manifest.json",
            ]
            stale_files = [
                sid_dir / "performers.json.gz.partial",
                sid_dir / "snapshot.json.tmp-12-abcdef",
                root / "manifest.json.tmp-99-012345",
                skills_private / "20013.json.gz.partial",
            ]
            for f in keep_files + stale_files:
                f.write_bytes(b"data")

            removed = pipeline._clean_stale_partials(root)
            self.assertEqual(removed, len(stale_files))
            for f in keep_files:
                self.assertTrue(f.exists(), f"Should preserve {f}")
            for f in stale_files:
                self.assertFalse(f.exists(), f"Should remove {f}")

    def test_acquire_advisory_lock_retries_until_previous_holder_exits(self):
        cursor = _FakeCursor(lock_sequence=[False, False, True])
        with patch.object(daily_sequence.time, "sleep") as sleep_mock:
            acquired = daily_sequence.acquire_advisory_lock(
                cursor, 800023, 803, timeout_seconds=5.0, poll_interval=0.25
            )
        self.assertTrue(acquired)
        self.assertEqual(cursor.lock_calls, 3)
        self.assertEqual(sleep_mock.call_count, 2)

        # Aborts promptly when shutdown is requested while lock is held.
        held_cursor = _FakeCursor(lock_sequence=[False, False])
        self.assertFalse(
            daily_sequence.acquire_advisory_lock(
                held_cursor,
                800023,
                803,
                timeout_seconds=5.0,
                poll_interval=0.1,
                stop_requested=lambda: True,
            )
        )
        self.assertEqual(held_cursor.lock_calls, 1)

    def test_build_skill_assets_uses_current_aggregator_unless_frozen_requested(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = pathlib.Path(tmp)
            root = tmp_path / "run"
            full = root / "full"
            output = root / "snapshot"
            sid = "cm23-2026-12-03"
            details = output / "data" / sid / "skills" / "details"
            provenance_tools = root / "provenance" / "tools"
            details.mkdir(parents=True)
            provenance_tools.mkdir(parents=True)
            (output / "skills.private").mkdir(parents=True)

            (output / "manifest.json").write_text(
                json.dumps({"snapshots": [{"snapshotId": sid, "skillAnalysis": {"schemaVersion": 2}}]}),
                encoding="utf-8",
            )
            (output / "validation.json").write_text(
                json.dumps({"races": 10_000_000, "teams": 2709}),
                encoding="utf-8",
            )
            (output / "data" / sid / "skills" / "overview.json.gz").write_bytes(b"ok")
            (details / "20013.json.gz").write_bytes(b"ok")
            (output / "skills.private" / "ready.private.json").write_text(
                json.dumps({"races": 10_000_000, "teams": 2709, "skills": 1, "activations": 42}),
                encoding="utf-8",
            )
            frozen_agg = root / "provenance" / "aggregate-snapshot-skills.py"
            frozen_agg.write_text("# frozen", encoding="utf-8")

            recorded_cmds = []

            def fake_run(cmd, *, cwd=None, env=None):
                recorded_cmds.append(cmd)

            db = MagicMock()
            db.__enter__ = MagicMock(return_value=db)
            db.__exit__ = MagicMock(return_value=False)

            # Force invocation by temporarily removing ready.private.json during run.
            ready_path = output / "skills.private" / "ready.private.json"
            ready_bytes = ready_path.read_bytes()

            for use_frozen, expected_script in (
                (None, str(pipeline.PKG_ROOT / "aggregate_skills.py")),
                ("1", str(frozen_agg)),
            ):
                recorded_cmds.clear()
                ready_path.unlink(missing_ok=True)
                state = {"date": "2026-12-03", "phase": "preview"}

                def fake_run_and_restore(cmd, *, cwd=None, env=None):
                    recorded_cmds.append(cmd)
                    ready_path.write_bytes(ready_bytes)

                env_patch = {} if use_frozen is None else {"CM_USE_FROZEN_SKILL_AGGREGATOR": use_frozen}
                clean_env = {k: v for k, v in os.environ.items() if k != "CM_USE_FROZEN_SKILL_AGGREGATOR"}
                with (
                    patch.dict(os.environ, {**clean_env, **env_patch}, clear=True),
                    patch.object(pipeline, "_run_subprocess", side_effect=fake_run_and_restore),
                ):
                    pipeline.build_skill_assets(db, root, full, output, state)

                self.assertEqual(len(recorded_cmds), 1)
                self.assertEqual(recorded_cmds[0][2], expected_script)

    def test_full_budget_configuration_and_label_formatting(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(pipeline.configured_full_budget(), 30_000_000)
        with patch.dict(os.environ, {"CM20_FULL_BUDGET": "25000000"}, clear=True):
            self.assertEqual(pipeline.configured_full_budget(), 25_000_000)
        with patch.dict(os.environ, {"CM_FULL_BUDGET": "30000000", "CM20_FULL_BUDGET": "10000000"}, clear=True):
            self.assertEqual(pipeline.configured_full_budget(), 30_000_000)
        with patch.dict(os.environ, {"CM_FULL_BUDGET": "0"}, clear=True):
            with self.assertRaises(AssertionError):
                pipeline.configured_full_budget()
        self.assertEqual(pipeline.format_race_count(30_000_000), "30 million races")
        self.assertEqual(pipeline.format_race_count(25_000_000), "25 million races")
        self.assertEqual(pipeline.format_race_count(1_500_000), "1.5 million races")
        self.assertEqual(pipeline.format_race_count(30), "30 races")

    def test_build_skill_assets_propagates_and_enforces_state_full_budget(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp) / "run"
            full = root / "full"
            output = root / "snapshot"
            sid = "cm23-2026-12-06"
            details = output / "data" / sid / "skills" / "details"
            (root / "provenance" / "tools").mkdir(parents=True)
            details.mkdir(parents=True)
            (output / "skills.private").mkdir(parents=True)
            (output / "manifest.json").write_text(
                json.dumps({"snapshots": [{"snapshotId": sid, "skillAnalysis": {"schemaVersion": 2}}]}),
                encoding="utf-8",
            )
            (output / "validation.json").write_text(
                json.dumps({"races": 30_000_000, "teams": 2709}),
                encoding="utf-8",
            )
            (output / "data" / sid / "skills" / "overview.json.gz").write_bytes(b"ok")
            (details / "20013.json.gz").write_bytes(b"ok")
            ready_path = output / "skills.private" / "ready.private.json"
            ready_bytes = json.dumps({"races": 30_000_000, "teams": 2709, "skills": 1, "activations": 42}).encode("utf-8")

            captured_envs = []

            def fake_run(cmd, *, cwd=None, env=None):
                captured_envs.append(env)
                ready_path.write_bytes(ready_bytes)

            db = MagicMock()
            db.__enter__ = MagicMock(return_value=db)
            db.__exit__ = MagicMock(return_value=False)
            state = {"date": "2026-12-06", "phase": "preview", "fullBudget": 30_000_000}
            with patch.object(pipeline, "_run_subprocess", side_effect=fake_run):
                pipeline.build_skill_assets(db, root, full, output, state)

            self.assertEqual(len(captured_envs), 1)
            self.assertEqual(captured_envs[0]["CM_FULL_BUDGET"], "30000000")
            self.assertEqual(captured_envs[0]["CM20_FULL_BUDGET"], "30000000")

            # Mismatch between frozen fullBudget and validation/ready race counts must fail.
            state["fullBudget"] = 25_000_000
            with self.assertRaises(AssertionError):
                pipeline.build_skill_assets(db, root, full, output, state)


if __name__ == "__main__":
    unittest.main()
