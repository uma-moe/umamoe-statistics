import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
import daily_sequence


class DailySequenceTests(unittest.TestCase):
    def test_parse_args_supports_drain_and_freeze_only(self):
        drain_args = daily_sequence.parse_args(["--drain"])
        self.assertTrue(drain_args.drain)
        self.assertFalse(drain_args.freeze_only)

        freeze_args = daily_sequence.parse_args(["--freeze-only", "--date", "2026-12-02"])
        self.assertTrue(freeze_args.freeze_only)
        self.assertFalse(freeze_args.drain)
        self.assertFalse(freeze_args.overwrite)
        self.assertEqual(freeze_args.date, "2026-12-02")

        overwrite_args = daily_sequence.parse_args(["--freeze-only", "--overwrite", "--date", "2026-12-03"])
        self.assertTrue(overwrite_args.freeze_only)
        self.assertTrue(overwrite_args.overwrite)
        self.assertEqual(overwrite_args.date, "2026-12-03")

        with self.assertRaises(SystemExit):
            daily_sequence.parse_args(["--freeze-only", "--drain"])

        with self.assertRaises(SystemExit):
            daily_sequence.parse_args(["--drain", "--overwrite"])

        with self.assertRaises(SystemExit):
            daily_sequence.parse_args(["--overwrite"])

    def test_next_run_respects_campaign_priority_and_completion(self):
        campaigns = ["cm22", "cm23"]
        rows = [
            ("cm22", "2026-12-02", "frozen"),
            ("cm23", "2026-12-02", "frozen"),
        ]
        self.assertEqual(daily_sequence.next_run(rows, campaigns), ("cm22", "2026-12-02"))

        done_rows = [
            ("cm22", "2026-12-02", "complete"),
            ("cm23", "2026-12-02", "frozen"),
        ]
        self.assertEqual(daily_sequence.next_run(done_rows, campaigns), ("cm23", "2026-12-02"))


if __name__ == "__main__":
    unittest.main()
