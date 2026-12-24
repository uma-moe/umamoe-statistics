import datetime as dt
import json
import os
import pathlib
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
import campaigns
import daily_sequence


class CampaignScheduleTests(unittest.TestCase):
    def test_date_window_auto_swaps_between_concluded_and_next_campaign(self):
        schedule = {
            "cm23": {
                "cm_slug": "cm23",
                "event_id": 800005,
                "course_id": 10504,
                "season": 5,
                "weather": 1,
                "ground": 1,
                "ground_name": "good",
                "distance_index": 2,
                "surface_index": 0,
                "surface": "Turf",
                "start": "2026-12-02",
                "end": "2026-12-23",
                "course": "CM23",
                "distance": "Medium",
                "conditions": "Firm",
                "enabled": True,
            },
            "cm24": {
                "cm_slug": "cm24",
                "event_id": 800006,
                "course_id": 10811,
                "season": 1,
                "weather": 1,
                "ground": 1,
                "ground_name": "good",
                "distance_index": 3,
                "surface_index": 0,
                "surface": "Turf",
                "start": "2026-12-24",
                "end": "2027-01-12",
                "course": "CM24",
                "distance": "Long",
                "conditions": "Firm",
                "enabled": True,
            },
            "cm25": {
                "cm_slug": "cm25",
                "event_id": 800007,
                "course_id": 10901,
                "season": 1,
                "weather": 1,
                "ground": 1,
                "ground_name": "good",
                "distance_index": 1,
                "surface_index": 0,
                "surface": "Turf",
                "start": "2026-12-01",
                "course": "CM25",
                "distance": "Mile",
                "conditions": "Firm",
                "enabled": False,
            },
        }
        with patch.object(campaigns, "CAMPAIGNS", schedule), patch.dict(os.environ, {}, clear=True):
            # Before CM23 starts -> nothing active.
            self.assertEqual(campaigns.active_campaigns(study_date="2026-12-01"), [])

            # During CM23 up through inclusive end date -> only CM23 freezes.
            self.assertEqual(campaigns.active_campaigns(study_date="2026-12-02"), ["cm23"])
            self.assertEqual(campaigns.active_campaigns(study_date="2026-12-23"), ["cm23"])

            # Day after CM23 ends -> automatically swaps to CM24 for freezing.
            self.assertEqual(campaigns.active_campaigns(study_date="2026-12-24"), ["cm24"])

            # Drain mode retains ended campaigns so an in-flight final day finishes cleanly.
            self.assertEqual(
                campaigns.active_campaigns(study_date="2026-12-24", include_ended=True),
                ["cm23", "cm24"],
            )

            # Explicit override bypasses date windows.
            self.assertEqual(
                campaigns.active_campaigns("cm23", study_date="2026-12-24"),
                ["cm23"],
            )
            with patch.dict(os.environ, {"CM_ACTIVE_CAMPAIGNS": "cm25"}, clear=True):
                self.assertEqual(campaigns.active_campaigns(study_date="2026-12-24"), ["cm25"])

            # After CM24 ends -> nothing freezes.
            self.assertEqual(campaigns.active_campaigns(study_date="2027-01-13"), [])

            # next_run lets cm23-2026-12-23 finish first, and does NOT block cm24-2026-12-24
            # even though cm23 was never frozen on 2026-12-24.
            drain_campaigns = campaigns.active_campaigns(study_date="2026-12-24", include_ended=True)
            rows_inflight = [
                ("cm23", "2026-12-23", "full-submitted"),
                ("cm24", "2026-12-24", "frozen"),
            ]
            self.assertEqual(
                daily_sequence.next_run(
                    rows_inflight,
                    drain_campaigns,
                    active_on_date=campaigns.is_campaign_active_on,
                ),
                ("cm23", "2026-12-23"),
            )
            rows_after_cm23_done = [
                ("cm23", "2026-12-23", "complete"),
                ("cm24", "2026-12-24", "frozen"),
            ]
            self.assertEqual(
                daily_sequence.next_run(
                    rows_after_cm23_done,
                    drain_campaigns,
                    active_on_date=campaigns.is_campaign_active_on,
                ),
                ("cm24", "2026-12-24"),
            )

    def test_default_study_date_rolls_over_at_0800_utc(self):
        before_cutoff = dt.datetime(2026, 12, 24, 7, 59, tzinfo=dt.UTC)
        at_cutoff = dt.datetime(2026, 12, 24, 8, 0, tzinfo=dt.UTC)
        self.assertEqual(campaigns.default_study_date(before_cutoff), "2026-12-23")
        self.assertEqual(campaigns.default_study_date(at_cutoff), "2026-12-24")

    def test_load_campaigns_rejects_end_before_start(self):
        with tempfile.TemporaryDirectory() as tmp:
            bad = pathlib.Path(tmp) / "campaigns.json"
            bad.write_text(
                json.dumps(
                    {
                        "cm99": {
                            "event_id": 800099,
                            "course_id": 10504,
                            "season": 1,
                            "weather": 1,
                            "ground": 1,
                            "ground_name": "good",
                            "distance_index": 2,
                            "course": "CM99",
                            "distance": "Medium",
                            "conditions": "Firm",
                            "start": "2026-12-24",
                            "end": "2026-12-23",
                            "enabled": True,
                        }
                    }
                ),
                encoding="utf-8",
            )
            with patch.dict(os.environ, {"CM_CAMPAIGNS_FILE": str(bad)}):
                with self.assertRaisesRegex(ValueError, "precedes start date"):
                    campaigns._load_campaigns()

    def test_resource_schedule_rolls_over_on_finals_day(self):
        room_match_races = {
            "champions_meetings": [
                {
                    "champions_id": 23,
                    "start_at": "2026-12-14T22:00:00Z",
                    "end_at": "2026-12-24T21:59:59Z",
                },
                {
                    "champions_id": 24,
                    "start_at": "2027-01-03T22:00:00Z",
                    "end_at": "2027-01-13T21:59:59Z",
                },
            ]
        }
        resource_ends = campaigns.cm_end_dates_from_room_match_races(room_match_races)
        self.assertEqual(
            resource_ends,
            {
                "cm23": dt.date(2026, 12, 23),
                "cm24": dt.date(2027, 1, 12),
            },
        )

        schedule = {
            "cm23": {
                "cm_slug": "cm23",
                "start": "2026-12-02",
                "enabled": True,
            },
            "cm24": {
                "cm_slug": "cm24",
                "enabled": True,
            },
        }
        with patch.object(campaigns, "CAMPAIGNS", schedule), patch.dict(os.environ, {}, clear=True):
            self.assertEqual(
                campaigns.active_campaigns(study_date="2026-12-23", resource_end_dates=resource_ends),
                ["cm23"],
            )
            self.assertEqual(
                campaigns.active_campaigns(study_date="2026-12-24", resource_end_dates=resource_ends),
                ["cm24"],
            )
            self.assertEqual(
                campaigns.active_campaigns(study_date="2027-01-12", resource_end_dates=resource_ends),
                ["cm24"],
            )
            self.assertEqual(
                campaigns.active_campaigns(study_date="2027-01-13", resource_end_dates=resource_ends),
                [],
            )

    def test_checked_in_campaigns_json_swaps_from_cm23_to_cm24_on_finals_day(self):
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(campaigns.active_campaigns(study_date="2026-12-23"), ["cm23"])
            self.assertEqual(campaigns.active_campaigns(study_date="2026-12-24"), ["cm24"])


if __name__ == "__main__":
    unittest.main()
