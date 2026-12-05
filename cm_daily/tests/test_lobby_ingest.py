import contextlib
import datetime as dt
import json
import pathlib
import sqlite3
import sys
import tempfile
import unittest
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
import campaigns
import lobby_ingest


def _make_trained_chara(viewer_id: int, trained_id: int, card_id: int) -> dict:
    return {
        "viewer_id": viewer_id,
        "trained_chara_id": trained_id,
        "card_id": card_id,
        "running_style": 1,
        "speed": 1400,
        "stamina": 1100,
        "power": 1200,
        "guts": 900,
        "wiz": 1000,
        "wins": 5,
        "fans": 250000,
        "rank_score": 28000,
        "proper_distance_short": 4,
        "proper_distance_mile": 7,
        "proper_distance_middle": 7,
        "proper_distance_long": 3,
        "proper_running_style_nige": 7,
        "proper_running_style_senko": 5,
        "proper_running_style_sashi": 3,
        "proper_running_style_oikomi": 1,
        "proper_ground_turf": 7,
        "proper_ground_dirt": 2,
        "skill_array": [{"skill_id": 20013, "level": 1}],
        "support_card_list": [],
        "succession_chara_array": [],
    }


def _create_roombot_db(path: pathlib.Path, campaign: str) -> None:
    cfg = campaigns.CAMPAIGNS[campaign]
    room_info = {
        "room_id": 101,
        "race_instance_id": cfg["event_id"],
        "season": cfg["season"],
        "weather": cfg["weather"],
        "ground_condition": cfg["ground"],
        "entry_num": 9,
    }
    wrong_weather_info = {**room_info, "room_id": 102, "weather": cfg["weather"] + 1}

    with contextlib.closing(sqlite3.connect(path)) as db:
        db.executescript(
            """
            CREATE TABLE rooms (
                room_id INTEGER PRIMARY KEY,
                race_instance_id INTEGER,
                season INTEGER,
                weather INTEGER,
                ground_condition INTEGER,
                entry_num INTEGER,
                current_entry_num INTEGER,
                register_time TEXT,
                start_time TEXT,
                first_read_at INTEGER NOT NULL,
                last_read_at INTEGER NOT NULL,
                reads INTEGER NOT NULL DEFAULT 1,
                room_info TEXT NOT NULL
            );
            CREATE TABLE room_users (
                room_id INTEGER NOT NULL,
                viewer_id INTEGER NOT NULL,
                first_read_at INTEGER NOT NULL,
                last_read_at INTEGER NOT NULL,
                user_info TEXT NOT NULL,
                PRIMARY KEY (room_id, viewer_id)
            );
            CREATE TABLE room_entries (
                room_id INTEGER NOT NULL,
                viewer_id INTEGER NOT NULL,
                trained_chara_id INTEGER NOT NULL,
                card_id INTEGER,
                join_type INTEGER,
                first_read_at INTEGER NOT NULL,
                last_read_at INTEGER NOT NULL,
                trained_chara TEXT NOT NULL,
                PRIMARY KEY (room_id, viewer_id, trained_chara_id)
            );
            """
        )
        # Valid room before cutoff (2026-11-08T07:00:00Z = 1794121200)
        ts_old = 1794120000
        ts_new = 1794121200
        ts_after = 1794130000
        db.execute(
            "INSERT INTO rooms VALUES (101,?,?,?,?,9,9,'','',?,?,1,?)",
            (cfg["event_id"], cfg["season"], cfg["weather"], cfg["ground"], ts_old, ts_new, json.dumps(room_info)),
        )
        # Wrong condition room
        db.execute(
            "INSERT INTO rooms VALUES (102,?,?,?,?,9,9,'','',?,?,1,?)",
            (cfg["event_id"], cfg["season"], cfg["weather"] + 1, cfg["ground"], ts_old, ts_new, json.dumps(wrong_weather_info)),
        )
        # Room read after cutoff
        db.execute(
            "INSERT INTO rooms VALUES (103,?,?,?,?,9,9,'','',?,?,1,?)",
            (cfg["event_id"], cfg["season"], cfg["weather"], cfg["ground"], ts_after, ts_after, json.dumps({**room_info, "room_id": 103})),
        )

        # User 5001 swapped 1 chara at ts_new (old chara 11 still exists at ts_old!)
        db.execute(
            "INSERT INTO room_users VALUES (101, 5001, ?, ?, ?)",
            (ts_old, ts_new, json.dumps({"viewer_id": 5001, "name": "Alice"})),
        )
        for tid, cid, read_at in [
            (11, 100101, ts_old),
            (12, 100201, ts_new),
            (13, 100301, ts_new),
            (14, 100401, ts_new),
        ]:
            db.execute(
                "INSERT INTO room_entries VALUES (101, 5001, ?, ?, 1, ?, ?, ?)",
                (tid, cid, ts_old, read_at, json.dumps(_make_trained_chara(5001, tid, cid))),
            )

        # Incomplete user (2 entries)
        db.execute(
            "INSERT INTO room_users VALUES (101, 5002, ?, ?, ?)",
            (ts_new, ts_new, json.dumps({"viewer_id": 5002, "name": "Bob"})),
        )
        for tid, cid in [(21, 100501), (22, 100601)]:
            db.execute(
                "INSERT INTO room_entries VALUES (101, 5002, ?, ?, 1, ?, ?, ?)",
                (tid, cid, ts_new, ts_new, json.dumps(_make_trained_chara(5002, tid, cid))),
            )

        # User in wrong-condition room
        db.execute(
            "INSERT INTO room_users VALUES (102, 5003, ?, ?, ?)",
            (ts_new, ts_new, json.dumps({"viewer_id": 5003})),
        )
        for tid, cid in [(31, 100701), (32, 100801), (33, 100901)]:
            db.execute(
                "INSERT INTO room_entries VALUES (102, 5003, ?, ?, 1, ?, ?, ?)",
                (tid, cid, ts_new, ts_new, json.dumps(_make_trained_chara(5003, tid, cid))),
            )

        # User after cutoff
        db.execute(
            "INSERT INTO room_users VALUES (103, 5004, ?, ?, ?)",
            (ts_after, ts_after, json.dumps({"viewer_id": 5004})),
        )
        for tid, cid in [(41, 101001), (42, 101101), (43, 101201)]:
            db.execute(
                "INSERT INTO room_entries VALUES (103, 5004, ?, ?, 1, ?, ?, ?)",
                (tid, cid, ts_after, ts_after, json.dumps(_make_trained_chara(5004, tid, cid))),
            )
        db.commit()


class LobbyIngestTests(unittest.TestCase):
    def test_extracts_valid_3_uma_captures_up_to_cutoff_and_filters_stale_entries(self):
        for campaign in ("cm22", "cm23"):
            with tempfile.TemporaryDirectory() as tmp:
                db_path = pathlib.Path(tmp) / "lobby.sqlite"
                _create_roombot_db(db_path, campaign)
                records, skipped = lobby_ingest.extract_captures_from_sqlite(db_path, campaign, "2026-11-08T08:00:00Z")
                self.assertEqual(skipped, 0)
                self.assertEqual(len(records), 1)
                event_id, sha, owner_key, captured_dt, source_name, payload_json, _ = records[0]
                self.assertEqual(event_id, campaigns.CAMPAIGNS[campaign]["event_id"])
                self.assertEqual(len(sha), 64)
                self.assertEqual(owner_key, "5001")
                self.assertIn(f"roombots/{campaign}/", source_name)
                ids = payload_json.adapted["team_key"]["owner_trained_chara_ids"]
                self.assertEqual(ids, [12, 13, 14])

    def test_snapshot_retries_on_transient_sqlite_error(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = pathlib.Path(tmp) / "src.sqlite"
            dst_dir = pathlib.Path(tmp) / "dst"
            dst_dir.mkdir()
            _create_roombot_db(src, "cm23")

            calls = {"count": 0}
            real_copy = lobby_ingest.shutil.copyfileobj

            def flaky_copy(src_f, dst_f, length=0):
                calls["count"] += 1
                if calls["count"] == 1:
                    dst_f.write(b"corrupt-partial-sqlite-header")
                else:
                    real_copy(src_f, dst_f, length)

            with patch.object(lobby_ingest.shutil, "copyfileobj", side_effect=flaky_copy):
                snap = lobby_ingest._snapshot_lobby_sqlite(src, dst_dir, attempts=3, retry_delay=0.0)
            self.assertEqual(calls["count"], 2)
            self.assertTrue(snap.is_file())

    def test_missing_lobby_file_behavior(self):
        with tempfile.TemporaryDirectory() as tmp:
            missing = pathlib.Path(tmp) / "missing.sqlite"
            mock_db = MagicMock()
            summary = lobby_ingest.ingest_campaign(mock_db, "cm22", "2026-11-08T08:00:00Z", lobby_db_path=missing)
            self.assertTrue(summary["missing"])
            self.assertEqual(summary["extracted"], 0)
            with self.assertRaises(FileNotFoundError):
                lobby_ingest.ingest_campaign(
                    mock_db, "cm22", "2026-11-08T08:00:00Z", lobby_db_path=missing, require_lobby_file=True
                )

    def test_ingest_campaign_upserts_via_execute_values(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = pathlib.Path(tmp) / "lobby.sqlite"
            _create_roombot_db(db_path, "cm22")
            mock_cur = MagicMock()
            mock_cur.rowcount = 1
            mock_db = MagicMock()
            mock_db.__enter__.return_value = mock_db
            mock_db.cursor.return_value.__enter__.return_value = mock_cur

            with patch.object(lobby_ingest, "execute_values") as exec_vals:
                summary = lobby_ingest.ingest_campaign(
                    mock_db, "cm22", "2026-11-08T08:00:00Z", lobby_db_path=db_path
                )
            self.assertFalse(summary["missing"])
            self.assertEqual(summary["extracted"], 1)
            self.assertEqual(summary["inserted"], 1)
            exec_vals.assert_called_once()
            self.assertIn("cm_analytics.cm_team_captures", exec_vals.call_args[0][1])

    def test_legacy_sqlite_skips_open_league_min_rank_and_chara_ban_rooms(self):
        cfg = campaigns.CAMPAIGNS["cm23"]
        ts = 1794121200
        base_room = {
            "race_instance_id": cfg["event_id"],
            "season": cfg["season"],
            "weather": cfg["weather"],
            "ground_condition": cfg["ground"],
            "entry_num": 9,
            "trained_chara_restriction": 0,
            "restriction_type": 0,
            "restrict_chara_info_array": [],
        }
        with tempfile.TemporaryDirectory() as tmp:
            db_path = pathlib.Path(tmp) / "lobby.sqlite"
            _create_roombot_db(db_path, "cm23")
            with contextlib.closing(sqlite3.connect(db_path)) as conn:
                restricted_rooms = [
                    (201, {**base_room, "room_id": 201, "restriction_type": 2, "trained_chara_restriction": 14}),
                    (202, {**base_room, "room_id": 202, "restriction_type": 1, "trained_chara_restriction": 15}),
                    (203, {**base_room, "room_id": 203, "restrict_chara_info_array": [{"chara_id": 1001}]}),
                ]
                for room_id, info in restricted_rooms:
                    conn.execute(
                        "INSERT INTO rooms VALUES (?,?,?,?,?,9,9,'','',?,?,1,?)",
                        (room_id, cfg["event_id"], cfg["season"], cfg["weather"], cfg["ground"], ts, ts, json.dumps(info)),
                    )
                    conn.execute(
                        "INSERT INTO room_users VALUES (?,?,?,?,?)",
                        (room_id, 6000 + room_id, ts, ts, json.dumps({"viewer_id": 6000 + room_id})),
                    )
                    for idx, cid in enumerate((100101, 100201, 100301), start=1):
                        conn.execute(
                            "INSERT INTO room_entries VALUES (?,?,?,?,1,?,?,?)",
                            (room_id, 6000 + room_id, idx, cid, ts, ts, json.dumps(_make_trained_chara(6000 + room_id, idx, cid))),
                        )
                conn.commit()

            records, skipped = lobby_ingest.extract_captures_from_sqlite(db_path, "cm23", "2026-11-08T08:00:00Z")
            self.assertEqual(skipped, 0)
            self.assertEqual(len(records), 1)
            self.assertEqual(records[0][2], "5001")

    def test_exported_deduplicated_sqlite_stamps_exact_running_styles_and_cutoff(self):
        cfg = campaigns.CAMPAIGNS["cm23"]
        ts_before = 1794120000
        ts_after = 1794130000
        with tempfile.TemporaryDirectory() as tmp:
            db_path = pathlib.Path(tmp) / "export.sqlite"
            with contextlib.closing(sqlite3.connect(db_path)) as conn:
                conn.executescript(
                    """
                    CREATE TABLE trained_charas (
                        viewer_id INTEGER NOT NULL,
                        trained_chara_id INTEGER NOT NULL,
                        card_id INTEGER NOT NULL,
                        trained_chara TEXT NOT NULL,
                        first_observed_at INTEGER NOT NULL,
                        last_observed_at INTEGER NOT NULL,
                        PRIMARY KEY (viewer_id, trained_chara_id)
                    );
                    CREATE TABLE teams (
                        viewer_id INTEGER NOT NULL,
                        trained_chara_id_1 INTEGER NOT NULL,
                        trained_chara_id_2 INTEGER NOT NULL,
                        trained_chara_id_3 INTEGER NOT NULL,
                        running_style_1 INTEGER NOT NULL,
                        running_style_2 INTEGER NOT NULL,
                        running_style_3 INTEGER NOT NULL,
                        card_id_1 INTEGER NOT NULL,
                        card_id_2 INTEGER NOT NULL,
                        card_id_3 INTEGER NOT NULL,
                        race_instance_id INTEGER NOT NULL,
                        season INTEGER NOT NULL,
                        weather INTEGER NOT NULL,
                        ground_condition INTEGER NOT NULL,
                        entry_num INTEGER NOT NULL,
                        user_info TEXT NOT NULL,
                        first_observed_at INTEGER NOT NULL,
                        last_observed_at INTEGER NOT NULL,
                        observation_count INTEGER NOT NULL,
                        first_room_id INTEGER NOT NULL,
                        last_room_id INTEGER NOT NULL,
                        PRIMARY KEY (
                            viewer_id,
                            trained_chara_id_1, trained_chara_id_2, trained_chara_id_3,
                            running_style_1, running_style_2, running_style_3
                        )
                    );
                    """
                )
                for tid, cid in ((10, 100101), (20, 100201), (30, 100301)):
                    conn.execute(
                        "INSERT INTO trained_charas VALUES (?,?,?,?,?,?)",
                        (7001, tid, cid, json.dumps(_make_trained_chara(7001, tid, cid)), ts_before, ts_after),
                    )
                # Two distinct running_style configs for the same 3 Umas before cutoff, plus one after cutoff.
                conn.execute(
                    "INSERT INTO teams VALUES (7001,10,20,30,1,2,3,100101,100201,100301,?,?,?,?,9,'{}',?,?,4,500,510)",
                    (cfg["event_id"], cfg["season"], cfg["weather"], cfg["ground"], ts_before, ts_after),
                )
                conn.execute(
                    "INSERT INTO teams VALUES (7001,10,20,30,4,2,3,100101,100201,100301,?,?,?,?,9,'{}',?,?,1,501,501)",
                    (cfg["event_id"], cfg["season"], cfg["weather"], cfg["ground"], ts_before + 60, ts_before + 60),
                )
                conn.execute(
                    "INSERT INTO teams VALUES (7001,10,20,30,3,3,3,100101,100201,100301,?,?,?,?,9,'{}',?,?,1,502,502)",
                    (cfg["event_id"], cfg["season"], cfg["weather"], cfg["ground"], ts_after, ts_after),
                )
                conn.commit()

            records, skipped = lobby_ingest.extract_captures_from_sqlite(db_path, "cm23", "2026-11-08T08:00:00Z")
            self.assertEqual(skipped, 0)
            self.assertEqual(len(records), 2)
            styles_found = [
                [r["running_style"] for r in rec[5].adapted["room_user_detail"]["trained_chara_array"]]
                for rec in records
            ]
            self.assertEqual(styles_found, [[1, 2, 3], [4, 2, 3]])
            self.assertEqual(records[0][5].adapted["first_observed_at"], "2026-11-08T06:40:00Z")
            self.assertEqual(records[0][5].adapted["collected_at"], "2026-11-08T06:40:00Z")

    def test_postgres_lobby_streams_directly_without_duplicating_into_cm_team_captures(self):
        cfg = campaigns.CAMPAIGNS["cm23"]
        first_dt = dt.datetime(2026, 11, 8, 6, 40, tzinfo=dt.UTC)
        pg_row = (
            8001,
            [101, 102, 103],
            [2, 3, 4],
            cfg["event_id"],
            cfg["season"],
            cfg["weather"],
            cfg["ground"],
            9,
            first_dt,
            999,
            _make_trained_chara(8001, 101, 100101),
            _make_trained_chara(8001, 102, 100201),
            _make_trained_chara(8001, 103, 100301),
        )
        # ingest_campaign is a no-op when PostgreSQL roombot_lobby_* tables are active.
        check_cur = MagicMock()
        check_cur.fetchone.side_effect = [(True,), (1,)]
        check_db = MagicMock()
        check_db.cursor.return_value.__enter__.return_value = check_cur

        with patch.object(lobby_ingest, "execute_values") as exec_vals:
            summary = lobby_ingest.ingest_campaign(check_db, "cm23", "2026-11-08T08:00:00Z")

        self.assertEqual(summary["source"], "postgres")
        self.assertTrue(summary["directRead"])
        self.assertFalse(summary["missing"])
        self.assertEqual(summary["inserted"], 0)
        exec_vals.assert_not_called()

        # stream_postgres_captures yields validated capture payloads directly for freeze(),
        # including Spring season 1/5 equivalence and alternate CM course presets without shadowing.
        alt_preset_row = (
            8002,
            [201, 202, 203],
            [1, 1, 2],
            800078,  # alternate preset on the same CM course
            1,       # Spring (equivalent to CM23 cherry-blossom season 5)
            cfg["weather"],
            cfg["ground"],
            9,
            first_dt,
            1000,
            _make_trained_chara(8002, 201, 100101),
            _make_trained_chara(8002, 202, 100201),
            _make_trained_chara(8002, 203, 100301),
        )
        stream_cur = MagicMock()
        stream_cur.__iter__.return_value = iter([pg_row, alt_preset_row])
        stream_db = MagicMock()
        stream_db.cursor.return_value.__enter__.return_value = stream_cur

        streamed = list(lobby_ingest.stream_postgres_captures(stream_db, "cm23", "2026-11-08T08:00:00Z"))
        self.assertEqual(len(streamed), 2)
        sha, payload = streamed[0]
        self.assertEqual(len(sha), 64)
        self.assertEqual(
            [r["running_style"] for r in payload["room_user_detail"]["trained_chara_array"]],
            [2, 3, 4],
        )
        self.assertEqual(payload["first_observed_at"], "2026-11-08T06:40:00Z")
        self.assertEqual(payload["collected_at"], "2026-11-08T06:40:00Z")
        self.assertEqual(streamed[1][1]["room_info"]["race_instance_id"], cfg["event_id"])
        self.assertEqual(streamed[1][1]["room_info"]["season"], cfg["season"])

        # Verify _upsert_captures sums rowcount across multiple pages for SQLite fallback imports.
        batch_cur = MagicMock()
        batch_cur.rowcount = 2
        batch_db = MagicMock()
        batch_db.__enter__.return_value = batch_db
        batch_db.cursor.return_value.__enter__.return_value = batch_cur
        with patch.object(lobby_ingest, "execute_values") as multi_exec:
            total = lobby_ingest._upsert_captures(batch_db, [("r",) * 7] * 5, page_size=2)
        self.assertEqual(multi_exec.call_count, 3)
        self.assertEqual(total, 6)


if __name__ == "__main__":
    unittest.main()
