import gzip
import hashlib
import http.server
import json
import pathlib
import sys
import tempfile
import threading
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
import resources


def _sample_artifacts() -> dict[str, bytes]:
    sim_skills = {
        "skills": [
            {
                "skill_id": 20013,
                "rarity": 1,
                "alternatives": [{"effects": [{"effect_type": 27, "modifier": 1500}]}],
            },
            {
                "skill_id": 201091,
                "rarity": 2,
                "alternatives": [{"effects": [{"effect_type": 21, "modifier": -1500}]}],
            },
            {
                "skill_id": 201102,
                "rarity": 1,
                "alternatives": [{"effects": [{"effect_type": 13, "modifier": 100}]}],
            },
        ]
    }
    skills_ui = [
        {"skill_id": 20013, "name": "Corner Recovery", "rarity": 1, "base_cost": 180, "icon": "utx_ico_skill_20013.webp"},
        {"skill_id": 201091, "name": "Murmur Gold", "rarity": 2, "base_cost": 180, "icon": "utx_ico_skill_20042.webp"},
        {"skill_id": 201092, "name": "Murmur Base", "rarity": 1, "base_cost": 160, "icon": "utx_ico_skill_20041.webp"},
        {"skill_id": 201102, "name": "Hesitant", "rarity": 1, "base_cost": 140, "icon": "utx_ico_skill_30011.webp"},
    ]
    chars = [{"id": 100101, "name_en": "Special Week", "title_en": "[Original]"}]
    char_names = {
        "1001": {"name_en": "Special Week", "skins": {"01": "Original", "02": "Summer"}},
    }
    supports = [{"id": 30001, "name": "Kitasan Black"}, {"id": 20001, "name": "Fine Motion"}]
    courses = {"courses": [{"course_id": 10506, "distance": 2400}, {"course_id": 10808, "distance": 2000}]}
    room_match_races = {
        "champions_meetings": [
            {"id": 22, "races": [{"race_instance_id": 800023, "course_set_id": 10808}]}
        ]
    }
    raw = {
        "simulator_skills.json": sim_skills,
        "skills.json": skills_ui,
        "character.json": chars,
        "character_names.json": char_names,
        "support-cards-db.json": supports,
        "simulator_courses.json": courses,
        "room_match_races.json": room_match_races,
    }
    return {
        name: json.dumps(payload, separators=(",", ":")).encode("utf-8")
        for name, payload in raw.items()
    }


class ResourceClientTests(unittest.TestCase):
    def test_fetch_freeze_verify_and_loaders(self):
        artifacts = _sample_artifacts()
        gzipped = {"skills.json"}
        manifest_items = []
        for name, data in artifacts.items():
            path = f"/resources/{name}.gz" if name in gzipped else f"/resources/{name}"
            manifest_items.append(
                {
                    "name": name,
                    "path": path,
                    "sha256": hashlib.sha256(data).hexdigest(),
                    "json_bytes": len(data),
                    "content_encoding": "gzip" if name in gzipped else None,
                }
            )
        manifest_bytes = json.dumps(
            {"version": "2026.12.01-r1", "base_path": "/resources", "artifacts": manifest_items}
        ).encode("utf-8")

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                if self.path == "/resources/manifest.json":
                    body = manifest_bytes
                else:
                    clean = self.path.removeprefix("/resources/").removesuffix(".gz")
                    if clean not in artifacts:
                        self.send_response(404)
                        self.end_headers()
                        return
                    body = gzip.compress(artifacts[clean]) if clean in gzipped else artifacts[clean]
                self.send_response(200)
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, fmt, *args):
                return

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with tempfile.TemporaryDirectory() as tmp:
                cache_root = pathlib.Path(tmp) / "resources"
                res = resources.fetch_and_freeze(f"http://127.0.0.1:{server.server_port}", cache_root)
                self.assertEqual(res["version"], "2026.12.01-r1")
                bundle_dir = pathlib.Path(res["bundleDir"])
                self.assertTrue(resources.verify_resource_bundle(bundle_dir, res["bundleSha256"]))

                skills = resources.load_skills(bundle_dir)
                self.assertFalse(skills[20013]["is_debuff"])
                self.assertTrue(skills[201091]["is_debuff"])
                self.assertTrue(skills[201102]["is_debuff"])
                self.assertEqual(skills[20013]["base_cost"], 180)
                self.assertEqual(skills[20013]["icon_id"], 20013)

                debuff_runner = {"skills": [{"skill_id": 201091}, {"skill_id": 201102}]}
                normal_runner = {"skills": [{"skill_id": 20013}]}
                self.assertTrue(resources.is_debuffer_runner(debuff_runner, 25000, skills))
                self.assertFalse(resources.is_debuffer_runner(normal_runner, 25000, skills))
                self.assertEqual(resources.skill_points_cost([201091], skills), 180 + 160)

                cards_by_id, card_ids, support_ids = resources.load_cards_and_charas(bundle_dir)
                self.assertEqual(card_ids, [100101, 100102])
                self.assertEqual(cards_by_id[100101]["name"], "Special Week")
                self.assertEqual(cards_by_id[100102]["outfit"], "Summer")
                self.assertEqual(support_ids, [20001, 30001])

                self.assertEqual(resources.resolve_course_distance(bundle_dir, course_id=10506), 2400)
                self.assertEqual(resources.resolve_course_distance(bundle_dir, race_instance_id=800023), 2000)

                (bundle_dir / "skills.json").write_text("[]", encoding="utf-8")
                self.assertFalse(resources.verify_resource_bundle(bundle_dir, res["bundleSha256"]))
        finally:
            server.shutdown()
            server.server_close()


if __name__ == "__main__":
    unittest.main()
