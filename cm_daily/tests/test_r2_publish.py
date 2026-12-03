import gzip
import hashlib
import io
import json
import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent.parent))
import r2_publish


class FakeR2Client:
    def __init__(self):
        self.objects: dict[tuple[str, str], dict] = {}
        self.puts_order: list[str] = []

    def upload_file(self, filename: str, bucket: str, key: str, ExtraArgs=None):
        body = pathlib.Path(filename).read_bytes()
        self.objects[(bucket, key)] = {"body": body, "extra": dict(ExtraArgs or {})}
        self.puts_order.append(key)

    def head_object(self, Bucket: str, Key: str):
        rec = self.objects[(Bucket, Key)]
        return {
            "ContentLength": len(rec["body"]),
            "Metadata": rec["extra"].get("Metadata", {}),
        }

    def put_object(self, Bucket: str, Key: str, Body: bytes, **kwargs):
        self.objects[(Bucket, Key)] = {"body": Body, "extra": dict(kwargs)}
        self.puts_order.append(Key)

    def get_object(self, Bucket: str, Key: str):
        if (Bucket, Key) not in self.objects:
            err = RuntimeError("NoSuchKey")
            err.response = {"Error": {"Code": "NoSuchKey"}}
            raise err
        return {"Body": io.BytesIO(self.objects[(Bucket, Key)]["body"])}


class R2PublishTests(unittest.TestCase):
    def _create_public_snapshot(self, out_root: pathlib.Path, sid: str) -> pathlib.Path:
        data_dir = out_root / "data" / sid
        (data_dir / "characters").mkdir(parents=True)
        (data_dir / "teams").mkdir(parents=True)
        (data_dir / "skills" / "details").mkdir(parents=True)

        (data_dir / "snapshot.json").write_text('{"snapshotId":"' + sid + '"}', encoding="utf-8")
        (data_dir / "summary.json").write_text('{"cards":{}}', encoding="utf-8")
        (data_dir / "coverage.json").write_text('{"ok":true}', encoding="utf-8")
        (data_dir / "editor-catalog.json").write_text('{"cards":[]}', encoding="utf-8")
        (data_dir / "characters" / "100101-1.json").write_text('{"pair":"100101-1"}', encoding="utf-8")
        (data_dir / "performers.json.gz").write_bytes(gzip.compress(b'{"teams":[]}'))
        (data_dir / "teams" / "0.json.gz").write_bytes(gzip.compress(b'{"teams":{}}'))
        (data_dir / "skills" / "overview.json.gz").write_bytes(gzip.compress(b'{"skills":[]}'))
        (data_dir / "skills" / "details" / "20013.json.gz").write_bytes(gzip.compress(b'{"skillId":20013}'))
        return data_dir

    def test_rejects_private_or_sqlite_files_inside_data_dir(self):
        with tempfile.TemporaryDirectory() as tmp:
            out_root = pathlib.Path(tmp)
            sid = "cm22-2026-11-08"
            data_dir = self._create_public_snapshot(out_root, sid)
            (data_dir / "team-catalog.private.sqlite").write_bytes(b"secret")
            fake = FakeR2Client()
            with self.assertRaisesRegex(AssertionError, "non-allowlisted"):
                r2_publish.publish_snapshot_assets(out_root, sid, client=fake, bucket="umamoe-data", prefix="cm")
            self.assertEqual(fake.puts_order, [])

    def test_publishes_allowlisted_assets_gzip_headers_and_manifest_last(self):
        with tempfile.TemporaryDirectory() as tmp:
            out_root = pathlib.Path(tmp)
            sid = "cm22-2026-11-08"
            self._create_public_snapshot(out_root, sid)
            fake = FakeR2Client()
            fake.put_object(
                Bucket="umamoe-data",
                Key="cm/manifest.json",
                Body=json.dumps({"schemaVersion": 1, "snapshots": [{"snapshotId": "cm21-2026-10-25"}]}).encode("utf-8"),
            )
            fake.puts_order.clear()

            receipt = r2_publish.publish_snapshot_assets(
                out_root, sid, client=fake, bucket="umamoe-data", prefix="cm", concurrency=2
            )
            self.assertEqual(receipt["snapshotId"], sid)
            self.assertTrue((out_root / "archive.json").is_file())
            self.assertEqual(fake.puts_order[-1], f"cm/{sid}/archive.json")

            gz_rec = fake.objects[("umamoe-data", f"cm/{sid}/teams/0.json")]
            self.assertEqual(gz_rec["extra"]["ContentEncoding"], "gzip")
            self.assertEqual(gz_rec["extra"]["ContentType"], "application/json")
            self.assertEqual(gz_rec["extra"]["Metadata"]["sha256"], hashlib.sha256(gz_rec["body"]).hexdigest())

            manifest = r2_publish.publish_usage_and_activate_manifest(
                out_root,
                {"snapshotId": sid, "label": "CM22"},
                {"totalPlayers": 10},
                client=fake,
                bucket="umamoe-data",
                prefix="cm",
            )
            self.assertEqual(fake.puts_order[-2], f"cm/{sid}/uma-usage.json")
            self.assertEqual(fake.puts_order[-1], "cm/manifest.json")
            self.assertEqual(manifest["snapshots"][0]["snapshotId"], sid)
            self.assertEqual(manifest["snapshots"][0]["basePath"], f"/cm/{sid}")
            self.assertEqual(len(manifest["snapshots"]), 2)


if __name__ == "__main__":
    unittest.main()
